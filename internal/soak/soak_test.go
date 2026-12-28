// Package soak runs real clusters under random faults and checks what the
// leader and lock packages promise. Not run unless SOAK_MINUTES is set.
//
//	SOAK_MINUTES  how long each cluster size runs
//	SOAK_SEED     seed of the fault schedule (default: from the clock, logged)
//	SOAK_SIZES    cluster sizes, default "3,4,5"
//	SOAK_ADAPTIVE leaves ExpectedClusterSize unset when it has a value
//	SOAK_TERM_STEP has terms taken from a clock with such steps (up to 500ms), so that
//	              several nodes often ask for the same one
//	SOAK_SLOW_NODE has one node, by its number, always answer last: its links are 5 to
//	              8ms slower than the others, also when all else is healed
//	SOAK_ZONES    makes the nodes one zone of a cluster, in which two nodes of another
//	              zone, with an election and locks of their own, come and go
//	SOAK_LOG      file for the fault schedule (default: the test's log)
//
// A seed replays the same sequence of faults; which packet meets which fault
// still depends on the scheduler.
package soak

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/codec/shamaton"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/internal/faultnet"
	"github.com/paularlott/gossip/leader"
	"github.com/paularlott/gossip/lock"
	"github.com/paularlott/logger"
)

const (
	lease     = time.Second
	keys      = 5
	workers   = 4 // per node
	minTTL    = 300 * time.Millisecond
	maxTTL    = 4 * time.Second
	healBound = 20 * time.Second // leader and locks after a full heal
	maxNodes  = 9
	ackTime   = 600 * time.Millisecond
)

var base = time.Now()

func now() time.Duration { return time.Since(base) }

// proc is one life of a node.
type proc struct {
	*clustertest.Node
	slot, life int
	born       time.Time
	el         *leader.LeaderElection
	pool       *lock.Pool
	synced     *atomic.Bool // the pool's own flag
	stop       chan struct{}
	wg         sync.WaitGroup
}

func (p *proc) name() string { return fmt.Sprintf("n%d.%d", p.slot, p.life) }

type counters struct {
	elections, grants, contended, extends, releases, abandoned, failed             atomic.Int64
	crashes, graceful, restarts, splits, oneway, links, delays, drops, dups        atomic.Int64
	theirs, raises, heals, sides, slowLeader, lateWrites, excusedOverlaps, samples atomic.Int64
}

type claim struct {
	owner   *proc
	token   lock.Token
	granted time.Duration // acquire returned
	until   time.Duration // Lock.ValidUntil
}

type sim struct {
	t     *testing.T
	n     int
	seed  int64
	rng   *rand.Rand
	ids   []string
	addrs []string
	net   *faultnet.Network
	c     counters

	lateSets int

	mu    sync.RWMutex
	procs []*proc // by slot, nil when down
	lives []int

	chk struct {
		sync.Mutex
		claims   map[string]*claim
		highest  map[string]lock.Token // per key, of grants completed
		termOf   map[uint64]*proc
		freedAt  map[gossip.NodeID]time.Duration // last time a leader freed its locks that could not reach it
		freedFor map[gossip.NodeID]string        // and why it could not be reached
		problems int
		worst    time.Duration // slowest recovery after a full heal
	}
	logMu   sync.Mutex
	logFile *os.File

	// The machine ran out of ports or files: what follows says nothing about
	// the protocol's liveness.
	envErrors atomic.Int64
	envLast   atomic.Value

	trace struct {
		sync.Mutex
		byKey map[string][]string
	}
}

func (s *sim) logf(f string, a ...any) {
	line := fmt.Sprintf("%10.3fs N=%d %s", now().Seconds(), s.n, fmt.Sprintf(f, a...))
	if s.logFile == nil {
		s.t.Log(line)
		return
	}
	s.logMu.Lock()
	fmt.Fprintln(s.logFile, line)
	s.logMu.Unlock()
}

// fail records a broken promise. Caller holds chk.
func (s *sim) failLocked(f string, a ...any) {
	s.chk.problems++
	msg := fmt.Sprintf(f, a...)
	s.logf("VIOLATION %s", msg)
	if s.chk.problems <= 20 {
		s.t.Errorf("%10.3fs N=%d seed=%d: %s", now().Seconds(), s.n, s.seed, msg)
	}
}

// note keeps the recent operations on a key, written out when a promise about
// it is broken.
func (s *sim) note(key, f string, a ...any) {
	s.trace.Lock()
	defer s.trace.Unlock()
	if s.trace.byKey == nil {
		s.trace.byKey = map[string][]string{}
	}
	l := append(s.trace.byKey[key], fmt.Sprintf("%.4fs ", now().Seconds())+fmt.Sprintf(f, a...))
	s.trace.byKey[key] = l[max(0, len(l)-60):]
}

func (s *sim) dump(key string) {
	s.trace.Lock()
	defer s.trace.Unlock()
	for _, l := range s.trace.byKey[key] {
		s.logf("   %s: %s", key, l)
	}
}

func (s *sim) violated() bool {
	s.chk.Lock()
	defer s.chk.Unlock()
	return s.chk.problems > 0
}

func (s *sim) up() []*proc {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*proc
	for _, p := range s.procs {
		if p != nil {
			out = append(out, p)
		}
	}
	return out
}

func (s *sim) start(slot int) {
	s.mu.RLock()
	life := s.lives[slot]
	s.mu.RUnlock()
	p := &proc{slot: slot, life: life, born: time.Now(), stop: make(chan struct{})}
	p.Node = clustertest.NewNode(s.t, p.name(), clustertest.WithAddr(s.addrs[slot]), clustertest.WithConfig(func(c *gossip.Config) {
		c.NodeID = s.ids[slot]
		c.MsgCodec = shamaton.New()
		c.DeadNodeRetryInterval = 500 * time.Millisecond
		c.PeerRecoveryInterval = 2 * time.Second
		if zones {
			c.StateGossipInterval = time.Second
		}
		c.TCPDialTimeout, c.TCPDeadline = time.Second, time.Second
		c.TCPPoolSize = 64
		c.Logger = freeing{logger.NewNullLogger(), func(id gossip.NodeID) { s.freed(p, id) }}
		d := &net.Dialer{Timeout: c.TCPDialTimeout}
		c.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := d.DialContext(ctx, network, addr)
			if errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) {
				s.envErrors.Add(1)
				s.envLast.Store(err.Error())
			}
			return conn, err
		}
	}))
	s.net.Add(p.ID(), p.Net)
	ec := leader.DefaultConfig()
	ec.LeaderCheckInterval = 200 * time.Millisecond
	ec.LeaderTimeout = lease
	ec.MinClusterSize = s.n/2 + 1
	if zones {
		p.Cluster.LocalMetadata().SetString("zone", "ours")
		ec.MetadataCriteria = map[string]string{"zone": "ours"}
	}
	if os.Getenv("SOAK_ADAPTIVE") == "" {
		ec.ExpectedClusterSize = s.n
	}
	p.el = leader.NewLeaderElection(p.Cluster, ec)
	if step, err := time.ParseDuration(os.Getenv("SOAK_TERM_STEP")); err == nil {
		f := reflect.ValueOf(p.el).Elem().FieldByName("termStep")
		*(*time.Duration)(unsafe.Pointer(f.UnsafeAddr())) = step
	}
	p.el.Start()
	p.OnStop(p.el.Stop)
	p.pool = lock.NewPool(p.Cluster, p.el, &lock.Config{
		Name: "soak", MinTTL: minTTL, MaxTTL: maxTTL, RetryInterval: 20 * time.Millisecond,
		ReplicationTimeout: ackTime, // above the slowest link, so that late acks count
	})
	p.OnStop(p.pool.Close)
	f := reflect.ValueOf(p.pool).Elem().FieldByName("synced")
	p.synced = (*atomic.Bool)(unsafe.Pointer(f.UnsafeAddr()))

	var peers []string
	for i, a := range s.addrs {
		if i != slot {
			peers = append(peers, a)
		}
	}
	go func() { _ = p.Cluster.Join(peers) }()

	s.slowLinks(p)
	s.mu.Lock()
	s.procs[slot] = p
	s.lives[slot]++
	s.mu.Unlock()
	for w := range workers {
		p.wg.Add(1)
		go s.work(p, w)
	}
}

var zones = os.Getenv("SOAK_ZONES") != ""

// neighbours runs the nodes of the other zone until done is closed. They restart all
// the time, by crash or not, and may be away for long enough to be held dead.
func (s *sim) neighbours(done chan struct{}) {
	rng := rand.New(rand.NewSource(s.seed))
	var wg sync.WaitGroup
	defer wg.Wait()
	for i := range 2 {
		id, addr, r := uuid.NewString(), freeAddr(s.t, s.addrs), rand.New(rand.NewSource(rng.Int63()))
		wg.Add(1)
		go func() {
			defer wg.Done()
			pause := func(most time.Duration) bool {
				select {
				case <-done:
					return false
				case <-time.After(time.Duration(r.Int63n(int64(most)))):
					return true
				}
			}
			for life := 0; ; life++ {
				n := clustertest.NewNode(s.t, fmt.Sprintf("other%d.%d", i, life), clustertest.WithAddr(addr),
					clustertest.WithMeta(map[string]string{"zone": "theirs"}), clustertest.WithConfig(func(c *gossip.Config) {
						c.NodeID = id
						c.MsgCodec = shamaton.New()
						c.StateGossipInterval = time.Second
					}))
				ec := leader.DefaultConfig()
				ec.LeaderTimeout, ec.MetadataCriteria = lease, map[string]string{"zone": "theirs"}
				el := leader.NewLeaderElection(n.Cluster, ec)
				el.Start()
				n.OnStop(el.Stop)
				pool := lock.NewPool(n.Cluster, el, &lock.Config{Name: "soak", MinTTL: minTTL, MaxTTL: maxTTL})
				n.OnStop(pool.Close)
				_ = n.Cluster.Join(s.addrs)
				for end := time.Now().Add(time.Duration(r.Int63n(int64(20 * time.Second)))); time.Now().Before(end); {
					if !pause(200 * time.Millisecond) {
						n.Retire()
						return
					}
					if lk, err := pool.TryAcquire(fmt.Sprintf("k%d", r.Intn(keys)), minTTL); err == nil {
						s.c.theirs.Add(1)
						_ = lk.Release()
					}
				}
				if r.Intn(3) > 0 {
					n.Crash()
				} else {
					n.Retire()
				}
				if !pause(12 * time.Second) {
					return
				}
			}
		}()
	}
}

func (s *sim) down(p *proc, crash bool) {
	if crash {
		p.Net.Cut() // before anything else: nothing it does from here on is seen
	}
	s.mu.Lock()
	s.procs[p.slot] = nil
	s.mu.Unlock()
	close(p.stop)
	// A stopped process holds no locks.
	s.chk.Lock()
	for k, c := range s.chk.claims {
		if c.owner == p {
			delete(s.chk.claims, k)
		}
	}
	s.chk.Unlock()
	if crash {
		p.Crash()
	} else {
		p.Retire()
	}
	p.wg.Wait()
}

// --- lock workers and their checker ---

// until is when a lock ends as its holder sees it.
func until(lk *lock.Lock) time.Duration { return lk.ValidUntil().Sub(base) }

func (s *sim) granted(p *proc, key string, lk *lock.Lock, before lock.Token) {
	tok, end := lk.Token(), until(lk)
	s.chk.Lock()
	defer s.chk.Unlock()
	t := now()
	s.c.grants.Add(1)
	select {
	case <-p.stop: // its locks were written off
		return
	default:
	}
	if c := s.chk.claims[key]; c != nil && t < c.until && t < end {
		freed, was := s.chk.freedAt[c.owner.ID()]
		if was && freed >= c.granted {
			s.c.excusedOverlaps.Add(1) // the leader could not reach the holder: documented
			s.logf("excused: %s granted to %s while %s holds it, freed %v ago, apart=%q", key, p.name(), c.owner.name(), (t - freed).Round(time.Millisecond), s.chk.freedFor[c.owner.ID()])
		} else {
			s.failLocked("%s granted to %s (token %s) while %s holds it (token %s, granted %.3fs, valid for another %v)",
				key, p.name(), tok, c.owner.name(), c.token, c.granted.Seconds(), c.until-t)
			s.dump(key)
		}
	}
	// before is the highest token of grants completed before this was asked for.
	if !tok.After(before) {
		s.failLocked("%s: token went back from %s to %s (%s)", key, before, tok, p.name())
	}
	if tok.After(s.chk.highest[key]) {
		s.chk.highest[key] = tok
	}
	s.chk.claims[key] = &claim{owner: p, token: tok, granted: t, until: end}
}

// freeing tells when a leader frees the locks of a node because it does not answer.
type freeing struct {
	logger.Logger
	fn func(gossip.NodeID)
}

func (l freeing) With(string, any) logger.Logger { return l }
func (l freeing) WithError(error) logger.Logger  { return l }
func (l freeing) WithGroup(string) logger.Logger { return l }

func (l freeing) Info(msg string, kv ...any) {
	if msg != "lock: freed the locks of a node that is gone" {
		return
	}
	at := func(key string) any { return kv[slices.Index(kv, any(key))+1] }
	if at("restarted") == false {
		l.fn(gossip.NodeID(uuid.MustParse(at("node_id").(string))))
	}
}

// freed checks that the leader could not reach the node whose locks it has freed. It asks
// twice, for as long as the slowest link takes and some, just before. Nothing but a fault
// that loses requests between the two is an excuse, or the node only just having started.
func (s *sim) freed(ldr *proc, id gossip.NodeID) {
	s.mu.RLock()
	holder := s.procs[slices.Index(s.ids, id.String())]
	s.mu.RUnlock()
	if holder == nil {
		s.logf("%s frees the locks of n%d, which is down", ldr.name(), slices.Index(s.ids, id.String()))
		return
	}
	asked := time.Now().Add(-2*ackTime - 100*time.Millisecond)
	apart := ldr.Net.MayLose(id, asked)
	if other := holder.Net.MayLose(ldr.ID(), asked); apart == "" || apart == "lifted" && other != "" {
		apart = other
	}
	if apart == "" && holder.born.After(asked) {
		apart = "just started"
	}
	s.logf("%s frees the locks of %s, apart=%q", ldr.name(), holder.name(), apart)
	s.chk.Lock()
	defer s.chk.Unlock()
	if apart != "" {
		s.chk.freedAt[id], s.chk.freedFor[id] = now(), apart
		return
	}
	for k, c := range s.chk.claims {
		if c.owner == holder && now() < c.until {
			s.failLocked("%s frees the locks of %s, which it can reach and which holds %s", ldr.name(), holder.name(), k)
		}
	}
}

func (s *sim) drop(p *proc, key string, tok lock.Token) {
	s.chk.Lock()
	defer s.chk.Unlock()
	if c := s.chk.claims[key]; c != nil && c.owner == p && c.token == tok {
		delete(s.chk.claims, key)
	}
}

func (s *sim) work(p *proc, w int) {
	defer p.wg.Done()
	rng := rand.New(rand.NewSource(s.seed + int64(p.slot*1000+p.life*100+w)))
	sleep := func(d time.Duration) bool {
		select {
		case <-p.stop:
			return false
		case <-time.After(d):
			return true
		}
	}
	for sleep(time.Duration(rng.Intn(30)) * time.Millisecond) {
		s.hold(p, fmt.Sprintf("k%d", rng.Intn(keys)), rng, sleep)
	}
}

func (s *sim) hold(p *proc, key string, rng *rand.Rand, sleep func(time.Duration) bool) {
	ttl := (minTTL + time.Duration(rng.Int63n(int64(maxTTL-minTTL)))).Truncate(time.Millisecond)
	s.chk.Lock()
	before := s.chk.highest[key]
	s.chk.Unlock()
	called := now()
	s.note(key, "%s acquire ttl=%v", p.name(), ttl)
	var lk *lock.Lock
	var err error
	if rng.Intn(3) == 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		lk, err = p.pool.Acquire(ctx, key, ttl)
		cancel()
	} else {
		lk, err = p.pool.TryAcquire(key, ttl)
	}
	if err != nil {
		s.note(key, "%s acquire (called %.4fs) failed: %v", p.name(), called.Seconds(), err)
		if errors.Is(err, lock.ErrLockNotAcquired) {
			s.c.contended.Add(1)
		} else {
			s.c.failed.Add(1)
		}
		return
	}
	tok := lk.Token()
	s.note(key, "%s acquired %s (called %.4fs)", p.name(), tok, called.Seconds())
	s.granted(p, key, lk, before)

	for range rng.Intn(4) {
		if !sleep(time.Duration(rng.Int63n(int64(ttl / 3)))) {
			return
		}
		at := now()
		next := (minTTL + time.Duration(rng.Int63n(int64(maxTTL-minTTL)))).Truncate(time.Millisecond)
		err := lk.Extend(next) // when it fails the lock lasts as long as before
		s.note(key, "%s extend %s to %v (called %.4fs): %v", p.name(), tok, next, at.Seconds(), err)
		if err == nil {
			s.c.extends.Add(1)
			s.setUntil(p, key, tok, until(lk))
		}
	}
	if rng.Intn(5) == 0 { // walk away and let it expire
		s.c.abandoned.Add(1)
		sleep(until(lk) - now())
		s.drop(p, key, tok)
		return
	}
	s.drop(p, key, tok)
	for range 3 {
		at := now()
		err := lk.Release()
		s.note(key, "%s release %s (called %.4fs): %v", p.name(), tok, at.Seconds(), err)
		if err == nil {
			s.c.releases.Add(1)
			return
		}
		if !sleep(50 * time.Millisecond) {
			return
		}
	}
}

func (s *sim) setUntil(p *proc, key string, tok lock.Token, until time.Duration) {
	s.chk.Lock()
	defer s.chk.Unlock()
	if c := s.chk.claims[key]; c != nil && c.owner == p && c.token == tok {
		c.until = until
	}
}

// --- leadership checker ---

func (s *sim) watch(done chan struct{}) {
	for {
		select {
		case <-done:
			return
		case <-time.After(500 * time.Microsecond):
		}
		s.c.samples.Add(1)
		ps := s.up()
		for _, a := range ps {
			term := a.el.Term()
			if !a.el.IsLeader() {
				continue
			}
			for _, b := range ps {
				if b == a || !b.el.IsLeader() {
					continue
				}
				// a led before b was asked and after, at one term: both at once.
				if bt := b.el.Term(); a.el.IsLeader() && a.el.Term() == term {
					s.chk.Lock()
					s.failLocked("two leaders at once: %s at %d and %s at %d", a.name(), term, b.name(), bt)
					s.chk.Unlock()
				}
			}
			if a.el.IsLeader() && a.el.Term() == term {
				s.chk.Lock()
				if o := s.chk.termOf[term]; o == nil {
					s.logf("%s leads at %d baseline=%d synced=%v", a.name(), term, a.el.BaselineSize(), a.synced.Load())
					for k := range keys {
						s.note(fmt.Sprintf("k%d", k), "-- %s leads at %d baseline=%d synced=%v", a.name(), term, a.el.BaselineSize(), a.synced.Load())
					}
					s.chk.termOf[term] = a
					s.c.elections.Add(1)
				} else if o != a {
					s.failLocked("term %d led by %s and by %s", term, o.name(), a.name())
				}
				s.chk.Unlock()
			}
		}
	}
}

// --- faults ---

// lost counts the nodes that do not have all they acknowledged: down, or not
// synced since they started. Locks are promised to survive a minority of those.
func (s *sim) lost() (n int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, p := range s.procs {
		if p == nil || !p.synced.Load() {
			n++
		}
	}
	return
}

func (s *sim) pick() *proc {
	ps := s.up()
	if len(ps) == 0 {
		return nil
	}
	return ps[s.rng.Intn(len(ps))]
}

func (s *sim) leader() *proc {
	for _, p := range s.up() {
		if p.el.IsLeader() {
			return p
		}
	}
	return nil
}

// voterChangesSides is the case the wait after a start is for: a voter that
// restarts has forgotten that the leader still counts on its vote.
func (s *sim) voterChangesSides(minority int) {
	l := s.leader()
	if l == nil || s.lost() >= minority || len(s.up()) < s.n {
		return
	}
	var with, against []int
	for _, i := range s.rng.Perm(s.n) {
		if i == l.slot {
			continue
		}
		if len(with) < s.n/2 {
			with = append(with, i)
		} else {
			against = append(against, i)
		}
	}
	s.c.sides.Add(1)
	s.logf("leader %s keeps only %v, then n%d restarts among %v", l.name(), with, with[0], against)
	s.healNet()
	cut := func(a, b int) { s.block(a, b); s.block(b, a) }
	for _, a := range against {
		cut(l.slot, a)
		for _, b := range with {
			cut(a, b)
		}
	}
	time.Sleep(lease + time.Duration(s.rng.Intn(1000))*time.Millisecond)
	s.mu.RLock()
	v := s.procs[with[0]]
	s.mu.RUnlock()
	s.down(v, true)
	for _, a := range against {
		s.on(a, func(t *faultnet.Transport) { t.Unblock(s.id(v.slot)); t.UnblockFrom(s.id(v.slot)) })
	}
	s.restart(v.slot)
	for _, b := range append(with[1:], l.slot) {
		cut(v.slot, b)
	}
}

// leaderReplacedDuringWrites is the case a leader's look at its lease after each
// write is for: its votes run out while its last writes are on their way, and
// they reach replicas that have answered the next leader's questions but not
// heard yet that it leads, and so acknowledge them.
func (s *sim) leaderReplacedDuringWrites() {
	l := s.leader()
	if l == nil {
		return
	}
	s.c.lateWrites.Add(1)
	s.logf("leader %s loses its votes while its writes are late", l.name())
	s.healNet()
	for a := range s.n {
		for b := range s.n {
			switch {
			case a == b:
			case a == l.slot:
				l.Net.Delay(s.id(b), 400*time.Millisecond, 580*time.Millisecond)
				l.Net.DropType(s.id(b), gossip.LeaderVoteMsg)
			default:
				s.on(a, func(t *faultnet.Transport) {
					if b == l.slot {
						t.Block(l.ID()) // or its successor would learn of the writes from it
						return
					}
					t.DelayType(s.id(b), gossip.LeaderHeartbeatMsg, 300*time.Millisecond, 600*time.Millisecond)
				})
			}
		}
	}
	// A key of its own for each write, so that none is refused because the key is
	// held, and the others going for the same ones.
	s.lateSets++
	var wg sync.WaitGroup
	end := now() + 2*lease
	for _, p := range s.up() {
		for w := range 100 {
			key := fmt.Sprintf("late%d-%d", s.lateSets, w)
			p.wg.Add(1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer p.wg.Done()
				if p == l {
					time.Sleep(time.Duration(w) * lease / 100)
					s.take(p, key)
					return
				}
				for time.Sleep(lease / 2); now() < end; time.Sleep(20 * time.Millisecond) {
					if p.el.IsLeader() && s.take(p, key) {
						return
					}
				}
			}()
		}
	}
	wg.Wait()
	s.healNet()
}

// take makes one attempt at a lock and leaves it to expire.
func (s *sim) take(p *proc, key string) bool {
	s.chk.Lock()
	before := s.chk.highest[key]
	s.chk.Unlock()
	lk, err := p.pool.TryAcquire(key, maxTTL)
	s.note(key, "%s acquire: %v", p.name(), err)
	if err != nil {
		return false
	}
	s.granted(p, key, lk, before)
	return true
}

// step makes one random change.
func (s *sim) step() {
	minority := (s.n - 1) / 2
	switch r := s.rng.Intn(130); {
	case r >= 118:
		s.raiseTerm()
	case r >= 112:
		s.leaderReplacedDuringWrites()
	case r >= 106: // the leader keeps a bare majority, one voter of which restarts on the other side
		s.voterChangesSides(minority)
	case r >= 100: // everything the leader sends is late, votes and pushes alike
		l := s.leader()
		if l == nil {
			return
		}
		s.c.slowLeader.Add(1)
		s.logf("slow leader %s", l.name())
		for i := range s.n {
			if i != l.slot {
				l.Net.Delay(s.id(i), 350*time.Millisecond, 550*time.Millisecond)
			}
		}
	case r < 22: // crash or stop, now and then the leader
		if s.lost() >= minority {
			return
		}
		p := s.pick()
		if s.rng.Intn(2) == 0 {
			if l := s.leader(); l != nil {
				p = l
			}
		}
		if p == nil || !p.synced.Load() {
			return
		}
		crash := s.rng.Intn(3) > 0
		if crash {
			s.c.crashes.Add(1)
		} else {
			s.c.graceful.Add(1)
		}
		quick := s.rng.Intn(2) == 0
		s.logf("down %s crash=%v leader=%v quickRestart=%v", p.name(), crash, p.el.IsLeader(), quick)
		s.down(p, crash)
		if quick {
			s.restart(p.slot)
		}
	case r < 42:
		var down []int
		s.mu.RLock()
		for i, p := range s.procs {
			if p == nil {
				down = append(down, i)
			}
		}
		s.mu.RUnlock()
		if len(down) > 0 {
			s.restart(down[s.rng.Intn(len(down))])
		}
	case r < 52: // split in two, both ways
		perm := s.rng.Perm(s.n)
		cut := 1 + s.rng.Intn(s.n-1)
		s.c.splits.Add(1)
		s.logf("split %v | %v", perm[:cut], perm[cut:])
		for _, a := range perm[:cut] {
			for _, b := range perm[cut:] {
				s.block(a, b)
				s.block(b, a)
			}
		}
	case r < 59: // one side cannot reach the other
		perm := s.rng.Perm(s.n)
		cut := 1 + s.rng.Intn(s.n-1)
		s.c.oneway.Add(1)
		s.logf("one way: %v cannot send to %v", perm[:cut], perm[cut:])
		for _, a := range perm[:cut] {
			for _, b := range perm[cut:] {
				s.block(a, b)
			}
		}
	case r < 66: // one link
		perm := s.rng.Perm(s.n)
		s.c.links.Add(1)
		both := s.rng.Intn(2) == 0
		s.logf("link %d-%d down both=%v", perm[0], perm[1], both)
		s.block(perm[0], perm[1])
		if both {
			s.block(perm[1], perm[0])
		}
	case r < 73:
		perm := s.rng.Perm(s.n)
		d := time.Duration(10+s.rng.Intn(500)) * time.Millisecond
		s.c.delays.Add(1)
		s.logf("delay %d->%d up to %v", perm[0], perm[1], d)
		s.on(perm[0], func(t *faultnet.Transport) { t.Delay(s.id(perm[1]), 0, d) })
	case r < 80:
		perm := s.rng.Perm(s.n)
		q := s.rng.Float64() * 0.6
		reply := s.rng.Intn(2) == 0
		s.c.drops.Add(1)
		s.logf("drop %d->%d %.2f reply=%v", perm[0], perm[1], q, reply)
		s.on(perm[0], func(t *faultnet.Transport) {
			if reply {
				t.DropReplyRate(s.id(perm[1]), q)
			} else {
				t.DropRate(s.id(perm[1]), q)
			}
		})
	case r < 86:
		perm := s.rng.Perm(s.n)
		s.c.dups.Add(1)
		s.logf("duplicate %d->%d", perm[0], perm[1])
		s.on(perm[0], func(t *faultnet.Transport) { t.Duplicate(s.id(perm[1]), 0.5) })
	default:
		s.c.heals.Add(1)
		s.logf("heal the network")
		s.healNet()
	}
}

func (s *sim) id(slot int) gossip.NodeID { return gossip.NodeID(uuid.MustParse(s.ids[slot])) }

func (s *sim) on(slot int, fn func(*faultnet.Transport)) {
	s.mu.RLock()
	p := s.procs[slot]
	s.mu.RUnlock()
	if p != nil {
		fn(p.Net)
	}
}

// block stops what a sends to b, whichever of them is running.
func (s *sim) block(a, b int) {
	s.on(a, func(t *faultnet.Transport) { t.Block(s.id(b)) })
	s.on(b, func(t *faultnet.Transport) { t.BlockFrom(s.id(a)) })
}

func (s *sim) healNet() {
	for _, p := range s.up() {
		p.Net.Heal()
		s.slowLinks(p)
	}
}

// slowLinks slows what p sends to and from the node that is to answer last.
func (s *sim) slowLinks(p *proc) {
	slow, err := strconv.Atoi(os.Getenv("SOAK_SLOW_NODE"))
	if err != nil || slow >= s.n {
		return
	}
	for i := range s.n {
		if i != p.slot && (p.slot == slow || i == slow) {
			p.Net.Delay(s.id(i), 5*time.Millisecond, 8*time.Millisecond)
		}
	}
}

// raiseTerm has the voters hear of a term above the leader's, as from a candidate that
// has asked for it and given up. The leader has to move above it, and goes on leading.
func (s *sim) raiseTerm() {
	p := s.pick()
	if p == nil {
		return
	}
	s.c.raises.Add(1)
	msg := struct {
		Kind        uint8     `msgpack:"k" json:"k"`
		Term        uint64    `msgpack:"t" json:"t"`
		Elected     bool      `msgpack:"e,omitempty" json:"e,omitempty"`
		LeaderTime  time.Time `msgpack:"ts" json:"ts"`
		Incarnation uint64    `msgpack:"i" json:"i"`
	}{Kind: 2, Term: p.el.Term() + uint64(s.rng.Intn(3000)), Incarnation: 1} // no process of this node
	s.logf("%s gives up term %d", p.name(), msg.Term)
	for i := range s.n {
		if n := p.Cluster.GetNode(s.id(i)); n != nil && i != p.slot && s.rng.Intn(3) > 0 {
			_ = p.Cluster.SendToReliable(n, gossip.LeaderVoteMsg, &msg)
		}
	}
}

func (s *sim) restart(slot int) {
	s.c.restarts.Add(1)
	s.logf("start n%d", slot)
	s.start(slot)
}

// settle heals everything and checks that service comes back in time.
func (s *sim) settle() {
	s.healNet()
	s.mu.RLock()
	var down []int
	for i, p := range s.procs {
		if p == nil {
			down = append(down, i)
		}
	}
	s.mu.RUnlock()
	for _, i := range down {
		s.restart(i)
	}
	s.healNet()
	s.logf("full heal")
	at := time.Now()
	waiting := s.up()
	var last error
	for len(waiting) > 0 {
		if s.envErrors.Load() > 0 {
			return // reported by TestSoak
		}
		if time.Since(at) > healBound {
			s.chk.Lock()
			var st []string
			for _, p := range s.up() {
				st = append(st, fmt.Sprintf("%s[leads=%v has=%v term=%d alive=%d baseline=%d quorum=%d synced=%v]", p.name(), p.el.IsLeader(),
					p.el.HasLeader(), p.el.Term(), p.Cluster.NumAliveNodes(), p.el.BaselineSize(), p.el.QuorumSize(), p.synced.Load()))
			}
			s.failLocked("%v after a full heal %d nodes cannot take locks: %v; %s", healBound, len(waiting), last, strings.Join(st, " "))
			s.chk.Unlock()
			return
		}
		var still []*proc
		for _, p := range waiting {
			lk, err := p.pool.TryAcquire("heal-"+p.name(), minTTL)
			if err != nil {
				last = err
				still = append(still, p)
				continue
			}
			_ = lk.Release()
		}
		waiting = still
		time.Sleep(10 * time.Millisecond)
	}
	d := time.Since(at)
	s.chk.Lock()
	s.chk.worst = max(s.chk.worst, d)
	s.chk.Unlock()
	s.logf("all nodes take locks %v after the heal", d.Round(time.Millisecond))
}

func (s *sim) run(d time.Duration) {
	for i := range s.n {
		s.start(i)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); s.watch(done) }()
	if zones {
		wg.Add(1)
		go func() { defer wg.Done(); s.neighbours(done) }()
	}

	s.settle()
	end := time.Now().Add(d)
	for time.Now().Before(end) && !s.violated() && s.envErrors.Load() == 0 {
		for range 6 + s.rng.Intn(10) {
			s.step()
			time.Sleep(time.Duration(50+s.rng.Intn(1200)) * time.Millisecond)
		}
		s.settle()
		// Let every node catch up before the next round of crashes.
		for i := 0; s.lost() > 0 && i < 500; i++ {
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(time.Duration(s.rng.Intn(1500)) * time.Millisecond)
	}
	for _, p := range s.up() {
		s.down(p, false)
	}
	close(done)
	wg.Wait()
}

// freeAddr picks an address below the ports the system hands out to outgoing
// connections: one of those could take a node's port while the node is down.
func freeAddr(t *testing.T, taken []string) string {
	for range 1000 {
		addr := fmt.Sprintf("127.0.0.1:%d", 20000+rand.Intn(12000))
		if slices.Contains(taken, addr) {
			continue
		}
		l, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		l.Close()
		u, err := net.ListenPacket("udp", addr)
		if err != nil {
			continue
		}
		u.Close()
		return addr
	}
	t.Fatal("no free port")
	return ""
}

func TestSoak(t *testing.T) {
	m, _ := strconv.ParseFloat(os.Getenv("SOAK_MINUTES"), 64)
	if m <= 0 {
		t.Skip("set SOAK_MINUTES")
	}
	seed, err := strconv.ParseInt(os.Getenv("SOAK_SEED"), 10, 64)
	if err != nil {
		seed = time.Now().UnixNano() % 1_000_000
	}
	sizes := os.Getenv("SOAK_SIZES")
	if sizes == "" {
		sizes = "3,4,5"
	}
	var file *os.File
	if name := os.Getenv("SOAK_LOG"); name != "" {
		if file, err = os.Create(name); err != nil {
			t.Fatal(err)
		}
		defer file.Close()
	}
	for _, sz := range strings.Split(sizes, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(sz))
		if err != nil || n < 3 || n > maxNodes {
			t.Fatalf("bad size %q", sz)
		}
		t.Run(fmt.Sprintf("N=%d", n), func(t *testing.T) {
			s := &sim{t: t, n: n, seed: seed, rng: rand.New(rand.NewSource(seed + int64(n))), net: faultnet.NewNetwork(), logFile: file,
				procs: make([]*proc, n), lives: make([]int, n)}
			s.chk.claims, s.chk.highest = map[string]*claim{}, map[string]lock.Token{}
			s.chk.termOf, s.chk.freedAt = map[uint64]*proc{}, map[gossip.NodeID]time.Duration{}
			s.chk.freedFor = map[gossip.NodeID]string{}
			for range n {
				s.ids = append(s.ids, uuid.NewString())
			}
			sort.Strings(s.ids)
			for i := range n {
				s.addrs = append(s.addrs, freeAddr(t, s.addrs))
				s.net.SetAddress(s.id(i), s.addrs[i])
			}
			t.Logf("N=%d MinClusterSize=%d seed=%d for %v minutes", n, n/2+1, seed, m)
			s.run(time.Duration(m * float64(time.Minute)))
			if e := s.envErrors.Load(); e > 0 {
				t.Errorf("ENVIRONMENT, not a protocol failure: %d dials failed for want of ports or files (%v); run ended early", e, s.envLast.Load())
			}
			c := &s.c
			t.Logf("N=%d seed=%d: terms led %d, grants %d, contended %d, extends %d, releases %d, left to expire %d, failed %d, of the other zone %d", n, seed,
				c.elections.Load(), c.grants.Load(), c.contended.Load(), c.extends.Load(), c.releases.Load(), c.abandoned.Load(), c.failed.Load(), c.theirs.Load())
			t.Logf("N=%d faults: crashes %d, graceful stops %d, restarts %d, splits %d, one-way %d, single links %d, delays %d, drops %d, duplications %d, slow leaders %d, leaders replaced during writes %d, voters restarted across a split %d, terms given up %d, heals %d", n,
				c.crashes.Load(), c.graceful.Load(), c.restarts.Load(), c.splits.Load(), c.oneway.Load(), c.links.Load(), c.delays.Load(), c.drops.Load(), c.dups.Load(), c.slowLeader.Load(), c.lateWrites.Load(), c.sides.Load(), c.raises.Load(), c.heals.Load())
			t.Logf("N=%d checks: leadership samples %d, overlaps excused by a holder that the leader could not reach %d, slowest service after a full heal %v, violations %d", n,
				c.samples.Load(), c.excusedOverlaps.Load(), s.chk.worst.Round(time.Millisecond), s.chk.problems)
		})
	}
}
