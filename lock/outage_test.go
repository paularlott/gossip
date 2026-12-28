package lock

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/leader"
	"github.com/stretchr/testify/require"
)

// Tests of what is left behind when nodes go away: how long there are no locks,
// and which ones stay locked for nobody.

// electedNode is a node with a real election. They belong to a zone, as in an
// application with several sites, and share the cluster with a node of another zone that has an election and locks of its
// own.
type electedNode struct {
	*clustertest.Node
	election *leader.LeaderElection
	pool     *Pool
}

func attachElected(n *clustertest.Node, minimum, expected int, cfg Config) *electedNode {
	return attachInZone(n, "ours", minimum, expected, cfg)
}

func attachInZone(n *clustertest.Node, zone string, minimum, expected int, cfg Config) *electedNode {
	n.Cluster.LocalMetadata().SetString("zone", zone)
	ec := leader.DefaultConfig()
	ec.LeaderCheckInterval = 100 * time.Millisecond
	ec.LeaderTimeout = time.Second
	ec.MinClusterSize, ec.ExpectedClusterSize = minimum, expected
	ec.MetadataCriteria = map[string]string{"zone": zone}
	e := &electedNode{Node: n, election: leader.NewLeaderElection(n.Cluster, ec)}
	e.election.Start()
	n.OnStop(e.election.Stop)
	cfg.Name, cfg.MinTTL = "p", 100*time.Millisecond
	e.pool = NewPool(n.Cluster, e.election, &cfg)
	n.OnStop(e.pool.Close)
	return e
}

func electedNodes(t *testing.T, count, minimum, expected int, cfg Config) []*electedNode {
	t.Helper()
	nodes, _ := withNeighbour(t, count, minimum, expected, cfg)
	return nodes
}

func withNeighbour(t *testing.T, count, minimum, expected int, cfg Config) (nodes []*electedNode, neighbour *electedNode) {
	t.Helper()
	built := clustertest.Build(t, count+1)
	for _, n := range built[:count] {
		nodes = append(nodes, attachElected(n, minimum, expected, cfg))
	}
	neighbour = attachInZone(built[count], "theirs", 1, 1, cfg)
	waitFor(t, 15*time.Second, neighbour.pool.synced.Load)
	for _, n := range nodes {
		waitFor(t, 15*time.Second, n.pool.synced.Load)
	}
	return nodes, neighbour
}

func servingLeader(t *testing.T, nodes []*electedNode, limit time.Duration) (ldr *electedNode) {
	t.Helper()
	waitFor(t, limit, func() bool {
		for _, n := range nodes {
			if n.Alive() && n.election.IsLeader() && n.pool.tbl.servingNow() {
				ldr = n
				return true
			}
		}
		return false
	})
	return ldr
}

func without(nodes []*electedNode, x *electedNode) (out []*electedNode) {
	for _, n := range nodes {
		if n != x {
			out = append(out, n)
		}
	}
	return out
}

// Four nodes, and no others by the operator's word, of which three are needed. One is down, for good or for long, and
// another restarts: two are left that have forgotten nothing, and any lock is
// missing on one of the four at most.
func TestRestartWhileOneOfFourIsDown(t *testing.T) {
	cfg := Config{MaxTTL: 40 * time.Second}
	for _, tc := range []struct {
		name           string
		left           bool // the one that is down said so
		leaderRestarts bool
		crashes        bool
	}{
		{name: "crashed, leader restarts", leaderRestarts: true},
		{name: "crashed, leader crashes and restarts", leaderRestarts: true, crashes: true},
		{name: "left, leader restarts", left: true, leaderRestarts: true},
		{name: "crashed, follower restarts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := electedNodes(t, 4, 3, 4, cfg)
			ldr := servingLeader(t, nodes, 10*time.Second)
			rest := without(nodes, ldr)
			if tc.left {
				rest[2].Retire()
			} else {
				rest[2].Crash()
			}
			rest = rest[:2]
			waitFor(t, 10*time.Second, func() bool { return ldr.Cluster.NumAliveNodes() == 4 }) // with the neighbour
			victim, holder, other := ldr, rest[0], rest[1]
			if !tc.leaderRestarts {
				victim, other = other, ldr
			}
			var lk *Lock
			waitFor(t, 10*time.Second, func() bool {
				var err error
				lk, err = holder.pool.TryAcquire("k", 35*time.Second)
				return err == nil
			})

			start := time.Now()
			if tc.crashes {
				victim.Crash()
			} else {
				victim.Retire()
			}
			id := victim.ID().String()
			back := attachElected(clustertest.NewNode(t, victim.Label+"'", clustertest.WithAddr(victim.Addr),
				clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id })), 3, 4, cfg)
			require.NoError(t, back.Cluster.Join([]string{holder.Addr}))
			waitFor(t, 20*time.Second, func() bool {
				probe, err := other.pool.TryAcquire("probe", time.Second)
				if err != nil {
					return false
				}
				_ = probe.Release()
				return true
			})
			t.Logf("locks again after %v", time.Since(start).Round(time.Millisecond))
			_, err := other.pool.TryAcquire("k", time.Second)
			require.ErrorIs(t, err, ErrLockNotAcquired)
			require.NoError(t, lk.Release())
		})
	}
}

func noCancelsPending(p *Pool) bool {
	p.cancelsMu.Lock()
	defer p.cancelsMu.Unlock()
	return len(p.cancels) == 0
}

func (n *fakeNode) holds(key string) bool {
	n.pool.tbl.mu.Lock()
	defer n.pool.tbl.mu.Unlock()
	e := n.pool.tbl.bucket(key)[key]
	return e != nil && e.held
}

// The leader grants a lock, reaches nobody with it and is cut off. Its successor,
// which has never heard of the lock, confirms that it is cancelled. When the old
// leader is back it must not bring the lock with it.
func TestGrantOfAnOldLeaderDoesNotReturn(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{ReplicationTimeout: 300 * time.Millisecond})
	a, b, c := nodes[0], nodes[1], nodes[2]
	elect(nodes, a, 5)
	waitServing(t, nodes, a)
	for _, n := range nodes[1:] {
		a.Net.Block(n.ID()) // what it sends is lost, but it answers
	}
	_, err := c.pool.TryAcquire("k", 40*time.Second)
	require.Error(t, err)
	b.Net.Block(a.ID())
	c.Net.Block(a.ID())
	elect(nodes[1:], b, 6)
	waitFor(t, 5*time.Second, b.pool.tbl.servingNow)
	waitFor(t, 5*time.Second, func() bool { return noCancelsPending(c.pool) })
	require.True(t, a.holds("k"), "setup")

	for _, n := range nodes[1:] {
		a.Net.Unblock(n.ID())
		n.Net.Unblock(a.ID())
	}
	a.f.followTo(b.ID(), 6)
	require.Never(t, func() bool { return b.holds("k") || c.holds("k") }, 2*time.Second, 5*time.Millisecond)

	// Nor at the next election, whether another node leads or the old one again.
	elect(nodes, c, 7)
	waitFor(t, 5*time.Second, c.pool.tbl.servingNow)
	require.False(t, heldAt(t, c.pool, "k"))
	elect(nodes, a, 8)
	waitFor(t, 5*time.Second, a.pool.tbl.servingNow)
	require.False(t, heldAt(t, a.pool, "k"))
}

// The same when one replica had the grant, too few for it to be durable. It is
// released everywhere as soon as the leader that confirmed the cancellation hears
// of it.
func TestCancelledGrantOnAReplicaIsReleased(t *testing.T) {
	nodes := fakeNodes(t, 4, Config{ReplicationTimeout: 300 * time.Millisecond})
	a, b, c, d := nodes[0], nodes[1], nodes[2], nodes[3]
	elect(nodes, a, 5)
	waitServing(t, nodes, a)
	a.Net.Block(b.ID())
	a.Net.Block(c.ID())
	d.Net.Block(b.ID()) // d keeps it to itself
	d.Net.Block(c.ID())
	_, err := c.pool.TryAcquire("k", 40*time.Second)
	require.Error(t, err)
	waitFor(t, 5*time.Second, func() bool { return d.holds("k") })
	a.Net.Cut()

	for _, n := range []*fakeNode{b, c} {
		n.Net.Block(d.ID())
		n.f.mu.Lock()
		n.f.size = 3 // two are enough
		n.f.mu.Unlock()
	}
	elect(nodes[1:3], b, 6)
	waitFor(t, 5*time.Second, b.pool.tbl.servingNow)
	waitFor(t, 5*time.Second, func() bool { return noCancelsPending(c.pool) })
	require.True(t, d.holds("k"), "setup")

	b.Net.Heal()
	c.Net.Heal()
	d.Net.Heal()
	d.f.followTo(b.ID(), 6)
	waitFor(t, 10*time.Second, func() bool { return !b.holds("k") && !c.holds("k") && !d.holds("k") })
	b.pool.tbl.mu.Lock()
	e := b.pool.tbl.bucket("k")["k"]
	b.pool.tbl.mu.Unlock()
	require.NotNil(t, e, "it was heard of")
	require.False(t, e.held)
}

// The pushes of a grant arrive, but only after the leader has been replaced: the
// caller is told that it has no lock, and the key does not stay taken.
func TestGrantCommittedTooLate(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{ReplicationTimeout: 3 * time.Second})
	a, b, c := nodes[0], nodes[1], nodes[2]
	elect(nodes, a, 5)
	waitServing(t, nodes, a)
	for _, n := range nodes[1:] {
		a.Net.Delay(n.ID(), 600*time.Millisecond, 600*time.Millisecond)
	}
	done := make(chan error, 1)
	go func() {
		_, err := a.pool.TryAcquire("k", 40*time.Second)
		done <- err
	}()
	waitFor(t, 5*time.Second, func() bool { return a.holds("k") })
	a.f.lose() // the replicas do not know of it yet, so they acknowledge
	require.Error(t, <-done)
	a.Net.Heal()
	waitFor(t, 5*time.Second, func() bool { return b.holds("k") || c.holds("k") })
	elect(nodes, b, 6)
	waitFor(t, 5*time.Second, b.pool.tbl.servingNow)
	waitFor(t, 10*time.Second, func() bool { return !heldAt(t, b.pool, "k") })
	_, err := c.pool.TryAcquire("k", 5*time.Second)
	require.NoError(t, err)
}

// pageOf is what a node that does not lead tells another.
func pageOf(tbl *table) []replicaEntry {
	out, _, _ := tbl.page(pageCursor{}, 1<<30, false)
	return out
}

func TestUnconfirmedGrant(t *testing.T) {
	mine := claim{owner: newID(), id: 7}
	grant := func() (*table, replicaEntry) {
		tbl := newTable(time.Minute)
		serve(tbl, 5)
		e, ok, _ := tbl.acquireAs("k", mine, 30*time.Second)
		require.True(t, ok)
		return tbl, e
	}

	tbl, e := grant()
	require.Empty(t, tbl.sample(10))
	require.Empty(t, pageOf(tbl))
	require.Len(t, tbl.snapshot(), 1, "a node that catches up may have acknowledged it before it restarted")
	require.True(t, tbl.confirm("k", e.Token))
	require.Len(t, tbl.sample(10), 1)
	require.Len(t, pageOf(tbl), 1)
	tbl.assumeLeadership(6)
	require.Equal(t, 1, tbl.entryCount())

	// Its release is known to all, for replicas may have the grant.
	tbl, e = grant()
	_, ok, _ := tbl.release("k", e.Token)
	require.True(t, ok)
	require.Len(t, pageOf(tbl), 1)
	require.False(t, tbl.confirm("k", e.Token), "released meanwhile")

	// It does not get into a later term, but outlasts a gap in the same one.
	tbl, e = grant()
	tbl.relinquishLeadership()
	tbl.assumeLeadership(5)
	require.True(t, tbl.confirm("k", e.Token))
	tbl, e = grant()
	tbl.assumeLeadership(6)
	require.Zero(t, tbl.entryCount())
	require.False(t, tbl.confirm("k", e.Token))

	// The caller asks the next leader with the same ID. That one has never heard of
	// the grant and makes another ...
	tbl, _ = grant()
	next := newTable(time.Minute)
	serve(next, 6)
	again, ok, _ := next.acquireAs("k", mine, 30*time.Second)
	require.True(t, ok)
	require.True(t, tbl.applyEntry(again))
	require.Equal(t, again.Token, pageOf(tbl)[0].Token)

	// ... or has it from a replica and goes on with it. The old leader's copy is one
	// of those that count then, and must not be withheld.
	tbl, e = grant()
	next = newTable(time.Minute)
	next.applyEntry(e)
	serve(next, 6)
	again, ok, _ = next.acquireAs("k", mine, 30*time.Second)
	require.True(t, ok)
	require.Equal(t, e.Token, again.Token)
	require.Empty(t, pageOf(tbl))
	tbl.applyEntry(again)
	require.Len(t, pageOf(tbl), 1)
}

func TestCancellationOutlastsTheGrantItIsAbout(t *testing.T) {
	tbl := newTable(time.Minute)
	clock := time.Now()
	setNow(tbl, func() time.Time { return clock })
	serve(tbl, 6)
	owner := newID()

	// One that finds its grant is remembered by the tombstone.
	tbl.acquireAs("found", claim{owner: owner, id: 1}, 30*time.Second)
	tbl.cancel("found", 1)
	require.Empty(t, tbl.cancelled)
	tbl.cancel("k", 2)
	require.Len(t, tbl.cancelled, 1)

	clock = clock.Add(time.Minute) // as long as a lock can last
	tbl.reap()
	old := wireGrant("k", Token{Term: 5, Counter: 1}, owner, 5*time.Second)
	old.AcquireID = 2
	tbl.applyEntry(old)
	held, _, _, _, _ := tbl.query("k")
	require.False(t, held)
	tombs := tbl.takeRevoked()
	require.Len(t, tombs, 1)
	require.True(t, !tombs[0].Held && tombs[0].Token == old.Token)
	require.Empty(t, tbl.takeRevoked())
	tbl.applyEntry(old)
	require.Empty(t, tbl.takeRevoked(), "known by now")
	old.Key, old.AcquireID = "other", 3
	tbl.applyEntry(old)
	held, _, _, _, _ = tbl.query("other")
	require.True(t, held, "nobody cancelled this one")

	clock = clock.Add(retainGrace + time.Second)
	tbl.reap()
	require.Empty(t, tbl.cancelled)
	require.Empty(t, tbl.finished)
}

// With real elections: the leader's links fail with requests under way, first in one
// direction or at once in both, and come back when another leads. No key stays
// locked for those who were told that they do not have it.
func TestLeaderCutOffLeavesNoLocks(t *testing.T) {
	for _, oneWayFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("one way first=%v", oneWayFirst), func(t *testing.T) {
			t.Parallel()
			nodes := electedNodes(t, 4, 3, 0, Config{MaxTTL: 10 * time.Minute})
			ldr := servingLeader(t, nodes, 10*time.Second)
			rest := without(nodes, ldr)
			var wg sync.WaitGroup
			var stop atomic.Bool
			for i, n := range rest {
				for j := range 20 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						var err error
						for k := 0; err == nil && !stop.Load(); k++ {
							ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
							var lk *Lock
							if lk, err = n.pool.Acquire(ctx, fmt.Sprintf("k%d-%d-%d", i, j, k), 5*time.Minute); err == nil {
								err = lk.Release()
							}
							cancel()
						}
					}()
				}
			}
			time.Sleep(200 * time.Millisecond)
			if oneWayFirst {
				for _, n := range rest {
					ldr.Net.Block(n.ID())
				}
				time.Sleep(200 * time.Millisecond)
			}
			ldr.Net.Cut()
			time.Sleep(200 * time.Millisecond)
			stop.Store(true)
			wg.Wait()
			servingLeader(t, rest, 15*time.Second)
			for _, n := range rest {
				waitFor(t, 30*time.Second, func() bool { return noCancelsPending(n.pool) })
			}
			ldr.Net.Heal()
			ldr.Net.Uncut()
			waitFor(t, 60*time.Second, func() bool {
				return ldr.Cluster.NumAliveNodes() == 5 && ldr.election.HasLeader() && !ldr.election.IsLeader()
			})
			// What it has to say is gossiped several times.
			time.Sleep(3 * time.Second)
			require.Zero(t, servingLeader(t, nodes, 20*time.Second).pool.tbl.count(), "locks that nobody has")
		})
	}
}

// A holder whose clock is a little slow keeps to ValidUntil. The lock is not given
// to anybody else before that.
func TestValidUntilAllowsForSlowClocks(t *testing.T) {
	p, f, c := newLeaderPool(t, &Config{Name: "p", MinTTL: 100 * time.Millisecond, MaxTTL: time.Minute})
	defer c.Stop()
	defer p.Close()
	takeOffice(t, p, f, c, 2)
	start := time.Now()
	setNow(p.tbl, func() time.Time { return start.Add(time.Since(start) * 109 / 100) })
	const ttl = 3 * time.Second
	first, err := p.TryAcquire("k", ttl)
	require.NoError(t, err)
	require.InDelta(t, 0.9*ttl.Seconds(), time.Until(first.ValidUntil()).Seconds(), 0.2)
	for {
		if _, err := p.TryAcquire("k", time.Second); err == nil {
			require.LessOrEqual(t, time.Until(first.ValidUntil()), time.Duration(0))
			break
		}
		time.Sleep(time.Millisecond)
	}

	// An extension by less does not take away what there was.
	lk, err := p.TryAcquire("other", 40*time.Second)
	require.NoError(t, err)
	before := lk.ValidUntil()
	require.NoError(t, lk.Extend(time.Second))
	require.Equal(t, before, lk.ValidUntil())
	require.NoError(t, lk.Extend(50*time.Second))
	require.InDelta(t, 45, time.Until(lk.ValidUntil()).Seconds(), 1)
}

func TestFigures(t *testing.T) {
	now := time.Now()
	const keep = time.Minute
	g := figures{nowFn: func() time.Time { return now }}
	check := func(what string, size, floor int) {
		t.Helper()
		s, f, _ := bounds(g.list(keep))
		require.Equal(t, []int{size, floor}, []int{s, f}, what)
	}
	check("nothing noted", 0, 0)
	g.note(figure{5, 3, 0})
	check("the first", 5, 3)
	now = now.Add(time.Hour)
	g.note(figure{4, 3, 0})
	check("a node has left just now", 5, 3)
	now = now.Add(keep)
	check("still", 5, 3)
	now = now.Add(time.Millisecond)
	check("long enough ago", 4, 3)

	// Another one remembers more, and for how long it has been so goes along.
	g.learn(keep, wireFigure{Size: 6, Floor: 4}, wireFigure{Size: 9, Floor: 2, AgeMs: 40_000})
	check("all together", 9, 2)
	now = now.Add(21 * time.Second)
	check("the oldest is gone", 6, 3)
	g.learn(keep, wireFigure{Size: 9, Floor: 2, AgeMs: 1 << 60}, wireFigure{Size: 8, Floor: 2, AgeMs: -1 << 60})
	check("senseless ages", 8, 2)
	now = now.Add(2 * keep)
	check("all gone", 4, 3)
	g.learn(keep)
	check("one that says nothing may have written to any number", 4, 0)

	// A promise counts only once it is the only one there has been for long enough.
	promised := func() int { _, _, fixed := bounds(g.list(keep)); return fixed }
	now = now.Add(2 * keep)
	g.note(figure{4, 3, 4})
	require.Zero(t, promised())
	now = now.Add(keep + time.Millisecond)
	require.Equal(t, 4, promised())
	g.learn(keep, wireFigure{Size: 4, Floor: 3, Fixed: 5})
	require.Zero(t, promised())
	now = now.Add(keep + time.Millisecond)
	g.learn(keep, wireFigure{Size: 4, Floor: 3, Fixed: 4})
	require.Equal(t, 4, promised())
	g.learn(keep)
	require.Zero(t, promised())
}

// The figures get about: a node that catches up has the leader's, and a leader that
// recovers those of the others, however few it sees itself.
func TestFiguresTravel(t *testing.T) {
	nodes := fakeNodes(t, 4, Config{})
	for _, n := range nodes {
		n.f.mu.Lock()
		n.f.min = 3
		n.f.mu.Unlock()
		n.pool.figures.mu.Lock()
		n.pool.figures.now, n.pool.figures.past = figure{}, nil // from before that
		n.pool.figures.mu.Unlock()
	}
	a, b := nodes[0], nodes[1]
	of := func(n *fakeNode) (int, int) {
		size, floor, _ := bounds(n.pool.figures.list(n.pool.figuresKept()))
		return size, floor
	}
	elect(nodes, a, 5)
	waitServing(t, nodes, a)
	size, floor := of(b)
	require.Equal(t, []int{4, 3}, []int{size, floor})

	b.restartPool(2, a, b)
	b.f.mu.Lock()
	b.f.min = 3
	b.f.mu.Unlock()
	b.f.followTo(a.ID(), 5)
	waitFor(t, 5*time.Second, b.pool.synced.Load)
	size, _ = of(b)
	require.Equal(t, 4, size)

	// Another minimum anywhere is heard of too, before it can do harm.
	a.f.mu.Lock()
	a.f.min = 2
	a.f.mu.Unlock()
	_, err := a.pool.TryAcquire("k", 5*time.Second)
	require.NoError(t, err)
	waitFor(t, 5*time.Second, func() bool {
		told := 0
		for _, n := range nodes[2:] {
			if _, floor := of(n); floor == 2 {
				told++
			}
		}
		return told > 0
	})

	// Nothing is certain with a W of its own.
	p := &Pool{config: (&Config{WriteReplicas: 3}).validate(), leadership: a.f}
	require.Zero(t, p.writeFloor())
}

// Two of four are cut off. A fifth node joins the other two, which can go on with it,
// and has a lock. One of the first two restarts on the other side of the split. There
// two of three have forgotten nothing, and have never heard of the fifth: they must not
// take themselves for enough. Longer than MaxTTL passes in between, so that nothing
// anybody remembers of the time before the split helps.
//
// With ExpectedClusterSize set the operator has promised that no fifth node comes,
// and the lock can be granted twice: loss 3 of the README, not asserted either way.
func TestJoinDuringASplit(t *testing.T) {
	for _, expected := range []int{0, 4} {
		t.Run(fmt.Sprintf("expected size %d", expected), func(t *testing.T) {
			t.Parallel()
			cfg := Config{MaxTTL: 12 * time.Second}
			nodes, neighbour := withNeighbour(t, 4, 3, expected, cfg)
			neighbour.Net.Cut() // or it would tell each side of the other
			ldr := servingLeader(t, nodes, 10*time.Second)
			rest := without(nodes, ldr)
			a, b, c := rest[0], rest[1], rest[2]
			split := func(x, y []*electedNode) {
				for _, p := range x {
					for _, q := range y {
						for _, l := range [][2]*electedNode{{p, q}, {q, p}} {
							l[0].Net.Block(l[1].ID())
							l[0].Net.BlockFrom(l[1].ID()) // a join goes to an address
						}
					}
				}
			}
			split([]*electedNode{ldr, a}, []*electedNode{b, c})
			time.Sleep(3 * time.Second)
			fifth := attachElected(clustertest.NewNode(t, "fifth"), 3, expected, cfg)
			split([]*electedNode{fifth}, []*electedNode{b, c})
			require.NoError(t, fifth.Cluster.Join([]string{ldr.Addr}))
			side := []*electedNode{ldr, a, fifth}
			servingLeader(t, side, 40*time.Second)
			for _, n := range side {
				waitFor(t, 15*time.Second, n.pool.synced.Load)
			}
			time.Sleep(cfg.MaxTTL + cfg.MaxTTL/10)
			holder := ldr
			if servingLeader(t, side, 10*time.Second) == ldr {
				holder = fifth
			}
			lk, err := holder.pool.TryAcquire("k", cfg.MaxTTL)
			require.NoError(t, err)

			a.Crash()
			id := a.ID().String()
			n := clustertest.NewNode(t, "a'", clustertest.WithAddr(a.Addr), clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id }))
			for _, x := range []*electedNode{ldr, fifth} {
				n.Net.Block(x.ID())
				n.Net.BlockFrom(x.ID())
				x.Net.Block(n.ID())
				x.Net.BlockFrom(n.ID())
			}
			back := attachElected(n, 3, expected, cfg)
			for _, x := range []*electedNode{b, c} {
				x.Net.Unblock(a.ID())
				x.Net.UnblockFrom(a.ID())
			}
			require.NoError(t, back.Cluster.Join([]string{b.Addr}))
			led := false
			for time.Now().Before(lk.ValidUntil()) {
				for _, x := range []*electedNode{back, b, c} {
					led = led || x.election.IsLeader()
					got, err := x.pool.TryAcquire("k", time.Second)
					if err != nil || !time.Now().Before(lk.ValidUntil()) {
						continue
					}
					if expected == 0 {
						t.Errorf("k granted under %s while another has it under %s for %v more", got.Token(), lk.Token(), time.Until(lk.ValidUntil()))
					} else {
						t.Logf("granted twice, as the README says: %s and %s", lk.Token(), got.Token())
					}
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			require.True(t, led, "the other side had no leader in time, so this shows nothing")
		})
	}
}

// A lock is released, which one node misses. The next grant of its key takes the
// place of the tombstone at the leader, never becomes durable, and is dropped. The
// tombstone must be back then, or the node that missed the release brings the lock
// back.
func TestDroppedGrantLeavesTheTombstone(t *testing.T) {
	nodes := fakeNodes(t, 4, Config{ReplicationTimeout: 300 * time.Millisecond, MaxTTL: 10 * time.Minute})
	l, a, b, c := nodes[0], nodes[1], nodes[2], nodes[3]
	for _, n := range nodes {
		n.f.mu.Lock()
		n.f.min, n.f.expected = 3, 4
		n.f.mu.Unlock()
		n.f.knows(true, nodes...)
	}
	elect(nodes, l, 5)
	waitServing(t, nodes, l)
	lk, err := a.pool.TryAcquire("k", 5*time.Minute)
	require.NoError(t, err)
	waitFor(t, 5*time.Second, func() bool { return a.holds("k") && b.holds("k") && c.holds("k") })
	for _, n := range nodes[:3] {
		n.Net.Block(c.ID())
		c.Net.Block(n.ID())
	}
	require.NoError(t, lk.Release())
	_, _, reason := l.pool.tbl.acquire(5, "k", claim{b.ID(), 1, 77}, time.Minute)
	require.Empty(t, reason)

	b.Crash()
	a.restartPool(4, l, a, c)
	a.f.mu.Lock()
	a.f.min, a.f.expected = 3, 4
	a.f.mu.Unlock()
	a.f.knows(true, nodes...)
	for _, n := range []*fakeNode{l, a, c} {
		n.Net.Heal()
	}
	elect([]*fakeNode{l, a, c}, l, 6)
	require.Never(t, func() bool {
		held, _, _, _, ready := l.pool.tbl.query("k")
		return ready && held
	}, 2*time.Second, time.Millisecond)
	waitFor(t, 15*time.Second, l.pool.tbl.servingNow)
	require.False(t, heldAt(t, l.pool, "k"))
}

func TestTombstoneUnderAnUnconfirmedGrant(t *testing.T) {
	clock := time.Now()
	owner := newID()
	start := func() (*table, Token) {
		tbl := newTable(time.Minute)
		setNow(tbl, func() time.Time { return clock })
		serve(tbl, 5)
		old, _, _ := tbl.tryAcquire("k", owner, 30*time.Second)
		tbl.release("k", old.Token)
		return tbl, old.Token
	}
	onlyTombstone := func(entries []replicaEntry, tok Token) {
		t.Helper()
		require.Len(t, entries, 1)
		require.True(t, !entries[0].Held && entries[0].Token == tok)
	}

	tbl, old := start()
	tbl.tryAcquire("k", owner, time.Second)
	onlyTombstone(pageOf(tbl), old)
	onlyTombstone(tbl.sample(10), old)
	require.True(t, tbl.snapshot()[0].Held)

	// It outlasts several grants that lead to nothing, and their expiry.
	clock = clock.Add(2 * time.Second)
	tbl.tryAcquire("k", owner, time.Second)
	onlyTombstone(pageOf(tbl), old)
	clock = clock.Add(2 * time.Second)
	tbl.reap()
	onlyTombstone(tbl.snapshot(), old)

	tbl.tryAcquire("k", owner, time.Second)
	tbl.assumeLeadership(6)
	onlyTombstone(tbl.snapshot(), old)
	clock = clock.Add(time.Minute + retainGrace)
	tbl.reap()
	require.Zero(t, tbl.entryCount())

	// Once it is confirmed the grant itself is what counts.
	tbl, _ = start()
	e, _, _ := tbl.tryAcquire("k", owner, 30*time.Second)
	require.True(t, tbl.confirm("k", e.Token))
	require.Equal(t, e.Token, pageOf(tbl)[0].Token)
	tbl.assumeLeadership(6)
	require.True(t, pageOf(tbl)[0].Held)
}
