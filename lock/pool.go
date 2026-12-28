package lock

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paularlott/gossip"
)

// Leadership is the slice of leader election that a Pool depends on.
//
// *leader.LeaderElection satisfies this. Keeping it an interface means a pool can
// be driven by a cluster-wide election or one scoped to a NodeGroup without the
// pool caring which, and lets tests substitute a controllable fake.
type Leadership interface {
	// HasLeader reports whether a leader is currently known and valid.
	HasLeader() bool

	// IsLeader reports whether the local node is that leader.
	IsLeader() bool

	// GetLeaderID returns the current leader's node ID.
	GetLeaderID() gossip.NodeID

	// Term returns the current election term. It must be higher for every new
	// leader, never go back, and belong to one leader only.
	Term() uint64

	// WriteQuorum returns how many nodes, the local one included, make a
	// majority of the group. It must not depend on how many are reachable.
	WriteQuorum() int

	// BaselineSize returns the size of the group, reachable or not.
	BaselineSize() int

	// WatchLeadership registers fn to be called whenever leadership state
	// changes, and immediately invokes it once with the current state so
	// callers need no separate initial read. The callback must not block; it
	// runs on the goroutine that observed the change. The pool reacts to
	// every change through this — it does not poll. The returned cancel
	// unregisters fn.
	WatchLeadership(fn func(isLeader bool, term uint64)) (cancel func())

	// Candidates returns the nodes over which leadership is contested — the
	// whole cluster's alive nodes for a cluster-wide election, or the group's
	// members for a MetadataCriteria-scoped one. The pool draws its replica
	// targets and recovery queries from this set, which is what keeps
	// replication inside the group for a group-scoped election.
	Candidates() []*gossip.Node
}

// Membership is implemented by a Leadership that knows who belongs to the group,
// as *leader.LeaderElection does. Without it a recovering leader never takes all
// the nodes that it knows of for the whole group.
type Membership interface {
	// Members returns the nodes of the group, reachable or not, without those
	// that have left it for good; those of which it is not known whether they
	// belong to it; and whether the former are all as far as can be told: no other
	// has turned up for a while.
	Members() (ids, unknown []gossip.NodeID, settled bool)
}

// FixedGroup is implemented by a Leadership that can be told how large the group
// is, as *leader.LeaderElection does. Without it, or with either at zero, a
// recovering leader cannot count on more than majorities.
type FixedGroup interface {
	// MinClusterSize returns what WriteQuorum is never below, zero for no floor.
	MinClusterSize() int
	// ExpectedClusterSize returns how many nodes there are, by the operator's
	// promise that no others join; zero without one.
	ExpectedClusterSize() int
}

// Tenured is implemented by a Leadership whose leader may move to a higher term
// without having ceased to lead, as *leader.LeaderElection does. Without it every
// change of term is taken for a change of leader, and followed by a recovery.
type Tenured interface {
	// Tenure reports in one snapshot whether this node leads, at which term, and
	// the term it has led from without a break: nobody else has led since.
	Tenure() (since, term uint64, leading bool)
}

// Pool provides distributed advisory locks with a single serialising authority
// — whoever currently holds leadership — and W-durable replication of every
// mutation to the wider group.
//
// All grants, releases, and extends are ordered by the leader and must be held by
// a majority of the group (see Config.WriteReplicas) before they are
// acknowledged; a fire-and-forget gossip layer then spreads entries across the
// whole group. A newly elected leader merges the replica state of a majority
// before it serves, instead of waiting out a warm-up period, which is what makes
// failover fast even when MaxTTL is minutes.
//
// Scope follows the election that is supplied. Give it a cluster-wide election
// and locks are cluster-wide; give it one scoped to a NodeGroup (via the
// election's MetadataCriteria) and that group coordinates instead. Any node
// may take locks either way, including nodes outside the group — though every
// node expected to hold replicas should create the pool.
type Pool struct {
	cluster    *gossip.Cluster
	leadership Leadership
	config     *Config
	tbl        *table
	registry   *registry

	mu     sync.Mutex
	closed bool

	// leadership tracking
	syncMu       sync.Mutex // serialises syncLeadership across event callbacks
	stateMu      sync.Mutex
	wasLeader    bool
	lastTerm     uint64
	recoverWG    sync.WaitGroup
	unwatch      func()          // cancels the leadership subscription
	ctx          context.Context // ends when the pool closes
	cancel       context.CancelFunc
	stopCh       chan struct{}
	doneCh       chan struct{}
	stateHandler gossip.HandlerID
	gossipTick   gossip.HandlerID

	// sweeping single-flights the anti-entropy work so a slow sweep skips
	// gossip ticks instead of piling up.
	sweeping atomic.Bool

	// synced means that this node has every mutation it ever acknowledged. A
	// node that has restarted has not, and does not know what it is missing,
	// until it has taken the full state from a serving leader or has opened as
	// leader itself.
	synced     atomic.Bool
	catchUpNow chan struct{} // makes catchUp try again at once
	instance   uint64        // see stateQueryResponse.Instance
	group      groupSize
	figures    figures
	roster     roster
	first      bool // see isFirst

	pushes pushQueues

	// dead has the nodes taken for dead that are being asked whether they are, and
	// whether news of their death has come again since.
	deadMu sync.Mutex
	dead   map[deadHolder]bool

	// outbox has entries waiting to be gossiped together.
	outboxMu sync.Mutex
	outbox   []replicaEntry

	// cancels has the acquisitions given up whose cancellation the leader has
	// not confirmed. A goroutine works on them while there are any.
	cancelsMu  sync.Mutex
	cancels    []abandoned
	cancelling bool
}

// abandoned is an acquisition that its caller has given up, until it would have
// expired anyway.
type abandoned struct {
	cancelItem
	until time.Time
}

// NewPool creates a lock pool driven by the supplied leadership.
//
// The election may be cluster-wide or NodeGroup-scoped; the pool simply asks it
// who the leader is. Pass the same Config.Name on every participating node.
func NewPool(cluster *gossip.Cluster, leadership Leadership, config *Config) *Pool {
	if cluster == nil {
		panic("lock: cluster must not be nil")
	}
	if leadership == nil {
		panic("lock: leadership must not be nil")
	}

	config = config.validate()

	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		ctx:        ctx,
		cancel:     cancel,
		cluster:    cluster,
		leadership: leadership,
		config:     config,
		tbl:        newTable(config.MaxTTL),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),

		catchUpNow: make(chan struct{}, 1),
		instance:   rand.Uint64(),
		dead:       make(map[deadHolder]bool),
	}

	p.registry = getOrCreateRegistry(cluster)
	p.first = isFirst(cluster, config.Name) // before anybody can ask
	p.registry.registerPool(config.Name, p)

	// Free a dead holder's locks promptly rather than waiting out their TTL.
	p.stateHandler = cluster.HandleNodeStateChangeFunc(p.handleNodeStateChange)

	// Subscribe to leadership changes. The immediate callback establishes
	// initial state; every later change arrives as an event. No polling.
	// The subscription is cancelled in Close so a stopped pool is not
	// retained by the election.
	p.unwatch = p.leadership.WatchLeadership(func(isLeader bool, term uint64) {
		p.syncLeadership()
		p.hurryCatchUp()
	})

	// Anti-entropy rides the cluster's gossip event — the library's own
	// state-exchange cadence, always running: that is the "eventually in
	// sync" backbone. Membership events handle the immediate reactions.
	p.gossipTick = cluster.HandleGossipFunc(p.onGossipEvent)

	// Take over the leader's state right away: until then this node's answer
	// does not count when a new leader recovers.
	p.spawn(p.catchUp)

	// Lifecycle goroutine: owns doneCh so Close can wait for shutdown.
	go func() {
		<-p.stopCh
		close(p.doneCh)
	}()

	return p
}

// spawn runs fn on a goroutine that Close waits for. It does nothing once the
// pool is closed: a callback racing Close must not add to the wait group after
// the wait has begun. It reports whether fn will run.
func (p *Pool) spawn(fn func()) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.recoverWG.Add(1)
	go func() {
		defer p.recoverWG.Done()
		fn()
	}()
	return true
}

// Close shuts the pool down. No handover is performed: replicas across the
// group already hold every acked mutation, and the next leader recovers by
// merging them.
func (p *Pool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()

	close(p.stopCh)
	p.cancel()
	<-p.doneCh
	p.recoverWG.Wait()

	if p.unwatch != nil {
		p.unwatch()
	}

	p.cluster.RemoveNodeStateChangeHandler(p.stateHandler)
	p.cluster.RemoveGossipHandler(p.gossipTick)
	p.tbl.close()
	p.registry.unregisterPool(p.config.Name)
}

// Name returns the pool's name.
func (p *Pool) Name() string { return p.config.Name }

// IsLeader reports whether this node currently serves the pool's lock table.
func (p *Pool) IsLeader() bool { return p.leadership.IsLeader() }

// ReplicaCount returns the number of live locks this node currently knows
// about, whether or not it is the leader. Diagnostic.
func (p *Pool) ReplicaCount() int { return p.tbl.count() }

// WriteReplicas returns the configured W for this pool or, when that was left at
// zero, how many nodes make a majority at the moment.
func (p *Pool) WriteReplicas() int {
	if w := p.config.WriteReplicas; w > 0 {
		return w
	}
	return p.majority(len(p.replicationTargets()))
}

// onGossipEvent runs on the cluster's gossip event: reap inline (a short
// map scan, safe for the synchronous event) and run the paced anti-entropy
// sweep. The work is dispatched rather than done inline: gossip handlers run
// synchronously on the cluster's gossip goroutine and their duration feeds the
// cluster's interval adjustment, so network waits must not block the event.
// Single-flighted — a slow sweep skips events instead of piling up.
func (p *Pool) onGossipEvent() {
	p.tbl.reap()
	p.noteFigures()
	p.maybeSweep()
}

// maybeSweep runs the anti-entropy pass single-flighted on its own goroutine:
// it re-gossips a batch of entries, healing lost fire-and-forget gossip.
func (p *Pool) maybeSweep() {
	p.sweep(false)
}

// maybeSweepAll is the event-triggered variant: it sends what it can to every
// peer, because a membership event (a peer returning from a partition, a late
// joiner) is rare and is best healed at once rather than across successive paced
// rounds.
func (p *Pool) maybeSweepAll() {
	p.sweep(true)
}

func (p *Pool) sweep(all bool) {
	if !p.sweeping.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer p.sweeping.Store(false)

		if all {
			p.regossipAll()
			return
		}
		p.regossip()
	}()
}

// --- leadership transitions ---

// syncLeadership reacts to becoming or ceasing to be the leader. Safe to call
// from any goroutine — watcher callbacks and the constructor — as callers are
// serialised here.
func (p *Pool) syncLeadership() {
	p.syncMu.Lock()
	defer p.syncMu.Unlock()

	term, isLeader := p.leading()

	p.stateMu.Lock()
	was := p.wasLeader
	prevTerm := p.lastTerm

	switch {
	case isLeader && (!was || term != prevTerm):
		// Taking office, either freshly or in a new term. Entries from a
		// previous tenure are kept (they are this node's replica view) but
		// service stays closed until recovery has merged the view of a
		// majority: between terms another leader may have granted.
		p.wasLeader = true
		p.lastTerm = term
		p.stateMu.Unlock()

		p.tbl.assumeLeadership(term)

		p.spawn(func() { p.recoverState(term) })

	case !isLeader && was:
		// Standing down. Stop serving; keep the entries as the replica view.
		p.wasLeader = false
		p.lastTerm = term
		p.stateMu.Unlock()

		p.tbl.relinquishLeadership()

	default:
		p.lastTerm = term
		p.stateMu.Unlock()
	}
}

// handleNodeStateChange has the locks freed of a node that has died.
func (p *Pool) handleNodeStateChange(node *gossip.Node, prevState gossip.NodeState) {
	// Membership moved — including a peer returning from suspect or dead,
	// whose replica state we may have missed.
	p.noteFigures()
	p.maybeSweepAll()

	if node.GetObservedState() != gossip.NodeDead {
		return
	}
	term, leading := p.leading()
	if !leading || !p.tbl.servingTerm(term) {
		return
	}
	p.releaseDead(term, node.ID)
}

// deadHolder is a node taken for dead in the term that this one leads from.
type deadHolder struct {
	term uint64
	id   gossip.NodeID
}

// releaseDead has the locks of a node freed that is taken for dead, unless it turns out
// to be alive. That takes asking it, so it is not done here: this runs on the goroutine
// that watches over the health of the cluster.
func (p *Pool) releaseDead(term uint64, id gossip.NodeID) {
	if len(p.tbl.heldBy(id)) == 0 {
		return
	}
	d := deadHolder{term, id}
	p.deadMu.Lock()
	defer p.deadMu.Unlock()
	if _, asking := p.dead[d]; asking {
		p.dead[d] = true // look again: it may have died after it answered
		return
	}
	if p.spawn(func() { p.askDead(d) }) {
		p.dead[d] = false
	}
}

func (p *Pool) askDead(d deadHolder) {
	for {
		p.settleDead(d)
		p.deadMu.Lock()
		if !p.dead[d] {
			delete(p.dead, d)
			p.deadMu.Unlock()
			return
		}
		p.dead[d] = false
		p.deadMu.Unlock()
	}
}

// settleDead asks a node that is taken for dead whether it is, and frees its locks if
// there is no answer. The death may be news from nodes that cannot reach it, while this
// one can: then it still has its locks. If another process answers under its ID, the
// locks of the one before are freed. It returns once the node is alive or has no locks.
func (p *Pool) settleDead(d deadHolder) {
	for {
		held := p.tbl.heldBy(d.id)
		if len(held) == 0 {
			return
		}
		incarnation, alive := p.ask(d.id)
		if !p.stillLeading(d.term) || !p.tbl.servingTerm(d.term) {
			return // whoever leads next finds it dead, see releaseAlreadyDead
		}
		node := p.cluster.GetNode(d.id)
		up := node != nil && node.Routable()

		var tombs []replicaEntry
		switch {
		case alive && incarnation != 0:
			tombs = p.tbl.releaseHeldBy(d.id, held, incarnation)
		case !alive && !up:
			// What it has asked for or extended meanwhile stays: it was alive then, and
			// is asked again.
			tombs = p.tbl.releaseHeldBy(d.id, held, 0)
		}
		if len(tombs) > 0 {
			p.cluster.Logger().Info("lock: freed the locks of a node that is gone",
				"pool", p.config.Name, "node_id", d.id.String(), "locks", len(tombs), "restarted", alive)
			if err := p.replicateBatch(d.term, tombs); err != nil {
				// The locks stay released locally and on any replica that did
				// apply the tombstones; TTL expiry cleans up the rest.
				p.cluster.Logger().WithError(err).Warn("lock: replicating holder-death releases fell short",
					"node_id", d.id.String())
			}
		}
		if alive && up {
			return // its death would be an event again
		}
		select {
		case <-time.After(p.config.RetryInterval):
		case <-p.stopCh:
			return
		}
	}
}

// ask asks a node whether it is alive, a second time if there is no answer within
// ReplicationTimeout, as for a round of acks.
func (p *Pool) ask(id gossip.NodeID) (incarnation uint64, alive bool) {
	for range 2 {
		ctx, cancel := context.WithTimeout(gossip.WithDedicatedConnection(p.ctx), p.config.ReplicationTimeout)
		incarnation, alive = p.cluster.AskNode(ctx, id)
		cancel()
		if alive {
			break
		}
	}
	return incarnation, alive
}

// releaseAlreadyDead frees the locks of nodes that died while no leader was
// serving to notice. It runs once the table is open: a death after that is seen
// by handleNodeStateChange. A node that is merely unknown is not taken for dead,
// since a leader that has just started may not have heard of it yet.
func (p *Pool) releaseAlreadyDead(term uint64) {
	for id := range p.tbl.owners() {
		if n := p.cluster.GetNode(id); n != nil && n.GetObservedState() == gossip.NodeDead {
			p.releaseDead(term, id)
		}
	}
}

// --- serving as leader ---

// The pool works at the term that its node was elected at, for as long as that leads
// without a break, whatever term the election has moved to since. Nobody else can have
// granted anything in between, so there is nothing to recover: what is under way goes
// on, the counter runs on, and the tokens of whoever leads next are higher than either
// term. Only pushes name the term of the moment, see pushTerm.

// leading reports whether this node leads right now, and from which term on.
func (p *Pool) leading() (term uint64, ok bool) {
	term, _, ok = p.tenure()
	return term, ok
}

// stillLeading reports whether this node has led without a break since term, which
// the caller got from leading.
func (p *Pool) stillLeading(term uint64) bool {
	since, _, ok := p.tenure()
	return ok && since == term
}

func (p *Pool) tenure() (since, term uint64, leading bool) {
	if t, ok := p.leadership.(Tenured); ok {
		return t.Tenure()
	}
	term = p.leadership.Term()
	// Terms only rise, so finding the same one after the node was seen to lead means
	// that it led at that term.
	return term, term, p.leadership.IsLeader() && p.leadership.Term() == term
}

// pushTerm is the term to push at what was written under since: the one that replicas
// know this leader by. Once it has been replaced that is not the successor's.
func (p *Pool) pushTerm(since uint64) uint64 {
	if now, term, ok := p.tenure(); ok && now == since {
		return term
	}
	return since
}

// commit makes entries durable and then makes sure that this node still leads
// at the term they were written under. The order matters: a successor is elected
// only after this node's leadership has ended, and reads the replicas after
// that, so what the replicas had acknowledged while it still led is known to
// every successor. Returns the reason for failing, empty on success.
func (p *Pool) commit(term uint64, entries ...replicaEntry) string {
	if reason := p.makeDurable(term, entries); reason != "" {
		return reason
	}
	if !p.stillLeading(term) {
		return reasonNotLeader
	}
	return ""
}

// makeDurable is the first half of commit.
func (p *Pool) makeDurable(term uint64, entries []replicaEntry) string {
	p.noteFigures()
	if err := p.replicateBatch(term, entries); err != nil {
		p.cluster.Logger().WithError(err).Debug("lock: mutation not durable")
		if p.stillLeading(term) {
			return reasonWriteQuorum
		}
		return reasonNotLeader
	}
	return ""
}

// leadAcquire, leadRelease, leadExtend and leadCancel serve a request on the
// leader, whichever node it came from. They return the reason for refusing, empty
// on success.

// leadAcquire says in unsure whether it granted the lock and then could not
// confirm it. The grant is left in place for the requester to ask for again or
// cancel: only it knows whether an answer to some other attempt has reached it.
func (p *Pool) leadAcquire(key string, c claim, ttl time.Duration) (token Token, unsure bool, reason string) {
	term, ok := p.leading()
	if !ok {
		return Token{}, false, reasonNotLeader
	}
	token, changed, reason := p.tbl.acquire(term, key, c, ttl)
	if reason != "" {
		if len(changed) > 0 { // locks of the requester's earlier life
			p.spawn(func() { p.commit(term, changed...) })
		}
		return Token{}, false, reason
	}
	if reason := p.makeDurable(term, changed); reason != "" {
		return Token{}, true, reason
	}
	// Confirmed before the check on leadership: this node may be one of those that
	// a successor counts on, and must not keep the grant from it once the caller
	// is told.
	confirmed := p.tbl.confirm(key, token)
	switch {
	case !p.stillLeading(term):
		return Token{}, true, reasonNotLeader
	case !confirmed:
		return Token{}, false, reasonCancelled // released meanwhile, its owner taken for dead
	}
	return token, false, ""
}

func (p *Pool) leadCancel(items []cancelItem) string {
	term, ok := p.leading()
	if !ok {
		return reasonNotLeader
	}
	if !p.tbl.servingTerm(term) {
		return reasonRecovering // the grant may turn up yet
	}
	var tombs []replicaEntry
	for _, it := range items {
		if tomb, ok := p.tbl.cancel(it.Key, it.AcquireID); ok {
			tombs = append(tombs, tomb)
		}
	}
	return p.commit(term, tombs...)
}

// merge takes over entries from another node. Grants among them that had been
// cancelled are released everywhere.
func (p *Pool) merge(entries []replicaEntry) {
	p.tbl.applyAll(entries)
	tombs := p.tbl.takeRevoked()
	if len(tombs) == 0 {
		return
	}
	if term, ok := p.leading(); ok && p.tbl.servingTerm(term) {
		p.spawn(func() {
			if p.commit(term, tombs...) != "" {
				p.spread(tombs)
			}
		})
		return
	}
	p.spread(tombs)
}

func (p *Pool) leadRelease(key string, token Token) string {
	term, ok := p.leading()
	if !ok {
		return reasonNotLeader
	}
	if !p.tbl.servingTerm(term) {
		return reasonRecovering
	}
	tomb, released, reason := p.tbl.release(key, token)
	if !released {
		return reason
	}
	if tomb.Token.IsZero() { // absent or already expired: nothing to replicate
		if !p.stillLeading(term) {
			return reasonNotLeader
		}
		return ""
	}
	// If this fails the tombstone exists here and wherever it did land. The
	// caller is told, so that it can try again; TTL expiry covers the rest.
	return p.commit(term, tomb)
}

func (p *Pool) leadExtend(key string, token Token, ttl time.Duration) string {
	term, ok := p.leading()
	if !ok {
		return reasonNotLeader
	}
	if !p.tbl.servingTerm(term) {
		return reasonRecovering
	}
	ent, extended, reason := p.tbl.extend(key, token, ttl)
	if !extended {
		return reason
	}
	return p.commit(term, ent)
}

// --- public API ---

// TryAcquire makes one attempt to take the lock.
//
// ttl is required and must fall within [MinTTL, MaxTTL]. Returns
// ErrLockNotAcquired when the key is held, by whichever node (this one included),
// ErrNoLeader when no leader is currently available, ErrWarmingUp while a new
// leader is recovering state, or an error wrapping ErrWriteQuorum when the grant
// could not be made durable on W nodes. After an error the caller does not have
// the lock; should it have been granted all the same, that is undone in the
// background.
func (p *Pool) TryAcquire(key string, ttl time.Duration) (*Lock, error) {
	if err := p.checkClosed(); err != nil {
		return nil, err
	}
	if err := p.validateTTL(ttl); err != nil {
		return nil, err
	}
	a := p.newAcquisition(key, ttl)
	lk, err := a.attempt(context.Background())
	if err != nil {
		a.giveUp()
	}
	return lk, err
}

// Acquire blocks until the lock is taken or ctx is done.
//
// Transient conditions — the key being held, no leader yet, recovery in
// progress, or replication falling short — are retried until ctx expires. Only
// genuinely fatal errors return early. ttl counts from the attempt that
// succeeded, see Lock.ValidUntil.
func (p *Pool) Acquire(ctx context.Context, key string, ttl time.Duration) (*Lock, error) {
	if err := p.checkClosed(); err != nil {
		return nil, err
	}
	if err := p.validateTTL(ttl); err != nil {
		return nil, err
	}

	a := p.newAcquisition(key, ttl)
	for {
		lk, err := a.attempt(ctx)
		if err == nil {
			return lk, nil
		}
		if !isRetryable(err) {
			a.giveUp()
			return nil, err
		}

		select {
		case <-ctx.Done():
			a.giveUp()
			return nil, ctx.Err()
		case <-p.stopCh:
			return nil, ErrPoolClosed
		case <-time.After(p.config.RetryInterval):
		}
	}
}

// Query reports whether a key is held, by whom, under which token, and for how
// much longer.
//
// The answer comes from the leader's table, which is only authoritative once it
// has completed recovery. Before that the truth is unknown — locks recovered
// from replicas may still be arriving — so Query returns ErrWarmingUp or
// ErrNoLeader rather than a "not held" that callers could act on. Both are
// transient; retry.
func (p *Pool) Query(key string) (held bool, owner gossip.NodeID, token Token, remaining time.Duration, err error) {
	if err = p.checkClosed(); err != nil {
		return
	}

	if term, ok := p.leading(); ok {
		h, o, t, ms, ready := p.tbl.query(key)
		if !p.stillLeading(term) {
			return false, gossip.EmptyNodeID, Token{}, 0, ErrNoLeader // the answer may be out of date
		}
		if !ready {
			// Leadership observed but recovery has not completed; the truth
			// about held locks is not yet known.
			return false, gossip.EmptyNodeID, Token{}, 0,
				fmt.Errorf("%w (leader recovering state)", ErrWarmingUp)
		}
		return h, o, t, time.Duration(ms) * time.Millisecond, nil
	}

	leaderNode, err := p.leaderNode()
	if err != nil {
		return
	}

	req := &queryRequest{PoolName: p.config.Name, Key: key}
	var resp queryResponse
	if err = p.cluster.SendToWithResponse(leaderNode, lockQueryMsg, req, &resp); err != nil {
		err = fmt.Errorf("lock: query failed: %w", err)
		return
	}
	if resp.Reason == reasonNotLeader {
		err = ErrNoLeader
		return
	}
	if resp.Reason == reasonRecovering {
		err = fmt.Errorf("%w (leader recovering state)", ErrWarmingUp)
		return
	}

	return resp.Held, resp.Owner, resp.Token, time.Duration(resp.TTLMs) * time.Millisecond, nil
}

// --- internals ---

// acquisition is one call to acquire a lock, with all its attempts. They carry
// the same ID, so that the leader does not take a repeat, after an answer that
// was lost, for a rival.
type acquisition struct {
	pool   *Pool
	key    string
	ttl    time.Duration
	id     uint64
	unsure time.Time // when what an attempt may have been granted expires; zero if none has
}

func (p *Pool) newAcquisition(key string, ttl time.Duration) *acquisition {
	return &acquisition{pool: p, key: key, ttl: ttl, id: rand.Uint64()}
}

// giveUp sees to it that an attempt whose outcome is not known does not leave
// the key taken.
func (a *acquisition) giveUp() {
	if !a.unsure.IsZero() {
		a.pool.abandon(a.key, a.id, a.unsure)
	}
}

func (a *acquisition) attempt(ctx context.Context) (*Lock, error) {
	p := a.pool
	// Read before asking: the leader counts from later, so the lock lasts at
	// least this long.
	until := time.Now().Add(a.ttl)
	token, unsure, err := p.acquireOnce(ctx, a)
	if unsure {
		// The leader may get to it as late as the longest it is waited for.
		a.unsure = time.Now().Add(a.ttl)
	}
	if err != nil {
		return nil, err
	}
	return &Lock{pool: p, key: a.key, token: token, acquireID: a.id, until: until, margin: a.ttl / clockMargin}, nil
}

func (p *Pool) acquireOnce(ctx context.Context, a *acquisition) (token Token, unsure bool, err error) {
	local := p.cluster.LocalNode().ID
	var resp acquireResponse
	if p.leadership.IsLeader() {
		c := claim{owner: local, incarnation: p.cluster.Incarnation(), id: a.id}
		resp.Token, resp.Unsure, resp.Reason = p.leadAcquire(a.key, c, a.ttl)
		resp.Granted = resp.Reason == ""
	} else {
		leaderNode, err := p.leaderNode()
		if err != nil {
			return Token{}, false, err
		}
		req := &acquireRequest{
			PoolName:    p.config.Name,
			Key:         a.key,
			TTL:         a.ttl,
			RequesterID: local,
			Incarnation: p.cluster.Incarnation(),
			AcquireID:   a.id,
		}
		if err := p.cluster.SendToWithResponseContext(ctx, leaderNode, lockAcquireMsg, req, &resp); err != nil {
			// The leader may have just changed; treat as retryable.
			return Token{}, true, fmt.Errorf("%w: %w", ErrNoLeader, err)
		}
	}
	if resp.Granted {
		return resp.Token, false, nil
	}
	if resp.Reason == reasonCancelled {
		// Granted before and released since, because this node was taken for
		// dead. The next attempt is a new acquisition.
		a.id, a.unsure = rand.Uint64(), time.Time{}
	}
	return Token{}, resp.Unsure, classifyDenial(resp.Reason)
}

// abandon has the leader release whatever the acquisition id was or may yet be
// granted, trying until it confirms that or until the grant would have expired.
func (p *Pool) abandon(key string, id uint64, until time.Time) {
	p.cancelsMu.Lock()
	defer p.cancelsMu.Unlock()
	p.cancels = append(p.cancels, abandoned{cancelItem{Key: key, AcquireID: id}, until})
	if !p.cancelling {
		p.cancelling = p.spawn(p.sendCancels)
	}
}

func (p *Pool) sendCancels() {
	const most = 500 // in one message
	retry := p.config.RetryInterval
	for {
		p.cancelsMu.Lock()
		now := time.Now()
		p.cancels = slices.DeleteFunc(p.cancels, func(a abandoned) bool { return now.After(a.until) })
		if len(p.cancels) == 0 {
			p.cancels, p.cancelling = nil, false
			p.cancelsMu.Unlock()
			return
		}
		batch := make([]cancelItem, 0, most)
		for _, a := range p.cancels[:min(len(p.cancels), most)] {
			batch = append(batch, a.cancelItem)
		}
		p.cancelsMu.Unlock()

		if err := p.cancelBatch(batch); err == nil {
			// New ones are only ever added behind these.
			p.cancelsMu.Lock()
			p.cancels = slices.Delete(p.cancels, 0, len(batch))
			p.cancelsMu.Unlock()
			retry = p.config.RetryInterval
			continue
		}
		select {
		case <-time.After(retry):
			retry = min(2*retry, time.Second)
		case <-p.stopCh:
			return
		}
	}
}

func (p *Pool) cancelBatch(items []cancelItem) error {
	if p.leadership.IsLeader() {
		return opError("cancel", p.leadCancel(items))
	}
	leaderNode, err := p.leaderNode()
	if err != nil {
		return err
	}
	req := &cancelRequest{PoolName: p.config.Name, Items: items}
	var resp cancelResponse
	if err := p.cluster.SendToWithResponseContext(p.ctx, leaderNode, lockCancelMsg, req, &resp); err != nil {
		return err
	}
	return opError("cancel", resp.Reason)
}

func (p *Pool) release(key string, token Token) error {
	if err := p.checkClosed(); err != nil {
		return err
	}

	if p.leadership.IsLeader() {
		return opError("release", p.leadRelease(key, token))
	}

	leaderNode, err := p.leaderNode()
	if err != nil {
		return err
	}

	req := &releaseRequest{PoolName: p.config.Name, Key: key, Token: token}
	var resp releaseResponse
	if err := p.cluster.SendToWithResponse(leaderNode, lockReleaseMsg, req, &resp); err != nil {
		// The leader may have just changed; treat as retryable.
		return fmt.Errorf("%w: release failed: %w", ErrNoLeader, err)
	}
	if !resp.Released {
		return opError("release", resp.Reason)
	}
	return nil
}

func (p *Pool) extend(key string, token Token, ttl time.Duration) error {
	if err := p.checkClosed(); err != nil {
		return err
	}
	if err := p.validateTTL(ttl); err != nil {
		return err
	}

	if p.leadership.IsLeader() {
		return opError("extend", p.leadExtend(key, token, ttl))
	}

	leaderNode, err := p.leaderNode()
	if err != nil {
		return err
	}

	req := &extendRequest{PoolName: p.config.Name, Key: key, Token: token, TTL: ttl}
	var resp extendResponse
	if err := p.cluster.SendToWithResponse(leaderNode, lockExtendMsg, req, &resp); err != nil {
		return fmt.Errorf("%w: extend failed: %w", ErrNoLeader, err)
	}
	if !resp.Extended {
		return opError("extend", resp.Reason)
	}
	return nil
}

// leaderNode resolves the current leader, when it is another node, to one we can
// send to.
func (p *Pool) leaderNode() (*gossip.Node, error) {
	if !p.leadership.HasLeader() {
		return nil, ErrNoLeader
	}
	id := p.leadership.GetLeaderID()
	if id == gossip.EmptyNodeID || id == p.cluster.LocalNode().ID {
		return nil, ErrNoLeader // this node was elected a moment ago; the next attempt finds it leading
	}
	node := p.cluster.GetNode(id)
	if node == nil {
		return nil, ErrNoLeader
	}
	return node, nil
}

func (p *Pool) validateTTL(ttl time.Duration) error {
	if ttl < p.config.MinTTL || ttl > p.config.MaxTTL {
		return fmt.Errorf("%w: must be between %v and %v, got %v",
			ErrTTLOutOfRange, p.config.MinTTL, p.config.MaxTTL, ttl)
	}
	return nil
}

func (p *Pool) checkClosed() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrPoolClosed
	}
	return nil
}

// classifyDenial maps a leader's refusal reason onto a typed error.
func classifyDenial(reason string) error {
	switch {
	case reason == reasonNotLeader:
		return ErrNoLeader
	case reason == reasonRecovering:
		return fmt.Errorf("%w (leader recovering state)", ErrWarmingUp)
	case reason == reasonWriteQuorum:
		return ErrWriteQuorum
	default:
		return ErrLockNotAcquired
	}
}

// opError turns the reason for not releasing or extending a lock into an error,
// nil for no reason.
func opError(op, reason string) error {
	switch reason {
	case "":
		return nil
	case reasonNotLeader, reasonRecovering, reasonWriteQuorum:
		return classifyDenial(reason)
	default:
		return fmt.Errorf("lock: %s rejected: %s", op, reason)
	}
}

// isRetryable reports whether a blocking Acquire should keep waiting.
func isRetryable(err error) bool {
	return errors.Is(err, ErrLockNotAcquired) ||
		errors.Is(err, ErrNoLeader) ||
		errors.Is(err, ErrWarmingUp) ||
		errors.Is(err, ErrWriteQuorum)
}
