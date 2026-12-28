package lock

import (
	"testing"
	"time"

	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/stretchr/testify/require"
)

// Tests of durability and recovery with real networking between pools whose
// leadership the test controls.

type fakeNode struct {
	*clustertest.Node
	f    *fakeLeadership
	pool *Pool
}

func fakeNodes(t *testing.T, count int, cfg Config, opts ...clustertest.Option) []*fakeNode {
	t.Helper()
	cfg.Name, cfg.MinTTL = "p", time.Second
	if cfg.MaxTTL == 0 {
		cfg.MaxTTL = time.Minute
	}
	var out []*fakeNode
	for _, n := range clustertest.Build(t, count, opts...) {
		fn := &fakeNode{Node: n, f: &fakeLeadership{size: count}}
		fn.f.candidates = n.Cluster.AliveNodes()
		fn.pool = NewPool(n.Cluster, fn.f, &cfg)
		n.OnStop(fn.pool.Close)
		out = append(out, fn)
	}
	return out
}

// elect makes one node the leader in the eyes of all.
func elect(nodes []*fakeNode, ldr *fakeNode, term uint64) {
	for _, n := range nodes {
		if n != ldr {
			n.f.followTo(ldr.ID(), term)
		}
	}
	ldr.f.become(ldr.ID(), term)
}

func waitServing(t *testing.T, nodes []*fakeNode, ldr *fakeNode) {
	t.Helper()
	waitFor(t, 5*time.Second, ldr.pool.tbl.servingNow)
	for _, n := range nodes {
		waitFor(t, 5*time.Second, n.pool.synced.Load)
	}
}

func TestRecoveryComplete(t *testing.T) {
	for _, tc := range []struct {
		name string
		r    recovery
		want bool
	}{
		{"alone in a group of one", recovery{size: 1, majority: 1, answered: 1}, true},
		{"majority synced", recovery{size: 3, majority: 2, answered: 2, synced: 2, unanswered: 1}, true},
		{"majority answered, not all synced", recovery{size: 3, majority: 2, answered: 2, synced: 1, unanswered: 1}, false},
		{"the same, the third unreachable", recovery{size: 3, majority: 2, answered: 2, synced: 1}, false},
		{"the same after the timeout", recovery{size: 3, majority: 2, answered: 2, synced: 1, timedOut: true}, true},
		{"cold start, everybody there", recovery{size: 3, majority: 2, answered: 3}, true},
		{"part of a group, all restarted", recovery{size: 3, majority: 2, answered: 2, missing: 1}, true},
		{"everybody there, one is synced and sure of the group", recovery{size: 3, majority: 2, answered: 3, synced: 1, settled: true}, true},
		{"two of two, one restarted", recovery{size: 2, majority: 2, answered: 2, synced: 1, settled: true}, true},
		{"the same, but somebody knows of a third", recovery{size: 2, majority: 2, answered: 2, synced: 1, settled: true, missing: 1}, false},
		{"the same, but somebody has heard of one that may be a third", recovery{size: 2, majority: 2, answered: 2, synced: 1, settled: true, unknown: 1}, false},
		{"as many as members, but fewer than the group has", recovery{size: 3, majority: 2, answered: 2, synced: 1, settled: true}, false},
		{"everybody there, but one is synced and not sure", recovery{size: 3, majority: 2, answered: 3, synced: 1}, false},
		{"the same after the timeout", recovery{size: 3, majority: 2, answered: 3, synced: 1, timedOut: true}, true},
		{"the same in a group taken for smaller than it is", recovery{size: 1, majority: 2, answered: 2, synced: 1}, false},
		{"more alive than the group is known to have", recovery{size: 3, majority: 2, answered: 3, unanswered: 1}, false},
		{"no majority, however long it takes", recovery{size: 3, majority: 2, answered: 1, synced: 1, timedOut: true}, false},
		{"majority raised above the size", recovery{size: 2, majority: 3, answered: 2, timedOut: true}, false},
		{"another says the group is larger", recovery{size: 5, majority: 3, ownFigure: 2, answered: 2, synced: 2}, false},
		{"and may be wrong for ever", recovery{size: 9, majority: 5, ownFigure: 2, answered: 3, synced: 3, timedOut: true}, true},
		{"three of four needed, one restarted, one away", recovery{size: 4, majority: 3, answered: 3, synced: 2, missing: 1, largest: 4, floor: 3, fixed: 4}, true},
		{"the same with two restarted", recovery{size: 4, majority: 3, answered: 3, synced: 1, missing: 1, largest: 4, floor: 3, fixed: 4}, false},
		{"the same, but there were five not long ago", recovery{size: 4, majority: 3, answered: 3, synced: 2, missing: 1, largest: 5, floor: 3, fixed: 4}, false},
		{"the same, but fewer may have written", recovery{size: 4, majority: 3, answered: 3, synced: 2, missing: 1, largest: 4, floor: 2, fixed: 4}, false},
		{"the same, but nobody can tell", recovery{size: 4, majority: 3, answered: 3, synced: 2, missing: 1, largest: 4, fixed: 4}, false},
		{"too few heard from, however many are synced", recovery{size: 4, majority: 3, answered: 2, synced: 2, largest: 4, floor: 3, fixed: 4}, false},
		{"all restarted but not all there", recovery{size: 3, majority: 3, answered: 3, unanswered: 1, largest: 4, floor: 3, fixed: 4}, false},
		{"two needed, one restarted, the third known of", recovery{size: 2, majority: 2, answered: 2, synced: 1, settled: true, missing: 1, largest: 3, floor: 2, fixed: 3}, false},
		{"three of four needed, two synced, but nobody promised that there are four", recovery{size: 4, majority: 3, answered: 3, synced: 2, missing: 1, largest: 4, floor: 3}, false},
		{"a larger group promised than ever seen", recovery{size: 4, majority: 3, answered: 3, synced: 2, missing: 1, largest: 4, floor: 3, fixed: 5}, false},
		{"three of three needed, one synced", recovery{size: 3, majority: 3, answered: 3, synced: 1, largest: 3, floor: 3, fixed: 3}, true},
		{"one of two replaced", recovery{size: 2, majority: 2, answered: 2, synced: 1, missing: 1, largest: 3, floor: 2, fixed: 2, tracked: true, old: 2, oldSynced: 1}, true},
		{"the same, but the new one has restarted", recovery{size: 2, majority: 2, answered: 2, synced: 1, missing: 1, largest: 3, floor: 2, fixed: 2, tracked: true, old: 3, oldSynced: 1}, false},
		{"the same, but one alone may have written", recovery{size: 2, majority: 2, answered: 2, synced: 1, missing: 1, largest: 3, floor: 1, fixed: 2, tracked: true, old: 2, oldSynced: 1}, false},
		{"the same, but nobody promised that there are two", recovery{size: 2, majority: 2, answered: 2, synced: 1, missing: 1, largest: 3, floor: 2, tracked: true, old: 2, oldSynced: 1}, false},
		{"the same, but an older version has answered", recovery{size: 2, majority: 2, answered: 2, synced: 1, missing: 1, largest: 3, floor: 2, fixed: 2, old: 2, oldSynced: 1}, false},
		{"the same, but only the new one is synced", recovery{size: 2, majority: 2, answered: 2, synced: 1, missing: 1, largest: 3, floor: 2, fixed: 2, tracked: true, old: 2}, false},
		{"the same, but only one has answered", recovery{size: 2, majority: 2, answered: 1, synced: 1, missing: 1, largest: 3, floor: 2, fixed: 2, tracked: true, old: 2, oldSynced: 1}, false},
		{"the same, but all run for the first time", recovery{size: 2, majority: 2, answered: 2, synced: 1, missing: 1, largest: 3, floor: 2, fixed: 2, tracked: true, old: 1, firstSynced: 1}, true},
		{"four, one replaced and that one synced, which is one too many to count", recovery{size: 4, majority: 3, answered: 3, synced: 2, missing: 2, largest: 5, floor: 3, fixed: 4, tracked: true, old: 4, oldSynced: 1, firstSynced: 1}, false},
		{"one of four replaced", recovery{size: 4, majority: 3, answered: 3, synced: 2, missing: 2, largest: 5, floor: 3, fixed: 4, tracked: true, old: 4, oldSynced: 2}, true},
		{"the same, but another has restarted", recovery{size: 4, majority: 3, answered: 3, synced: 1, missing: 2, largest: 5, floor: 3, fixed: 4, tracked: true, old: 4, oldSynced: 1}, false},
	} {
		if tc.r.ownFigure == 0 {
			tc.r.ownFigure = tc.r.majority
		}
		if got := tc.r.complete(); got != tc.want {
			t.Errorf("%s: %v", tc.name, got)
		}
	}
}

func TestWriteQuorum(t *testing.T) {
	for _, tc := range []struct{ w, size, peers, want int }{
		{0, 1, 0, 1}, {0, 2, 1, 2}, {0, 3, 2, 2}, {0, 4, 3, 3}, {0, 5, 4, 3},
		{0, 3, 0, 2}, {0, 5, 1, 3}, // unreachable peers lower nothing
		{0, 3, 4, 3}, // more alive than the election has adopted yet
		{1, 3, 2, 1}, {2, 3, 0, 2}, {3, 3, 1, 3},
		{5, 3, 2, 3}, {5, 1, 0, 1}, // capped to the group
	} {
		p := &Pool{config: (&Config{WriteReplicas: tc.w}).validate(), leadership: &fakeLeadership{size: tc.size}}
		if got := p.writeQuorum(tc.peers); got != tc.want {
			t.Errorf("%+v: got %d", tc, got)
		}
	}
}

// Without the peers it needs a leader refuses, rather than taking their absence
// for a small group, and what it refused does not stay behind.
func TestTooFewPeersIsAWriteQuorumError(t *testing.T) {
	c := newTestCluster(t)
	c.Start()
	defer c.Stop()
	f := &fakeLeadership{}
	f.become(c.LocalNode().ID, 1)
	p := NewPool(c, f, &Config{Name: "p", MinTTL: time.Second, MaxTTL: time.Minute})
	defer p.Close()
	waitFor(t, 2*time.Second, p.tbl.servingNow)

	held, err := p.TryAcquire("before", 30*time.Second)
	require.NoError(t, err)
	f.mu.Lock()
	f.size = 3
	f.mu.Unlock()

	_, err = p.TryAcquire("k", 5*time.Second)
	require.ErrorIs(t, err, ErrWriteQuorum)
	waitFor(t, 5*time.Second, func() bool { return p.ReplicaCount() == 1 }) // the refused grant is not kept
	require.ErrorIs(t, held.Extend(5*time.Second), ErrWriteQuorum)
	// Trying for a lock that this node holds must not cost it the lock.
	_, err = p.TryAcquire("before", 30*time.Second)
	require.ErrorIs(t, err, ErrLockNotAcquired)
	require.Equal(t, 1, p.ReplicaCount())

	// A release that did not last can be tried again, and then does.
	require.ErrorIs(t, held.Release(), ErrWriteQuorum)
	require.ErrorIs(t, held.Release(), ErrWriteQuorum, "the retry claimed success")
	f.mu.Lock()
	f.size = 1
	f.mu.Unlock()
	require.NoError(t, held.Release())
}

// A leader replaced while it waits for its replicas does not report success,
// even with every ack in hand.
func TestLeaderReplacedDuringAnOperation(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{ReplicationTimeout: 3 * time.Second})
	ldr := nodes[0]
	elect(nodes, ldr, 5)
	waitServing(t, nodes, ldr)
	held, err := ldr.pool.TryAcquire("held", 30*time.Second)
	require.NoError(t, err)
	require.EqualValues(t, 5, held.Token().Term)

	for _, n := range nodes[1:] {
		ldr.Net.Delay(n.ID(), 300*time.Millisecond, 300*time.Millisecond)
	}
	during := func(op func() error, change func()) error {
		done := make(chan error, 1)
		go func() { done <- op() }()
		time.Sleep(100 * time.Millisecond)
		change()
		return <-done
	}
	acquire := func(key string) func() error {
		return func() error { _, err := ldr.pool.TryAcquire(key, 30*time.Second); return err }
	}

	// Re-elected at a later term: another may have led in between.
	err = during(acquire("a"), func() { ldr.f.become(ldr.ID(), 7) })
	require.ErrorIs(t, err, ErrNoLeader)
	waitFor(t, 5*time.Second, ldr.pool.tbl.servingNow)
	waitFor(t, 5*time.Second, func() bool { // the grant nobody was told of is withdrawn
		held, _, _, _, err := ldr.pool.Query("a")
		return err == nil && !held
	})

	// No longer the leader.
	require.ErrorIs(t, during(func() error { return held.Extend(40 * time.Second) }, ldr.f.lose), ErrNoLeader)
	ldr.f.become(ldr.ID(), 9)
	waitFor(t, 5*time.Second, ldr.pool.tbl.servingNow)
	require.ErrorIs(t, during(held.Release, ldr.f.lose), ErrNoLeader)
	ldr.f.become(ldr.ID(), 11)
	waitFor(t, 5*time.Second, ldr.pool.tbl.servingNow)
	require.NoError(t, held.Release(), "the release must be repeatable at the next leader")
}

// A replica that follows a later leader refuses the old one's writes.
func TestReplicaRefusesAnEarlierTerm(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	nodes[1].f.followTo(nodes[2].ID(), 6)
	nodes[2].f.followTo(nodes[2].ID(), 6)

	_, err := nodes[0].pool.TryAcquire("k", 5*time.Second)
	require.ErrorIs(t, err, ErrWriteQuorum)
	require.Zero(t, nodes[1].pool.ReplicaCount()+nodes[2].pool.ReplicaCount())
}

// A new leader keeps asking for as long as it has no majority, and does not
// open because time has passed.
func TestRecoveryWaitsForAMajority(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{RecoveryTimeout: 300 * time.Millisecond})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	lk, err := nodes[2].pool.TryAcquire("k", 30*time.Second)
	require.NoError(t, err)

	for _, n := range nodes[1:] {
		nodes[0].Net.Block(n.ID())
	}
	nodes[0].f.become(nodes[0].ID(), 6)
	require.Never(t, nodes[0].pool.tbl.servingNow, time.Second, 10*time.Millisecond, "opened without a majority")
	_, err = nodes[0].pool.TryAcquire("other", 5*time.Second)
	require.ErrorIs(t, err, ErrWarmingUp)

	nodes[0].Net.Unblock(nodes[1].ID())
	waitFor(t, 5*time.Second, nodes[0].pool.tbl.servingNow)
	held, _, tok, _, err := nodes[0].pool.Query("k")
	require.NoError(t, err)
	require.True(t, held && tok.Equal(lk.Token()))
}

// Nodes that restarted do not count towards the majority of a recovery until
// they have the leader's full state, which only a serving leader can give.
func TestRestartedReplicaIsNotSynced(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{RecoveryTimeout: 2 * time.Second})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	_, err := nodes[0].pool.TryAcquire("k", 30*time.Second)
	require.NoError(t, err)

	restart := func(n *fakeNode, cfg Config) {
		n.pool.Close()
		n.f = &fakeLeadership{size: 3, candidates: n.Cluster.AliveNodes()}
		n.pool = NewPool(n.Cluster, n.f, &cfg)
		n.OnStop(n.pool.Close)
	}
	cfg := *nodes[2].pool.config

	// Node 2 restarts while nobody leads, so it can take the state from nobody.
	for _, n := range nodes {
		n.f.lose()
	}
	restart(nodes[2], cfg)
	time.Sleep(300 * time.Millisecond)
	require.False(t, nodes[2].pool.synced.Load())

	// Node 1 takes over with node 0 gone: one synced node out of three.
	nodes[1].Net.Block(nodes[0].ID())
	start := time.Now()
	nodes[1].f.become(nodes[1].ID(), 6)
	waitFor(t, 5*time.Second, nodes[1].pool.tbl.servingNow)
	require.GreaterOrEqual(t, time.Since(start), 1900*time.Millisecond, "a node that forgot everything made up the majority")

	// Once node 2 follows a serving leader it is synced, and counts.
	nodes[2].f.followTo(nodes[1].ID(), 6)
	waitFor(t, 5*time.Second, nodes[2].pool.synced.Load)
	require.Equal(t, 1, nodes[2].pool.ReplicaCount())
	start = time.Now()
	nodes[1].f.become(nodes[1].ID(), 7)
	require.Eventually(t, nodes[1].pool.tbl.servingNow, time.Second, time.Millisecond)
	require.Less(t, time.Since(start), time.Second)
}
