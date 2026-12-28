package lock

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/stretchr/testify/require"
)

// A leader frees the locks of a node that has died. Before it does it asks that node, since
// the news may come from others that cannot reach it.

// deadHolderNodes are a leader, a node that holds the lock "k", and one that cannot reach
// the holder and tells the leader that it is dead, again and again.
func deadHolderNodes(t *testing.T) (nodes []*fakeNode, deaths *atomic.Int64, lk *Lock) {
	t.Helper()
	nodes = fakeNodes(t, 4, Config{ReplicationTimeout: 300 * time.Millisecond}, clustertest.WithConfig(func(c *gossip.Config) {
		c.StateGossipInterval = 200 * time.Millisecond
		c.DeadNodeTimeout = time.Second
	}))
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	lk, err := nodes[1].pool.TryAcquire("k", time.Minute)
	require.NoError(t, err)
	deaths = &atomic.Int64{}
	holder := nodes[1].ID()
	nodes[0].Cluster.HandleNodeStateChangeFunc(func(n *gossip.Node, _ gossip.NodeState) {
		if n.ID == holder && n.GetObservedState() == gossip.NodeDead {
			deaths.Add(1)
		}
	})
	return nodes, deaths, lk
}

func TestHolderThatOnlyOthersCannotReach(t *testing.T) {
	nodes, deaths, lk := deadHolderNodes(t)
	ldr, holder, other := nodes[0], nodes[1], nodes[2]
	cut(holder.Node, other.Node)

	waitFor(t, 30*time.Second, func() bool {
		require.True(t, ldr.holds("k"), "freed while the leader reaches the holder")
		return deaths.Load() >= 3
	})
	waitFor(t, 5*time.Second, func() bool { return ldr.Cluster.GetNode(holder.ID()).Alive() })
	require.NoError(t, lk.Extend(time.Minute))

	// When it does die that is noticed as ever, though it answered just before.
	seen := deaths.Load()
	waitFor(t, 30*time.Second, func() bool { return deaths.Load() > seen })
	holder.Net.Cut()
	time.Sleep(100 * time.Millisecond) // or it could still answer the leader that it is leaving
	holder.Crash()
	waitFor(t, 10*time.Second, func() bool { return !ldr.holds("k") })
	waitFor(t, 5*time.Second, func() bool { return !other.holds("k") })
}

// The one that answers is another process of the same node: the locks of the one before
// are freed, though the new one has not asked for any, and its own are not.
func TestHolderThatRestartedWhileTakenForDead(t *testing.T) {
	nodes, deaths, _ := deadHolderNodes(t)
	ldr, holder, other := nodes[0], nodes[1], nodes[2]
	cut(holder.Node, other.Node)
	waitFor(t, 30*time.Second, func() bool { return deaths.Load() > 0 })
	waitFor(t, 5*time.Second, func() bool { return ldr.Cluster.GetNode(holder.ID()).Alive() })
	require.True(t, ldr.holds("k"))

	id := holder.ID().String()
	holder.Crash()
	back := clustertest.NewNode(t, "back", clustertest.WithAddr(holder.Addr), clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id }))
	cut(back, other.Node)
	_, reason := ldr.pool.tbl.acquireAt(5, "new", claim{owner: back.ID(), incarnation: back.Cluster.Incarnation(), id: 7}, time.Minute)
	require.Empty(t, reason)
	// Put back as it was before that request, which frees it too.
	ldr.pool.tbl.applyEntry(replicaEntry{Key: "old", Owner: back.ID(), Incarnation: back.Cluster.Incarnation() - 1,
		Token: Token{Term: 5, Counter: 1000}, Held: true, RemainingMs: 60_000})
	require.True(t, ldr.holds("old"))
	waitFor(t, 30*time.Second, func() bool { return !ldr.holds("old") })
	require.True(t, ldr.holds("new"))
	waitFor(t, 5*time.Second, func() bool { return ldr.Cluster.GetNode(back.ID()).Alive() })
}

// A holder that is there and does not answer, like one that is stopped, is dead after
// two rounds. Nothing else waits for that, nor for the many others that are asked.
func TestFrozenHolderDelaysNobody(t *testing.T) {
	nodes, deaths, _ := deadHolderNodes(t)
	ldr, holder := nodes[0], nodes[1]
	for range 200 { // of nodes gone for good
		tbl := ldr.pool.tbl
		_, reason := tbl.acquireAt(5, uuid.NewString(), claim{owner: gossip.NodeID(uuid.New()), id: uint64(uuid.New().ID())}, time.Minute)
		require.Empty(t, reason)
	}
	holder.Net.Cut() // it takes connections and requests, and never says anything
	for id := range ldr.pool.tbl.owners() {
		if id != holder.ID() {
			ldr.pool.releaseDead(5, id)
		}
	}

	var slowest time.Duration
	waitFor(t, 30*time.Second, func() bool {
		start := time.Now()
		lk, err := nodes[3].pool.TryAcquire("other", time.Second)
		require.NoError(t, err)
		require.NoError(t, lk.Release())
		slowest = max(slowest, time.Since(start))
		return deaths.Load() > 0
	})
	waitFor(t, 5*time.Second, func() bool { return !ldr.holds("k") })
	require.Less(t, slowest, 300*time.Millisecond)
	waitFor(t, 5*time.Second, func() bool { return len(ldr.pool.tbl.owners()) == 0 })
	waitFor(t, 5*time.Second, func() bool {
		ldr.pool.deadMu.Lock()
		defer ldr.pool.deadMu.Unlock()
		return len(ldr.pool.dead) == 0
	})
}

// While the leader waits for an answer it is replaced. It frees nothing any more: the next
// one asks for itself, and may reach the holder.
func TestLeadLostWhileAskingAHolder(t *testing.T) {
	nodes, deaths, _ := deadHolderNodes(t)
	ldr, holder, next := nodes[0], nodes[1], nodes[3]
	ldr.pool.config.ReplicationTimeout = 3 * time.Second // nothing reads it at this moment
	holder.Net.Cut()                                     // it takes connections and requests, and never says anything
	waitFor(t, 30*time.Second, func() bool { return deaths.Load() > 0 })
	require.True(t, ldr.holds("k"))
	holder.Net.BlockFrom(ldr.ID())
	holder.Net.Uncut()
	elect(nodes, next, 6)
	waitFor(t, 5*time.Second, next.pool.tbl.servingNow)
	require.Never(t, func() bool { return !next.holds("k") || !ldr.holds("k") }, 8*time.Second, 10*time.Millisecond)
}

// What the holder has extended while it was asked is not freed, whoever did not answer.
func TestReleaseOfWhatADeadNodeHeld(t *testing.T) {
	tbl := newTable(time.Minute)
	defer tbl.close()
	serve(tbl, 1)
	a, b := gossip.NodeID(uuid.New()), gossip.NodeID(uuid.New())
	take := func(key string, owner gossip.NodeID, incarnation uint64) Token {
		tok, reason := tbl.acquireAt(1, key, claim{owner: owner, incarnation: incarnation, id: uint64(uuid.New().ID())}, 30*time.Second)
		require.Empty(t, reason)
		return tok
	}
	take("same", a, 2)
	extended := take("extended", a, 2)
	released := take("released", a, 2)
	take("other", b, 2)
	held := tbl.heldBy(a)
	require.Len(t, held, 3)
	_, ok, _ := tbl.extend("extended", extended, 40*time.Second)
	require.True(t, ok)
	_, ok, _ = tbl.release("released", released)
	require.True(t, ok)
	take("released", a, 2)
	take("late", a, 2)

	require.Empty(t, tbl.releaseHeldBy(a, held, 2), "the process that has them is alive")
	tombs := tbl.releaseHeldBy(a, held, 0)
	require.Len(t, tombs, 1)
	require.Equal(t, "same", tombs[0].Key)
	require.Len(t, tbl.heldBy(a), 3)
	require.Len(t, tbl.releaseHeldBy(a, tbl.heldBy(a), 3), 3, "another process answers")
	require.Len(t, tbl.heldBy(b), 1)
}
