package lock

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/codec/shamaton"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/leader"
	"github.com/stretchr/testify/require"
)

// Tests of ways in which locks were once granted twice, lost, or kept from
// everybody, on several nodes.

func heldAt(t *testing.T, p *Pool, key string) bool {
	t.Helper()
	held, _, _, _, err := p.Query(key)
	require.NoError(t, err)
	return held
}

// Release fails on write quorum and is tried again on the same leader: that must
// not succeed on the strength of the leader's own copy of the release.
func TestRetriedReleaseReachesTheReplicas(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{ReplicationTimeout: 300 * time.Millisecond})
	ldr, next := nodes[0], nodes[1]
	elect(nodes, ldr, 5)
	waitServing(t, nodes, ldr)
	lk, err := ldr.pool.TryAcquire("k", 30*time.Second)
	require.NoError(t, err)
	waitFor(t, 5*time.Second, func() bool { return nodes[1].pool.ReplicaCount()+nodes[2].pool.ReplicaCount() == 2 })

	for _, n := range nodes[1:] {
		ldr.Net.Block(n.ID())
	}
	require.ErrorIs(t, lk.Release(), ErrWriteQuorum)
	require.ErrorIs(t, lk.Release(), ErrWriteQuorum)
	require.Equal(t, 1, next.pool.ReplicaCount())
	for _, n := range nodes[1:] {
		ldr.Net.Unblock(n.ID())
	}
	require.NoError(t, lk.Release())

	// The next leader, which cannot ask this one, knows of it.
	next.Net.Block(ldr.ID())
	elect(nodes[1:], next, 6)
	waitFor(t, 5*time.Second, next.pool.tbl.servingNow)
	require.False(t, heldAt(t, next.pool, "k"))
}

// A leader that is still recovering must not take the absence of a lock from its
// table for a reason to confirm its release.
func TestReleaseWhileTheLeaderRecovers(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{RecoveryTimeout: 500 * time.Millisecond})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	lk, err := nodes[2].pool.TryAcquire("k", 30*time.Second)
	require.NoError(t, err)

	for _, n := range nodes[1:] {
		nodes[0].Net.Block(n.ID()) // so that it finds no majority
	}
	elect(nodes, nodes[0], 6)
	require.ErrorIs(t, lk.Release(), ErrWarmingUp)
	for _, n := range nodes[1:] {
		nodes[0].Net.Unblock(n.ID())
	}
	waitFor(t, 5*time.Second, nodes[0].pool.tbl.servingNow)
	require.NoError(t, lk.Release())
	require.False(t, heldAt(t, nodes[0].pool, "k"))

	for _, n := range nodes[1:] {
		waitFor(t, 5*time.Second, func() bool { return n.pool.ReplicaCount() == 0 })
	}
	elect(nodes, nodes[1], 7)
	waitFor(t, 5*time.Second, nodes[1].pool.tbl.servingNow)
	require.Never(t, func() bool { return heldAt(t, nodes[1].pool, "k") }, 500*time.Millisecond, 20*time.Millisecond, "the lock came back")
}

// The release fails for its caller and leaves its mark on one replica only. The
// same node then takes the key again, and the next leader puts together what the
// two replicas say.
func TestFailedReleaseDoesNotUndoTheNextAcquisition(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{ReplicationTimeout: 300 * time.Millisecond})
	a, b, c := nodes[0], nodes[1], nodes[2]
	elect(nodes, a, 5)
	waitServing(t, nodes, a)
	first, err := c.pool.TryAcquire("k", 30*time.Second)
	require.NoError(t, err)

	// b hears of the release and a's successor does not hear of it from a.
	tomb, released, _ := a.pool.tbl.release("k", first.Token())
	require.True(t, released)
	b.pool.tbl.applyEntry(tomb)
	second, err := c.pool.TryAcquire("k", 30*time.Second)
	require.NoError(t, err)
	require.True(t, second.Token().After(first.Token()))
	b.pool.tbl.applyEntry(tomb) // once more, late

	elect(nodes, b, 6)
	waitFor(t, 5*time.Second, b.pool.tbl.servingNow)
	_, err = a.pool.TryAcquire("k", 5*time.Second)
	require.ErrorIs(t, err, ErrLockNotAcquired, "granted to two nodes")
}

// The answer to an acquire is lost. Its caller is told that it failed, so the key
// must not stay taken.
func TestLostAnswerDoesNotKeepTheLock(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	nodes[1].Net.DropReplyRate(nodes[0].ID(), 1)
	_, err := nodes[1].pool.TryAcquire("k", 30*time.Second)
	require.ErrorIs(t, err, ErrNoLeader)
	nodes[1].Net.Heal()
	waitFor(t, 5*time.Second, func() bool { return !heldAt(t, nodes[0].pool, "k") })
	_, err = nodes[2].pool.TryAcquire("k", 30*time.Second)
	require.NoError(t, err)

	// A blocking acquire that loses some answers gets the lock all the same, at
	// the first try that is answered, instead of finding itself in the way.
	nodes[1].Net.DropReplyRate(nodes[0].ID(), 0.7)
	for i := range 10 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := nodes[1].pool.Acquire(ctx, fmt.Sprint(i), 30*time.Second)
		cancel()
		require.NoError(t, err)
	}
}

// Grants that cannot be confirmed fail for their callers and are withdrawn.
func TestFailedAcquiresAreNotKept(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{ReplicationTimeout: 200 * time.Millisecond})
	ldr := nodes[0]
	elect(nodes, ldr, 5)
	waitServing(t, nodes, ldr)
	for _, n := range nodes[1:] {
		ldr.Net.Delay(n.ID(), 400*time.Millisecond, 400*time.Millisecond)
	}
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(i) * 50 * time.Millisecond)
			_, err := ldr.pool.TryAcquire("k", 30*time.Second)
			require.Error(t, err)
		}()
	}
	wg.Wait()
	ldr.Net.Heal()
	waitFor(t, 5*time.Second, func() bool {
		_, err := nodes[1].pool.TryAcquire("k", time.Second)
		return err == nil
	})
}

// The wait ends with the caller's context, and what was asked for is given back.
func TestAcquireGivenUpWhileTheLeaderIsSlow(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{ReplicationTimeout: 5 * time.Second})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	for _, n := range nodes[1:] {
		nodes[0].Net.Delay(n.ID(), time.Second, time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := nodes[1].pool.Acquire(ctx, "k", 30*time.Second)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 900*time.Millisecond)
	nodes[0].Net.Heal()
	waitFor(t, 5*time.Second, func() bool { return !heldAt(t, nodes[0].pool, "k") })
}

// The clocks of the replicas are set differently, and the lock changes leader.
func TestLockOutlastsItsLeaderWhateverTheClocksSay(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{})
	for i, n := range nodes {
		off := time.Duration(i-1) * time.Hour
		setNow(n.pool.tbl, func() time.Time { return time.Now().Add(off) })
	}
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	_, err := nodes[0].pool.TryAcquire("k", 30*time.Second)
	require.NoError(t, err)
	for i, n := range []*fakeNode{nodes[2], nodes[1], nodes[0]} {
		elect(nodes, n, uint64(6+i))
		waitFor(t, 5*time.Second, n.pool.tbl.servingNow)
		_, _, _, left, err := n.pool.Query("k")
		require.NoError(t, err)
		require.Greater(t, left, 25*time.Second)
		require.LessOrEqual(t, left, 30*time.Second)
		_, err = nodes[1].pool.TryAcquire("k", 30*time.Second)
		require.ErrorIs(t, err, ErrLockNotAcquired)
	}
}

// A holder that is declared dead while nobody leads loses its locks once there
// is a leader.
func TestLocksOfANodeThatDiedBetweenLeaders(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	_, err := nodes[2].pool.TryAcquire("dead", 50*time.Second)
	require.NoError(t, err)
	_, err = nodes[1].pool.TryAcquire("alive", 50*time.Second)
	require.NoError(t, err)
	for _, n := range nodes {
		n.f.lose()
	}
	nodes[2].Crash()
	waitFor(t, 20*time.Second, func() bool {
		return nodes[0].Cluster.NumDeadNodes() == 1 && nodes[1].Cluster.NumDeadNodes() == 1
	})
	elect(nodes[:2], nodes[1], 6)
	waitFor(t, 5*time.Second, nodes[1].pool.tbl.servingNow)
	waitFor(t, 5*time.Second, func() bool { return !heldAt(t, nodes[1].pool, "dead") })
	require.True(t, heldAt(t, nodes[1].pool, "alive"))
	waitFor(t, 5*time.Second, func() bool { return nodes[0].pool.ReplicaCount() == 1 }) // replicated too
}

// The leader has just started and takes itself for the whole group, or nearly.
// What the others tell it of the group's size keeps it from serving on the word
// of nodes that have forgotten.
func TestRecoveryUsesTheLargestSizeKnown(t *testing.T) {
	nodes := fakeNodes(t, 5, Config{RecoveryTimeout: 3 * time.Second})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	lk, err := nodes[0].pool.TryAcquire("k", 50*time.Second)
	require.NoError(t, err)

	// Node 4 restarts, and sees only node 3 at first, which has not got the lock.
	n4 := nodes[4]
	cfg := *n4.pool.config
	n4.pool.Close()
	n4.f = &fakeLeadership{size: 2}
	for _, n := range n4.Cluster.AliveNodes() {
		if n.ID == nodes[3].ID() || n.ID == n4.ID() {
			n4.f.candidates = append(n4.f.candidates, n)
		}
	}
	n4.pool = NewPool(n4.Cluster, n4.f, &cfg)
	n4.OnStop(n4.pool.Close)
	require.False(t, n4.pool.synced.Load())
	nodes[3].pool.tbl.mu.Lock()
	for _, b := range nodes[3].pool.tbl.buckets {
		clear(b) // the lock went to the other replicas
	}
	nodes[3].pool.tbl.mu.Unlock()

	n4.f.become(n4.ID(), 6)
	require.Never(t, n4.pool.tbl.servingNow, time.Second, 5*time.Millisecond, "served after hearing from two of five")

	// It finds the rest.
	n4.f.mu.Lock()
	n4.f.candidates = n4.Cluster.AliveNodes()
	n4.f.mu.Unlock()
	waitFor(t, 2*time.Second, n4.pool.tbl.servingNow)
	_, _, tok, _, err := n4.pool.Query("k")
	require.NoError(t, err)
	require.Equal(t, lk.Token(), tok)
}

// A synced node and one that has just restarted meet while the leader, the only
// one left that has the lock, is out of reach. The group is so young that all of
// them still take it for smaller than it is: that every node they know of has
// answered must not count for anything. Found by the soak test.
func TestRecoveryInAGroupThatDoesNotKnowItsSize(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{})
	for _, n := range nodes {
		n.f.mu.Lock()
		n.f.size = 2 // two needed for a majority, as with MinClusterSize, but no third known of
		n.f.mu.Unlock()
	}
	a, b, c := nodes[0], nodes[1], nodes[2]
	elect(nodes, b, 5)
	waitServing(t, nodes, b)
	b.Net.Block(a.ID())
	c.Net.Block(a.ID()) // nor does it hear of the lock by gossip
	lk, err := b.pool.TryAcquire("k", 50*time.Second)
	require.NoError(t, err)
	require.Zero(t, a.pool.ReplicaCount())

	// c restarts.
	b.Net.Block(c.ID())
	cfg := *c.pool.config
	c.pool.Close()
	c.f = &fakeLeadership{size: 2}
	c.pool = NewPool(c.Cluster, c.f, &cfg)
	c.OnStop(c.pool.Close)
	c.Net.Unblock(a.ID())
	both := []*gossip.Node{a.Cluster.LocalNode(), a.Cluster.GetNode(c.ID())}
	a.f.mu.Lock()
	a.f.candidates = both
	a.f.mu.Unlock()
	require.True(t, a.pool.synced.Load() && !c.pool.synced.Load())
	a.f.become(a.ID(), 6)
	require.Never(t, a.pool.tbl.servingNow, 3*time.Second, 5*time.Millisecond, "opened without the lock")
	// Being sure of the group does not help while one of it is missing.
	a.f.knows(true, a, b, c)
	require.Never(t, a.pool.tbl.servingNow, 4*time.Second, 5*time.Millisecond, "opened without the lock")
	_, err = a.pool.TryAcquire("k", 5*time.Second)
	require.ErrorIs(t, err, ErrWarmingUp)

	// The third is back.
	b.Net.Heal()
	a.f.mu.Lock()
	a.f.candidates = a.Cluster.AliveNodes()
	a.f.mu.Unlock()
	require.Eventually(t, a.pool.tbl.servingNow, 500*time.Millisecond, time.Millisecond)
	_, err = a.pool.TryAcquire("k", 5*time.Second)
	require.ErrorIs(t, err, ErrLockNotAcquired)
	_, _, tok, _, err := a.pool.Query("k")
	require.NoError(t, err)
	require.Equal(t, lk.Token(), tok)
}

// knows sets what the election says of who belongs to the group.
func (f *fakeLeadership) knows(settled bool, nodes ...*fakeNode) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.members, f.settled = nil, settled
	for _, n := range nodes {
		f.members = append(f.members, n.ID())
	}
}

// restartPool gives the node a pool that has forgotten everything, and an
// election that knows of these candidates.
func (n *fakeNode) restartPool(size int, candidates ...*fakeNode) {
	cfg := *n.pool.config
	n.pool.Close()
	n.f = &fakeLeadership{size: size}
	for _, c := range candidates {
		n.f.candidates = append(n.f.candidates, n.Cluster.GetNode(c.ID()))
	}
	n.pool = NewPool(n.Cluster, n.f, &cfg)
	n.OnStop(n.pool.Close)
}

// The leader of a group of two restarts and the other takes over. Nobody else can
// know of a lock, so it does not wait; unless there is a sign of somebody else.
func TestRestartInAGroupOfTwo(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{})
	a, b, c := nodes[0], nodes[1], nodes[2] // c is about to join
	for _, n := range nodes[:2] {
		n.f.size = 2
		n.f.candidates = []*gossip.Node{n.Cluster.GetNode(a.ID()), n.Cluster.GetNode(b.ID())}
		n.f.knows(true, a, b)
	}
	elect(nodes[:2], a, 5)
	waitServing(t, nodes[:2], a)
	lk, err := a.pool.TryAcquire("k", 50*time.Second)
	require.NoError(t, err)

	a.restartPool(2, a, b)
	elect(nodes[:2], b, 6)
	require.Eventually(t, b.pool.tbl.servingNow, 500*time.Millisecond, time.Millisecond)
	_, _, tok, _, err := b.pool.Query("k")
	require.NoError(t, err)
	require.Equal(t, lk.Token(), tok)
	waitFor(t, 5*time.Second, a.pool.synced.Load)

	// Now c joins at b, which grants a lock with c's word for it before a has
	// heard of c. Then b restarts. It remembers c only as somebody to join.
	b.f.mu.Lock()
	b.f.candidates = []*gossip.Node{b.Cluster.GetNode(b.ID()), b.Cluster.GetNode(c.ID())}
	b.f.mu.Unlock()
	c.f.followTo(b.ID(), 6)
	waitFor(t, 5*time.Second, c.pool.synced.Load)
	lk, err = b.pool.TryAcquire("late", 50*time.Second)
	require.NoError(t, err)
	b.restartPool(2, a, b)
	b.f.knows(false, a, b, c)
	a.f.candidates = []*gossip.Node{a.Cluster.GetNode(a.ID()), a.Cluster.GetNode(b.ID())}
	a.f.knows(true, a, b)
	a.Net.Block(c.ID())
	elect(nodes[:2], a, 7)
	require.Never(t, a.pool.tbl.servingNow, time.Second, time.Millisecond, "opened though a node that may know of a lock has not answered")
	a.Net.Heal()
	a.f.mu.Lock()
	a.f.candidates = append(a.f.candidates[:2:2], a.Cluster.GetNode(c.ID()))
	a.f.mu.Unlock()
	require.Eventually(t, a.pool.tbl.servingNow, 500*time.Millisecond, time.Millisecond)
	_, _, tok, _, err = a.pool.Query("late")
	require.NoError(t, err)
	require.Equal(t, lk.Token(), tok)
}

// Another node becomes sure of the group while the leader waits.
func TestRecoveryAsksAgainWhoBelongsToTheGroup(t *testing.T) {
	nodes := fakeNodes(t, 2, Config{})
	a, b := nodes[0], nodes[1]
	elect(nodes, a, 5)
	waitServing(t, nodes, a)
	a.restartPool(2, a, b)
	b.f.knows(false, a, b)
	elect(nodes, a, 6)
	require.Never(t, a.pool.tbl.servingNow, 500*time.Millisecond, 5*time.Millisecond)
	b.f.knows(true, a, b)
	require.Eventually(t, a.pool.tbl.servingNow, statusRetry+time.Second, 5*time.Millisecond)
}

// Without the nodes it needs a leader serves once every lock that it may not know
// of has expired; or earlier, when it was told to.
func TestRecoveryWithoutTheNodesNeeded(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg      Config
		min, max time.Duration
	}{
		"by default":           {Config{MaxTTL: 3 * time.Second}, 3300 * time.Millisecond, 3800 * time.Millisecond},
		"with RecoveryTimeout": {Config{MaxTTL: time.Minute, RecoveryTimeout: time.Second}, time.Second, 1500 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			nodes := fakeNodes(t, 3, tc.cfg)
			a, b, c := nodes[0], nodes[1], nodes[2]
			elect(nodes, b, 5)
			waitServing(t, nodes, b)
			b.Net.Block(a.ID())
			c.Net.Block(a.ID()) // nor does it hear of the lock by gossip
			lk, err := b.pool.TryAcquire("k", 3*time.Second)
			require.NoError(t, err)
			require.Zero(t, a.pool.ReplicaCount())
			b.Net.Block(c.ID())
			c.restartPool(3, a, c)
			c.Net.Unblock(a.ID())
			a.f.mu.Lock()
			a.f.candidates = []*gossip.Node{a.Cluster.GetNode(a.ID()), a.Cluster.GetNode(c.ID())}
			a.f.mu.Unlock()
			start := time.Now()
			elect([]*fakeNode{a, c}, a, 6)
			require.Eventually(t, a.pool.tbl.servingNow, tc.max, time.Millisecond)
			require.GreaterOrEqual(t, time.Since(start), tc.min)
			_, err = a.pool.TryAcquire("k", time.Second)
			require.NoError(t, err)
			require.Equal(t, name == "by default", time.Now().After(lk.ValidUntil()))
		})
	}
}

// Every node has restarted: nothing is known, and nothing to wait for.
func TestColdStartServesAtOnce(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{})
	for _, n := range nodes {
		n.f.knows(false, nodes...)
	}
	require.False(t, nodes[0].pool.synced.Load())
	elect(nodes, nodes[0], 5)
	require.Eventually(t, nodes[0].pool.tbl.servingNow, 500*time.Millisecond, time.Millisecond)
}

// Recovery and catching up do not depend on the state fitting in one message.
func TestBigTableRecovers(t *testing.T) {
	const entries = 200_000
	nodes := fakeNodes(t, 3, Config{})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	lk, err := nodes[2].pool.TryAcquire("k", 50*time.Second)
	require.NoError(t, err)
	fill := make([]replicaEntry, entries)
	for i := range fill {
		fill[i] = wireTomb(fmt.Sprintf("app/resource/%08d", i), Token{Term: 1, Counter: uint64(i + 1)})
	}
	nodes[0].pool.tbl.applyAll(fill)

	// Node 1 has restarted, and takes everything from the leader.
	n := nodes[1]
	cfg := *n.pool.config
	n.pool.Close()
	n.pool = NewPool(n.Cluster, n.f, &cfg)
	n.OnStop(n.pool.Close)
	start := time.Now()
	waitFor(t, 30*time.Second, n.pool.synced.Load)
	t.Logf("caught up in %v", time.Since(start))
	require.GreaterOrEqual(t, n.pool.tbl.entryCount(), entries)

	// Node 2 has only some of it when it takes over.
	start = time.Now()
	elect(nodes, nodes[2], 6)
	waitFor(t, 30*time.Second, nodes[2].pool.tbl.servingNow)
	t.Logf("recovered in %v", time.Since(start))
	_, _, tok, _, err := nodes[2].pool.Query("k")
	require.NoError(t, err)
	require.Equal(t, lk.Token(), tok)
}

// Messages that no node of ours sends do no harm.
func TestMalformedMessages(t *testing.T) {
	nodes := fakeNodes(t, 2, Config{})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	entry := func(e map[string]any) map[string]any {
		return map[string]any{"p": "p", "t": uint64(1) << 60, "e": []any{e}}
	}
	garbage := []any{nil, "x", 7, -1, []int{1}, map[string]any{"p": 5}, map[string]any{"p": "p"},
		map[string]any{"p": "p", "e": []any{nil, 3}},
		entry(map[string]any{"k": "", "h": true}),
		entry(map[string]any{"k": "z", "h": true, "e": int64(-1) << 62}),
		entry(map[string]any{"k": "x", "h": true, "e": int64(1) << 62}),
		entry(map[string]any{"k": "y", "r": int64(-1) << 62}),
		map[string]any{"p": "p", "f": map[string]any{"b": -5, "a": "x"}}, map[string]any{"p": "p", "f": map[string]any{"b": 1 << 40}},
		map[string]any{"k": 9, "t": "no"}, map[string]any{"p": "p", "k": "", "ttl": int64(-1) << 62}, []byte{0xff, 0, 1}}
	to := nodes[0].Cluster.LocalNode()
	for _, mt := range []gossip.MessageType{lockAcquireMsg, lockReleaseMsg, lockExtendMsg, lockCancelMsg, lockQueryMsg, lockReplicaPushMsg, lockReplicaGossip, lockStateQueryMsg} {
		for _, g := range garbage {
			_ = nodes[1].Cluster.SendToReliable(to, mt, g)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			_ = nodes[1].Cluster.SendToWithResponseContext(ctx, to, mt, g, nil)
			cancel()
		}
	}
	waitFor(t, 5*time.Second, func() bool { _, err := nodes[1].pool.TryAcquire("after", time.Second); return err == nil })
}

func TestPoolsLeaveNothingBehind(t *testing.T) {
	nodes := fakeNodes(t, 3, Config{})
	elect(nodes, nodes[0], 5)
	waitServing(t, nodes, nodes[0])
	time.Sleep(time.Second)
	before := runtime.NumGoroutine()
	for i := range 200 {
		n := nodes[i%3]
		p := NewPool(n.Cluster, n.f, &Config{Name: fmt.Sprintf("x%d", i)})
		if i%2 == 0 {
			time.Sleep(rand.N(10 * time.Millisecond))
		}
		p.Close()
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= before+15 }, 15*time.Second, 100*time.Millisecond,
		"%d goroutines before", before)
}

// --- under load, with real elections ---

type loadNode struct {
	*clustertest.Node
	elections []*leader.LeaderElection
	pools     []*Pool
}

// loadCluster has default timings everywhere. The first pool is led by any node.
// The second, when wanted, by any but the first.
func loadCluster(t *testing.T, count int, two bool) []*loadNode {
	t.Helper()
	opts := []clustertest.Option{
		clustertest.WithConfig(func(c *gossip.Config) {
			d := gossip.DefaultConfig()
			c.SuspectTimeout, c.DeadNodeTimeout, c.GossipInterval = d.SuspectTimeout, d.DeadNodeTimeout, d.GossipInterval
			c.MsgCodec = shamaton.New()
		}),
		clustertest.WithMetaFunc(func(i int) map[string]string {
			return map[string]string{"role": fmt.Sprint(min(i, 1))}
		}),
	}
	var out []*loadNode
	for _, n := range clustertest.Build(t, count, opts...) {
		ln := &loadNode{Node: n}
		add := func(name string, ec *leader.Config) {
			el := leader.NewLeaderElection(n.Cluster, ec)
			el.Start()
			n.OnStop(el.Stop)
			p := NewPool(n.Cluster, el, &Config{Name: name})
			n.OnStop(p.Close)
			ln.elections, ln.pools = append(ln.elections, el), append(ln.pools, p)
		}
		ec := leader.DefaultConfig()
		ec.MinClusterSize = count/2 + 1
		add("all", ec)
		if two {
			ec := leader.DefaultConfig()
			ec.MinClusterSize = (count-1)/2 + 1
			ec.MetadataCriteria = map[string]string{"role": "1"}
			ec.HeartbeatMessageType = gossip.ReservedMsgsStart + 40
			ec.ForgetMessageType = gossip.ReservedMsgsStart + 41
			add("some", ec)
		}
		out = append(out, ln)
	}
	return out
}

// keepsItsLeaders has workers on every node take and release locks of every pool
// for d, and fails when a leader loses its lease meanwhile.
func keepsItsLeaders(t *testing.T, nodes []*loadNode, workers int, d time.Duration) {
	t.Helper()
	leaderOf := func(pool int) (int, uint64) {
		for i, n := range nodes {
			// A move to a higher term while it leads on is no loss: see tenure_test.go.
			if since, _, leading := n.elections[pool].Tenure(); leading {
				return i, since
			}
		}
		return -1, 0
	}
	type office struct {
		node int
		term uint64
	}
	var offices []office
	for i := range nodes[0].pools {
		require.Eventually(t, func() bool {
			for _, n := range nodes {
				lk, err := n.pools[i].TryAcquire("probe-"+n.Label, time.Second)
				if err != nil {
					return false
				}
				lk.Release()
			}
			return true
		}, 30*time.Second, 20*time.Millisecond)
		node, term := leaderOf(i)
		offices = append(offices, office{node, term})
	}

	var ok, failed atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, n := range nodes {
		for i, p := range n.pools {
			for w := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for k := 0; ; k++ {
						select {
						case <-stop:
							return
						default:
						}
						lk, err := p.TryAcquire(fmt.Sprintf("%s-%d-%d-%d", n.Label, i, w, k%50), 10*time.Second)
						if err == nil {
							err = lk.Release()
						}
						if err == nil {
							ok.Add(1)
							continue
						}
						if failed.Add(1) == 1 {
							t.Logf("first failure: %v", err)
						}
						time.Sleep(20 * time.Millisecond)
					}
				}()
			}
		}
	}
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		for i, was := range offices {
			if node, term := leaderOf(i); node != was.node || term != was.term {
				t.Errorf("pool %d: led by node %d at %d before the load, now by %d at %d", i, was.node, was.term, node, term)
				offices[i] = office{node, term}
			}
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("%.0f locks taken and released per second, %d failures", float64(ok.Load())/d.Seconds(), failed.Load())
	require.NotZero(t, ok.Load())
	require.Less(t, failed.Load(), ok.Load()/100+1, "failures, of %d", ok.Load())
}

func TestLeaderKeepsItsLeaseUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("load test")
	}
	t.Run("one pool", func(t *testing.T) { keepsItsLeaders(t, loadCluster(t, 4, false), 64, 15*time.Second) })
	// Leaders of two pools wait for each other's acknowledgements.
	t.Run("two pools", func(t *testing.T) { keepsItsLeaders(t, loadCluster(t, 4, true), 64, 15*time.Second) })
	t.Run("two slow replicas of three", func(t *testing.T) {
		nodes := loadCluster(t, 4, false)
		for _, a := range nodes {
			for _, b := range nodes[2:] {
				if a != b {
					a.Net.Delay(b.ID(), 200*time.Millisecond, 300*time.Millisecond)
				}
			}
		}
		keepsItsLeaders(t, nodes, 64, 15*time.Second)
	})
}
