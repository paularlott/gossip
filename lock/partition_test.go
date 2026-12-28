package lock_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/lock"
	"github.com/stretchr/testify/require"
)

// Locks over a network that comes apart, with the election scoped to a group as
// knot runs it.

func scopedOpts(count int) harnessOpts {
	zone := map[string]string{"zone": "z"}
	return harnessOpts{
		count: count, minSize: count/2 + 1, lockCfg: longLockCfg, criteria: zone,
		metadata: func(int) map[string]string { return zone },
	}
}

func inner(nodes ...*node) []*clustertest.Node {
	var out []*clustertest.Node
	for _, n := range nodes {
		out = append(out, n.Node)
	}
	return out
}

// tryBoth has two nodes go for each of a run of keys at once, for as long as
// the test asks, and fails if both are ever granted one. It reports how many
// each got.
func tryBoth(t *testing.T, a, b *node, span time.Duration) (gotA, gotB int) {
	t.Helper()
	deadline := time.Now().Add(span)
	for i := 0; time.Now().Before(deadline); i++ {
		key := fmt.Sprintf("contested-%d", i)
		var la, lb *lock.Lock
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); la, _ = a.pool.TryAcquire(key, 50*time.Second) }()
		go func() { defer wg.Done(); lb, _ = b.pool.TryAcquire(key, 50*time.Second) }()
		wg.Wait()
		if la != nil {
			gotA++
		}
		if lb != nil {
			gotB++
		}
		if la != nil && lb != nil {
			t.Fatalf("%s granted to %s (%s) and to %s (%s)", key, a.Label, la.Token(), b.Label, lb.Token())
		}
		time.Sleep(5 * time.Millisecond)
	}
	return gotA, gotB
}

// A leader cut off from everybody grants nothing that the others could grant as
// well. It used to: having no peer left alive counted as having nobody to
// replicate to, and so as success.
func TestIsolatedLeaderGrantsNothing(t *testing.T) {
	nodes := build(t, scopedOpts(3))
	old := nodeOf(nodes, waitOneLeader(t, nodes))
	rest := others(nodes, old.ID())
	waitGrantable(t, old.pool, 20*time.Second, 2*time.Second)

	clustertest.Split(inner(old), inner(rest...))
	cut := time.Now()
	gotOld, gotNew := tryBoth(t, old, rest[0], 8*time.Second)
	require.Zero(t, gotOld, "the isolated leader granted locks")
	require.NotZero(t, gotNew, "the majority never served")
	t.Logf("majority granted %d locks in %v", gotNew, time.Since(cut))
}

// The link between the leader and one follower fails, while the third node
// reaches both.
func TestOneBrokenLinkGrantsNothingTwice(t *testing.T) {
	nodes := build(t, scopedOpts(3))
	ldr := nodeOf(nodes, waitOneLeader(t, nodes))
	rest := others(nodes, ldr.ID())
	waitGrantable(t, ldr.pool, 20*time.Second, 2*time.Second)

	clustertest.Split(inner(ldr), inner(rest[0]))
	got, _ := tryBoth(t, ldr, rest[0], 6*time.Second)
	require.NotZero(t, got, "the leader still has a majority and must go on serving")
}

// Two nodes out of five fail together, one of them the leader. With the default
// WriteReplicas every grant is held by three.
func TestLocksSurviveTwoOfFiveCrashing(t *testing.T) {
	nodes := build(t, scopedOpts(5))
	ldr := nodeOf(nodes, waitOneLeader(t, nodes))
	rest := others(nodes, ldr.ID())
	holder := rest[0]
	require.Eventually(t, func() bool { return ldr.election.BaselineSize() == 5 }, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, 3, ldr.pool.WriteReplicas())
	waitGrantable(t, holder.pool, 20*time.Second, 2*time.Second)

	tokens := map[string]lock.Token{}
	for i := range 20 {
		lk, err := holder.pool.TryAcquire(fmt.Sprintf("k%d", i), 55*time.Second)
		require.NoError(t, err)
		tokens[lk.Key()] = lk.Token()
	}
	// Straight after the last grant, before gossip can have spread it.
	ldr.Net.Cut()
	rest[3].Net.Cut()
	ldr.Crash()
	rest[3].Crash()

	left := rest[:3]
	waitNewLeader(t, left, ldr.ID())
	waitGrantable(t, left[1].pool, 20*time.Second, 2*time.Second)
	for key, tok := range tokens {
		held, owner, got, _, err := left[1].pool.Query(key)
		require.NoError(t, err)
		require.True(t, held && owner == holder.ID() && got.Equal(tok), "%s: held=%v token %s, want %s", key, held, got, tok)
	}
}

// One replica restarts with nothing, and as soon as it has caught up the leader
// crashes. Every lock is still there, though only one node has been up all the
// time.
func TestLeaderCrashAfterAReplicaRestarted(t *testing.T) {
	o := scopedOpts(3)
	nodes := build(t, o)
	ldr := nodeOf(nodes, waitOneLeader(t, nodes))
	rest := others(nodes, ldr.ID())
	holder, replica := rest[0], rest[1]
	waitGrantable(t, holder.pool, 20*time.Second, 2*time.Second)

	const locks = 20
	tokens := map[string]lock.Token{}
	for i := range locks {
		lk, err := holder.pool.TryAcquire(fmt.Sprintf("k%d", i), 55*time.Second)
		require.NoError(t, err)
		tokens[lk.Key()] = lk.Token()
	}

	id := replica.ID()
	replica.Crash()
	back := &node{Node: clustertest.NewNode(t, "back", clustertest.WithAddr(replica.Addr),
		clustertest.WithMeta(o.criteria), clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = uuid.UUID(id).String() }))}
	back.Join(t, ldr.Node)
	o.attach(back)
	require.Eventually(t, func() bool { return back.pool.ReplicaCount() >= locks }, 10*time.Second, 5*time.Millisecond)
	time.Sleep(1200 * time.Millisecond) // LeaderTimeout: until it may vote again

	ldr.Crash()
	left := []*node{holder, back}
	waitNewLeader(t, left, ldr.ID())
	waitGrantable(t, back.pool, 20*time.Second, 2*time.Second)
	for key, tok := range tokens {
		held, owner, got, _, err := back.pool.Query(key)
		require.NoError(t, err)
		require.True(t, held && owner == holder.ID() && got.Equal(tok), "%s: held=%v token %s, want %s", key, held, got, tok)
	}
}

// restart starts the node again under its ID and address, with real elections.
func (o harnessOpts) restart(t *testing.T, n *node, seed *node) *node {
	t.Helper()
	id := n.ID().String()
	again := &node{Node: clustertest.NewNode(t, n.Label+"'", clustertest.WithAddr(n.Addr),
		clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id }))}
	o.attach(again)
	require.NoError(t, again.Cluster.Join([]string{seed.Addr}))
	return again
}

// The leader of a group of two restarts. The other does not hold up everybody
// until all the locks there may be have expired.
func TestLeaderOfTwoRestarts(t *testing.T) {
	for _, graceful := range []bool{false, true} {
		t.Run(fmt.Sprintf("graceful=%v", graceful), func(t *testing.T) {
			o := harnessOpts{count: 2, minSize: 2, lockCfg: longLockCfg}
			nodes := build(t, o)
			waitOneLeader(t, nodes)
			waitGrantable(t, nodes[0].pool, 20*time.Second, 2*time.Second)
			waitGrantable(t, nodes[1].pool, 20*time.Second, 2*time.Second)
			require.Eventually(t, func() bool {
				_, _, a := nodes[0].election.Members()
				_, _, b := nodes[1].election.Members()
				return a && b
			}, 10*time.Second, 10*time.Millisecond)

			ldr := nodeOf(nodes, nodes[0].election.GetLeaderID())
			other := others(nodes, ldr.ID())[0]
			lk, err := other.pool.TryAcquire("k", 50*time.Second)
			require.NoError(t, err)
			if graceful {
				ldr.Retire()
			} else {
				ldr.Crash()
			}
			again := o.restart(t, ldr, other)
			start := time.Now()
			waitGrantable(t, again.pool, 8*time.Second, 2*time.Second)
			t.Logf("locks again after %v", time.Since(start))
			_, err = again.pool.TryAcquire("k", 50*time.Second)
			require.ErrorIs(t, err, lock.ErrLockNotAcquired)
			require.NoError(t, lk.Release())
		})
	}
}
