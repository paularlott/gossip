package leader_test

import (
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/leader"
	"github.com/stretchr/testify/require"
)

// End-to-end checks of voted leadership over real clusters with injected
// network faults. The rules themselves are tested in model_test.go.

const (
	voteLease = time.Second // LeaderTimeout in these tests
	zoneKey   = "zone"
)

// sortedIDs returns n node IDs in ascending order, so a test can choose which
// node has the lowest.
func sortedIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = uuid.NewString()
	}
	sort.Strings(ids)
	return ids
}

func withID(id string) clustertest.Option {
	return clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id })
}

// electionNode starts a node with the given ID and an election scoped by zone,
// joined to seed unless that is nil.
func electionNode(t *testing.T, label, id string, seed *blNode, minSize int, opts ...clustertest.Option) *blNode {
	t.Helper()
	zone := map[string]string{zoneKey: "z"}
	// Nodes found dead during a fault are looked for again soon after it ends.
	quickRetry := clustertest.WithConfig(func(c *gossip.Config) { c.DeadNodeRetryInterval = 500 * time.Millisecond })
	opts = append([]clustertest.Option{withID(id), clustertest.WithMeta(zone), quickRetry}, opts...)
	n := &blNode{Node: clustertest.NewNode(t, label, opts...)}
	if seed != nil {
		n.Join(t, seed.Node)
	}
	ec := blConfig(minSize, time.Hour)
	ec.LeaderTimeout = voteLease
	ec.MetadataCriteria = zone
	startElection(n, ec)
	return n
}

// electionCluster starts count nodes; the first has the lowest ID. It waits
// for all of them to follow one leader and to know the cluster's size.
func electionCluster(t *testing.T, count, minSize int) []*blNode {
	t.Helper()
	var nodes []*blNode
	for i, id := range sortedIDs(count) {
		var seed *blNode
		if i > 0 {
			seed = nodes[0]
		}
		nodes = append(nodes, electionNode(t, fmt.Sprintf("n%d", i), id, seed, minSize))
	}
	for _, n := range nodes {
		clustertest.WaitAlive(t, n.Cluster, count)
		waitBaseline(t, n, count)
	}
	waitAgreedLeader(t, nodes)
	return nodes
}

func leaderOf(t *testing.T, nodes []*blNode) *blNode {
	t.Helper()
	var l *blNode
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if n.election.IsLeader() {
				l = n
				return true
			}
		}
		return false
	}, 15*time.Second, 5*time.Millisecond, "no leader")
	return l
}

func without(nodes []*blNode, x *blNode) []*blNode {
	var out []*blNode
	for _, n := range nodes {
		if n != x {
			out = append(out, n)
		}
	}
	return out
}

func clusterNodes(nodes ...*blNode) []*clustertest.Node {
	var out []*clustertest.Node
	for _, n := range nodes {
		out = append(out, n.Node)
	}
	return out
}

// watch checks the invariants of leadership for the rest of the test: never two
// leaders at once, never two for one term, and no node's term going backwards.
func watch(t *testing.T, nodes []*blNode) {
	t.Helper()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ledTerm := map[uint64]string{}
		last := make([]uint64, len(nodes))
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
			for i, n := range nodes {
				term := n.election.Term()
				if term < last[i] {
					t.Errorf("%s: term went from %d back to %d", n.Label, last[i], term)
				}
				last[i] = term
				if !n.election.IsLeader() {
					continue
				}
				for _, m := range nodes {
					// n led before and after m did, at one term: at the same time.
					if m != n && m.election.IsLeader() && n.election.IsLeader() && n.election.Term() == term {
						t.Errorf("%s and %s lead at once", n.Label, m.Label)
						return
					}
				}
				if n.election.IsLeader() && n.election.Term() == term {
					if other, ok := ledTerm[term]; ok && other != n.Label {
						t.Errorf("term %d was led by %s and %s", term, other, n.Label)
						return
					}
					ledTerm[term] = n.Label
				}
			}
		}
	}()
	t.Cleanup(func() { close(stop); wg.Wait() })
}

// A leader cut off from the majority stops leading before another is elected,
// and within LeaderTimeout. It used to go on for as long as its peers were only
// suspect, because a scoped election counted them.
func TestIsolatedLeaderStepsDownBeforeAnotherIsElected(t *testing.T) {
	nodes := electionCluster(t, 3, 2)
	watch(t, nodes)
	old := leaderOf(t, nodes)
	rest := without(nodes, old)

	clustertest.Split(clusterNodes(old), clusterNodes(rest...))
	start := time.Now()
	require.Eventually(t, func() bool { return !old.election.IsLeader() }, 5*time.Second, time.Millisecond)
	require.Less(t, time.Since(start), voteLease+100*time.Millisecond, "the isolated leader led on for too long")
	require.False(t, old.election.HasLeader())

	next := leaderOf(t, rest)
	require.Greater(t, next.election.Term(), old.election.Term())
	require.Never(t, func() bool { return old.election.IsLeader() }, 2*voteLease, 10*time.Millisecond)

	// Healed, it follows the new leader rather than contesting it.
	clustertest.Heal(clusterNodes(old), clusterNodes(rest...))
	waitAgreedLeader(t, nodes)
	require.Equal(t, next.ID(), old.election.GetLeaderID())
}

// A follower that misses heartbeats for a while takes up its leader again when
// it is back. It used to raise its own term meanwhile, name the lowest ID as
// leader and refuse the real one's heartbeats for good.
func TestFollowerRejoinsItsLeaderAfterABlip(t *testing.T) {
	ids := sortedIDs(3)
	// The blips are too short for anybody to be declared dead.
	patient := clustertest.WithConfig(func(c *gossip.Config) { c.DeadNodeTimeout = 10 * time.Second })
	a := electionNode(t, "a", ids[0], nil, 2, patient)
	b := electionNode(t, "b", ids[1], a, 2, patient)
	c := electionNode(t, "c", ids[2], a, 2, patient)
	nodes := []*blNode{a, b, c}
	for _, n := range nodes {
		waitBaseline(t, n, 3)
	}
	waitAgreedLeader(t, nodes)

	// The node with the lowest ID restarts, and another leads meanwhile.
	a.Crash()
	leaderOf(t, nodes[1:])
	a = electionNode(t, "a", ids[0], b, 2, patient, clustertest.WithAddr(a.Addr))
	nodes[0] = a
	waitBaseline(t, a, 3)
	time.Sleep(voteLease + 200*time.Millisecond) // until it has a vote again
	waitAgreedLeader(t, nodes)
	ldr := leaderOf(t, nodes)
	require.NotEqual(t, a.ID(), ldr.ID(), "the test needs a leader without the lowest ID")
	term := ldr.election.Term()
	follower := c
	if ldr == c {
		follower = b
	}
	watch(t, nodes)

	for range 2 {
		follower.Net.Cut()
		require.Eventually(t, func() bool { return !follower.election.HasLeader() }, 5*time.Second, 10*time.Millisecond)
		time.Sleep(2 * voteLease)
		require.Equal(t, term, follower.election.Term(), "a follower made up a term")
		follower.Net.Uncut()

		require.Eventually(t, func() bool {
			return follower.election.HasLeader() && follower.election.GetLeaderID() == ldr.ID()
		}, 10*time.Second, 20*time.Millisecond, "the follower does not accept the leader")
	}
	require.True(t, ldr.election.IsLeader())
	require.Equal(t, term, ldr.election.Term(), "a follower coming back cost the leader its term")
}

// Terms go on rising when every node has restarted and nobody remembers them.
func TestTermsRiseAcrossAFullRestart(t *testing.T) {
	nodes := electionCluster(t, 3, 2)
	before := leaderOf(t, nodes).election.Term()
	require.NotZero(t, before)
	clustertest.StopAll(clusterNodes(nodes...))

	again := electionCluster(t, 3, 2)
	require.Greater(t, leaderOf(t, again).election.Term(), before)
}

// The links between two nodes fail while a third reaches both. The leader stays
// and nobody else claims to lead.
func TestOneBrokenLinkKeepsOneLeader(t *testing.T) {
	nodes := electionCluster(t, 3, 2)
	watch(t, nodes)
	ldr := leaderOf(t, nodes)
	term := ldr.election.Term()
	rest := without(nodes, ldr)

	clustertest.Split(clusterNodes(ldr), clusterNodes(rest[0]))
	require.Never(t, func() bool { return !ldr.election.IsLeader() || ldr.election.Term() != term },
		6*voteLease, 10*time.Millisecond, "one broken link unseated the leader")
	require.Equal(t, ldr.ID(), rest[1].election.GetLeaderID())
}

// Links that work one way only, in every combination around the leader, never
// produce two leaders, and one is there again after they heal.
func TestOneWayLinks(t *testing.T) {
	nodes := electionCluster(t, 3, 2)
	watch(t, nodes)

	faults := []struct {
		name  string
		apply func(from, to *blNode)
		clear func(from, to *blNode)
	}{
		{"cannot send", func(a, b *blNode) { a.Net.Block(b.ID()) }, func(a, b *blNode) { a.Net.Unblock(b.ID()) }},
		{"does not hear", func(a, b *blNode) { a.Net.BlockFrom(b.ID()) }, func(a, b *blNode) { a.Net.UnblockFrom(b.ID()) }},
		{"loses replies", func(a, b *blNode) { a.Net.DropReplyRate(b.ID(), 1) }, func(a, b *blNode) { a.Net.DropReplyRate(b.ID(), 0) }},
	}
	for _, f := range faults {
		ldr := leaderOf(t, nodes)
		rest := without(nodes, ldr)
		// To one follower the leader is still elected by the other.
		f.apply(ldr, rest[0])
		require.Never(t, func() bool { return !ldr.election.IsLeader() }, 2*voteLease, 10*time.Millisecond,
			"leader that %s to one follower", f.name)
		// To both it cannot renew, or cannot tell that it has.
		f.apply(ldr, rest[1])
		if f.name != "does not hear" {
			require.Eventually(t, func() bool { return !ldr.election.IsLeader() }, 2*voteLease, 5*time.Millisecond,
				"leader that %s to anybody", f.name)
		}
		time.Sleep(2 * voteLease)
		f.clear(ldr, rest[0])
		f.clear(ldr, rest[1])
		waitAgreedLeader(t, nodes)
	}
}

// Neither a joining node with a lower ID nor one with a higher displaces a
// leader.
func TestJoiningNodesDoNotDisplaceTheLeader(t *testing.T) {
	ids := sortedIDs(5)
	nodes := []*blNode{electionNode(t, "n1", ids[1], nil, 2)}
	nodes = append(nodes, electionNode(t, "n2", ids[2], nodes[0], 2), electionNode(t, "n3", ids[3], nodes[0], 2))
	waitAgreedLeader(t, nodes)
	for _, n := range nodes {
		waitBaseline(t, n, 3)
	}
	ldr := leaderOf(t, nodes)
	term := ldr.election.Term()

	nodes = append(nodes, electionNode(t, "low", ids[0], nodes[0], 2), electionNode(t, "high", ids[4], nodes[0], 2))
	watch(t, nodes)
	require.Never(t, func() bool { return !ldr.election.IsLeader() || ldr.election.Term() != term },
		4*voteLease, 10*time.Millisecond, "a joining node displaced the leader")
	waitAgreedLeader(t, nodes)
	require.Equal(t, ldr.ID(), nodes[3].election.GetLeaderID())
}

// A leader that stops hands its votes back, so the next one is elected without
// waiting for them to expire.
func TestGracefulHandoverIsFasterThanALease(t *testing.T) {
	nodes := electionCluster(t, 3, 2)
	watch(t, nodes)
	old := leaderOf(t, nodes)

	start := time.Now()
	old.election.Stop()
	require.False(t, old.election.IsLeader())
	leaderOf(t, without(nodes, old))
	require.Less(t, time.Since(start), voteLease/2, "handover took as long as a crash")
}

// Every size of cluster elects exactly one leader, and replaces it after a
// crash when a majority is left.
func TestClusterSizes(t *testing.T) {
	for n := 1; n <= 5; n++ {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			nodes := electionCluster(t, n, n/2+1)
			watch(t, nodes)
			require.Never(t, func() bool {
				leaders := 0
				for _, n := range nodes {
					if n.election.IsLeader() {
						leaders++
					}
				}
				return leaders != 1
			}, voteLease, 10*time.Millisecond, "not exactly one leader")
			if n == 1 {
				return
			}

			old := leaderOf(t, nodes)
			rest := without(nodes, old)
			old.Crash()
			if n == 2 {
				require.Never(t, func() bool { return rest[0].election.IsLeader() }, 4*voteLease, 10*time.Millisecond,
					"one of two nodes leads alone")
				return
			}
			next := leaderOf(t, rest)
			require.Greater(t, next.election.Term(), old.election.Term())
			waitAgreedLeader(t, rest)
		})
	}
}

// Four nodes with MinClusterSize 3: an even split has no leader, and three
// against one has exactly one.
func TestFourNodeSplits(t *testing.T) {
	nodes := electionCluster(t, 4, 3)
	watch(t, nodes)
	ldr := leaderOf(t, nodes)
	rest := without(nodes, ldr)

	left, right := clusterNodes(ldr, rest[0]), clusterNodes(rest[1], rest[2])
	clustertest.Split(left, right)
	require.Eventually(t, func() bool { return !ldr.election.IsLeader() }, 2*voteLease, 5*time.Millisecond)
	require.Never(t, func() bool {
		for _, n := range nodes {
			if n.election.IsLeader() {
				return true
			}
		}
		return false
	}, 5*voteLease, 5*time.Millisecond, "half of the cluster elected a leader")
	clustertest.Heal(left, right)
	waitAgreedLeader(t, nodes)

	ldr = leaderOf(t, nodes)
	rest = without(nodes, ldr)
	clustertest.Split(clusterNodes(ldr), clusterNodes(rest...))
	next := leaderOf(t, rest)
	waitAgreedLeader(t, rest)
	require.Never(t, func() bool { return ldr.election.IsLeader() || !next.election.IsLeader() },
		2*voteLease, 5*time.Millisecond)
}

// Stopping while requests to unreachable peers are out returns at once and
// leaves nothing running.
func TestStopDuringARound(t *testing.T) {
	nodes := electionCluster(t, 3, 2)
	ldr := leaderOf(t, nodes)
	for _, n := range without(nodes, ldr) {
		ldr.Net.Delay(n.ID(), time.Minute, time.Minute)
	}
	time.Sleep(150 * time.Millisecond) // a renewal is now waiting for them

	start := time.Now()
	for _, n := range nodes {
		n.election.Stop()
	}
	require.Less(t, time.Since(start), voteLease, "Stop waited for the round")

	running := func() string {
		buf := make([]byte, 1<<20)
		for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			if strings.Contains(g, "leader.(*LeaderElection)") || strings.Contains(g, "leaderEventHandlers") {
				return g
			}
		}
		return ""
	}
	require.Eventually(t, func() bool { return running() == "" }, 2*time.Second, 10*time.Millisecond, "still running: %s", running())
}

// The events a leader's rise and fall fire, in order, to a handler that is slow
// enough to have cost the leader its lease if it held up the election.
func TestEventsAreOrderedAndDoNotHoldUpTheElection(t *testing.T) {
	nodes := electionCluster(t, 3, 2)
	ldr := leaderOf(t, nodes)
	next := without(nodes, ldr)

	var mu sync.Mutex
	seen := map[*blNode][]leader.EventType{}
	for _, n := range next {
		for _, e := range []leader.EventType{leader.BecameLeaderEvent, leader.SteppedDownEvent} {
			n.election.HandleEventFunc(e, func(e leader.EventType, _ gossip.NodeID) {
				if e == leader.BecameLeaderEvent {
					time.Sleep(2 * voteLease)
				}
				mu.Lock()
				defer mu.Unlock()
				seen[n] = append(seen[n], e)
			})
		}
	}
	ldr.election.Stop()
	second := leaderOf(t, next)
	require.Never(t, func() bool { return !second.election.IsLeader() }, 2*voteLease, 5*time.Millisecond,
		"a slow handler stopped the leader renewing")
	second.election.Stop()
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []leader.EventType{leader.BecameLeaderEvent, leader.SteppedDownEvent}, seen[second])
}
