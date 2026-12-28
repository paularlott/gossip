package leader_test

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/leader"
	"github.com/stretchr/testify/require"
)

// Tests of changes to who votes: a node ID used twice, nodes that become and
// cease to be eligible, and growth.

// A second process is started with the leader's node ID, as when a container is
// scheduled anew while the old one still runs.
func TestSecondProcessWithTheLeadersID(t *testing.T) {
	nodes := electionCluster(t, 3, 2)
	l := leaderOf(t, nodes)
	rest := without(nodes, l)
	twin := electionNode(t, "twin", l.ID().String(), rest[0], 2)
	watch(t, append(nodes, twin))
	_ = twin.Cluster.Join([]string{rest[1].Addr})
	time.Sleep(8 * voteLease)

	// With the first gone, the group works as usual.
	l.Crash()
	waitAgreedLeader(t, append(rest, twin))
}

// A voter leaves the group and another node takes its place, while the leader is
// out of touch with the newcomer: the group never has more than three members,
// yet four nodes have a vote within one lease.
func TestVoterReplacedDuringALease(t *testing.T) {
	ids := sortedIDs(4)
	zone := map[string]string{zoneKey: "z"}
	var nodes []*blNode
	for i, id := range ids {
		of := "z"
		if i == 3 {
			of = "other"
		}
		n := &blNode{Node: clustertest.NewNode(t, fmt.Sprintf("n%d", i), withID(id), clustertest.WithMeta(map[string]string{zoneKey: of}))}
		if i > 0 {
			n.Join(t, nodes[0].Node)
		}
		ec := blConfig(2, time.Hour)
		ec.MetadataCriteria = zone
		startElection(n, ec)
		nodes = append(nodes, n)
	}
	for _, n := range nodes {
		clustertest.WaitAlive(t, n.Cluster, 4)
		waitBaseline(t, n, 3)
	}
	waitAgreedLeader(t, nodes)
	watch(t, nodes)
	a := leaderOf(t, nodes)
	others := without(nodes[:3], a)
	b, c, d := others[0], others[1], nodes[3]

	clustertest.Split(clusterNodes(a), clusterNodes(c, d))
	time.Sleep(4 * time.Second) // c has given a up, b keeps it in office
	require.True(t, a.election.IsLeader())
	b.Cluster.LocalMetadata().SetString(zoneKey, "other")
	d.Cluster.LocalMetadata().SetString(zoneKey, "z")
	require.Eventually(t, func() bool { return c.election.IsLeader() || d.election.IsLeader() }, 10*time.Second, time.Millisecond)
}

// Three nodes become four, which come apart two and two before the first ones
// have taken note of the growth. MinClusterSize is above half of the largest
// size, as the documentation asks for: nobody leads.
func TestSplitStraightAfterGrowth(t *testing.T) {
	nodes := electionCluster(t, 3, 3)
	ec := blConfig(3, time.Hour)
	ec.StabilityPeriod = 0 // the default, 4s here
	n3 := &blNode{Node: clustertest.NewNode(t, "n3", clustertest.WithMeta(map[string]string{zoneKey: "z"}))}
	n3.Join(t, nodes[0].Node)
	ec.MetadataCriteria = map[string]string{zoneKey: "z"}
	startElection(n3, ec)
	nodes = append(nodes, n3)
	for _, n := range nodes {
		clustertest.WaitAlive(t, n.Cluster, 4)
	}
	watch(t, nodes)
	left, right := clusterNodes(nodes[:2]...), clusterNodes(nodes[2:]...)
	clustertest.Split(left, right)
	noLeader := func() bool {
		for _, n := range nodes {
			if n.election.IsLeader() {
				return false
			}
		}
		return true
	}
	require.Eventually(t, noLeader, 5*time.Second, 5*time.Millisecond)
	require.Never(t, func() bool { return !noLeader() }, 5*time.Second, 5*time.Millisecond, "half of the cluster has a leader")
	clustertest.Heal(left, right)
	waitAgreedLeader(t, nodes)
}

func TestFifteenNodes(t *testing.T) {
	if testing.Short() {
		t.Skip("many nodes")
	}
	nodes := blBuild(t, 15, blConfig(8, time.Hour))
	watch(t, nodes)
	waitAgreedLeader(t, nodes)
	up := nodes
	for range 3 {
		l := leaderOf(t, up)
		l.Crash()
		up = without(up, l)
		at := time.Now()
		leaderOf(t, up)
		t.Logf("replaced after %v", time.Since(at))
	}
}

func TestElectionsLeaveNothingBehind(t *testing.T) {
	nodes := clustertest.Build(t, 2)
	time.Sleep(500 * time.Millisecond)
	before := runtime.NumGoroutine()
	for range 100 {
		ec := blConfig(1, time.Hour)
		ec.LeaderTimeout = 20 * time.Millisecond
		ec.LeaderCheckInterval = 5 * time.Millisecond
		el := leader.NewLeaderElection(nodes[0].Cluster, ec)
		el.Start()
		time.Sleep(30 * time.Millisecond)
		el.Stop()
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= before+10 }, 15*time.Second, 100*time.Millisecond,
		"%d goroutines before", before)
}
