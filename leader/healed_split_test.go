package leader_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/leader"
	"github.com/stretchr/testify/require"
)

// Four nodes that need three votes come apart two and two, for long enough that
// each side declares the other dead. With the default timings there is a leader
// within ten seconds of the network healing: at most DeadNodeRetryInterval (5s)
// until a dead node is pinged, and the election.
func TestLeaderSoonAfterAnEvenSplitHeals(t *testing.T) {
	defaults := clustertest.WithConfig(func(c *gossip.Config) {
		d := gossip.DefaultConfig()
		c.SuspectTimeout, c.DeadNodeTimeout, c.GossipInterval = d.SuspectTimeout, d.DeadNodeTimeout, d.GossipInterval
		// Rejoining the seed peers would help if it happened to fall into the
		// right moment. It must not be needed.
		c.PeerRecoveryInterval = time.Hour
	})
	zone := map[string]string{zoneKey: "z"}
	var nodes []*blNode
	for i, id := range sortedIDs(4) {
		n := &blNode{Node: clustertest.NewNode(t, fmt.Sprintf("n%d", i), withID(id), clustertest.WithMeta(zone), defaults)}
		if i > 0 {
			n.Join(t, nodes[0].Node)
		}
		ec := leader.DefaultConfig()
		ec.MinClusterSize = 3
		ec.MetadataCriteria = zone
		startElection(n, ec)
		nodes = append(nodes, n)
	}
	for _, n := range nodes {
		clustertest.WaitAlive(t, n.Cluster, 4)
	}
	waitAgreedLeader(t, nodes)

	left, right := nodes[:2], nodes[2:]
	clustertest.Split(clusterNodes(left...), clusterNodes(right...))
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if n.Cluster.NumDeadNodes() != 2 {
				return false
			}
		}
		return true
	}, 40*time.Second, 20*time.Millisecond, "the sides have not declared each other dead")
	for _, n := range nodes {
		require.False(t, n.election.HasLeader(), "half of the cluster has a leader")
	}

	clustertest.Heal(clusterNodes(left...), clusterNodes(right...))
	healed := time.Now()
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if !n.election.HasLeader() || n.election.GetLeaderID() != nodes[0].election.GetLeaderID() {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond, "no leader after the split healed")
	t.Logf("all follow a leader after %v", time.Since(healed))
}

// The split lasts longer than MaxDeadNodeRetryTime, and every node was started
// with one seed. Nodes that remember each other find each other again.
func TestLeaderAfterALongSplitHeals(t *testing.T) {
	quick := clustertest.WithConfig(func(c *gossip.Config) {
		c.DeadNodeRetryInterval = 500 * time.Millisecond
		c.MaxDeadNodeRetryTime = 2 * time.Second
		c.PeerRecoveryInterval = time.Second
	})
	var nodes []*blNode
	for _, n := range clustertest.Build(t, 4, quick) { // each joined the first only
		b := &blNode{Node: n}
		startElection(b, blConfig(3, time.Hour))
		nodes = append(nodes, b)
	}
	waitAgreedLeader(t, nodes)
	time.Sleep(12 * time.Second) // past the retries of the first join

	left, right := clusterNodes(nodes[:2]...), clusterNodes(nodes[2:]...)
	clustertest.Split(left, right)
	time.Sleep(8 * time.Second)
	for _, n := range nodes {
		require.Equal(t, 2, n.Cluster.NumAliveNodes())
	}
	clustertest.Heal(left, right)
	healed := time.Now()
	waitAgreedLeader(t, nodes)
	t.Logf("all follow a leader after %v", time.Since(healed))
}
