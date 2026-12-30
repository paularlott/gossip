package leader_test

import (
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/leader"
	"github.com/stretchr/testify/require"
)

// A node that is forgotten, or leaves, lowers the baseline only if it is in it: with a
// baseline below the number of nodes that are left, each half of a split group could elect.
func TestClusterBaselineCoversThoseLeft(t *testing.T) {
	join := func(t *testing.T, seed *blNode, label string, ec *leader.Config) *blNode {
		n := &blNode{Node: clustertest.NewNode(t, label)}
		n.Join(t, seed.Node)
		startElection(n, ec)
		return n
	}
	dead := func(t *testing.T, on *blNode, id gossip.NodeID) {
		t.Helper()
		require.Eventually(t, func() bool {
			n := on.Cluster.GetNode(id)
			return n != nil && n.GetObservedState() == gossip.NodeDead
		}, 20*time.Second, 20*time.Millisecond, "%s never saw the crashed node dead", on.Label)
	}
	member := func(on *blNode, id gossip.NodeID) bool {
		ids, _, _ := on.election.Members()
		for _, m := range ids {
			if m == id {
				return true
			}
		}
		return false
	}
	// forget also checks that the baseline holds for longer than it takes to grow again.
	forget := func(t *testing.T, on *blNode, id gossip.NodeID, was bool, want int) {
		t.Helper()
		require.Equal(t, was, on.election.ForgetNodeLocal(id), on.Label)
		require.Equal(t, want, on.election.BaselineSize(), "%s: baseline after the forget", on.Label)
		require.Nil(t, on.Cluster.GetNode(id), on.Label)
		require.False(t, member(on, id), "%s: still a member", on.Label)
		require.False(t, on.election.ForgetNodeLocal(id), "%s: forgotten twice", on.Label)
		require.Equal(t, want, on.election.BaselineSize(), on.Label)
	}

	t.Run("another group's node", func(t *testing.T) {
		groups := []string{"ours", "ours", "ours", "ours", "theirs"}
		ec := blConfig(0, time.Hour)
		ec.MetadataCriteria = map[string]string{"group": "ours"}
		var nodes []*blNode
		for _, n := range clustertest.Build(t, 5, clustertest.WithMetaFunc(func(i int) map[string]string { return map[string]string{"group": groups[i]} })) {
			nodes = append(nodes, &blNode{Node: n})
			startElection(nodes[len(nodes)-1], ec)
		}
		waitBaseline(t, nodes[0], 4)
		id := nodes[4].ID()
		nodes[4].Crash()
		dead(t, nodes[0], id)
		forget(t, nodes[0], id, false, 4)
	})

	t.Run("one that was replaced", func(t *testing.T) {
		ec := blConfig(0, time.Hour)
		nodes := blBuild(t, 4, ec)
		waitBaseline(t, nodes[0], 4)
		id := nodes[3].ID()
		nodes[3].Crash()
		dead(t, nodes[0], id)
		blank := join(t, nodes[0], "new", ec)
		waitDetected(t, nodes[0], 4)
		waitBaseline(t, blank, 4)
		forget(t, nodes[0], id, true, 4)
		blank.election.ForgetNodeLocal(id) // which it may have heard of
		require.Equal(t, 4, blank.election.BaselineSize(), "the new node")
	})

	t.Run("those lost longer ago than the node list goes back", func(t *testing.T) {
		nodes := blBuild(t, 4, blConfig(0, time.Hour))
		waitBaseline(t, nodes[0], 4)
		for _, lost := range nodes[2:] {
			lost.Crash()
		}
		for _, lost := range nodes[2:] {
			dead(t, nodes[0], lost.ID())
			nodes[0].Cluster.ForgetNode(lost.ID()) // as when NodeRetentionTime is over
		}
		require.Equal(t, 4, nodes[0].election.BaselineSize())
		forget(t, nodes[0], nodes[2].ID(), true, 3)
		forget(t, nodes[0], nodes[3].ID(), true, 2)
	})

	t.Run("one that left before it counted", func(t *testing.T) {
		ec := blConfig(0, time.Hour)
		ec.StabilityPeriod = 20 * time.Second
		nodes := blBuild(t, 3, ec)
		waitBaseline(t, nodes[0], 3)
		brief := join(t, nodes[0], "brief", ec)
		waitDetected(t, nodes[0], 4)
		require.Equal(t, 3, nodes[0].election.BaselineSize())
		brief.Retire()
		waitDetected(t, nodes[0], 3)
		require.Never(t, func() bool { return nodes[0].election.BaselineSize() != 3 }, time.Second, 20*time.Millisecond,
			"a node that was never in the baseline lowered it")
	})
}
