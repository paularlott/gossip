package leader_test

import (
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/paularlott/gossip/leader"
	"github.com/stretchr/testify/require"
)

// A node of the group that another has only heard of counts as one of it once its metadata
// has come from others, alive or dead. One of another zone does not count.
func TestMembersOnlyHeardOf(t *testing.T) {
	nodes := clustertest.Build(t, 4, clustertest.WithMetaFunc(func(i int) map[string]string {
		return map[string]string{"zone": []string{"z", "z", "z", "other"}[i]}
	}), clustertest.WithConfig(func(c *gossip.Config) { c.StateGossipInterval = 200 * time.Millisecond }))
	a, b, same, other := nodes[0], nodes[1], nodes[2], nodes[3]
	for _, n := range nodes {
		for _, m := range nodes {
			clustertest.WaitMetadata(t, n.Cluster, m.ID(), map[string]string{"zone": m.Cluster.LocalNode().Metadata.GetString("zone")})
		}
	}

	late := clustertest.NewNode(t, "late", clustertest.WithConfig(func(c *gossip.Config) { c.StateGossipInterval = 200 * time.Millisecond }), clustertest.WithMeta(map[string]string{"zone": "z"}))
	for _, x := range []*clustertest.Node{same, other} {
		late.Net.Block(x.ID())
		late.Net.BlockFrom(x.ID())
		x.Net.Block(late.ID())
		x.Net.BlockFrom(late.ID())
	}
	cfg := leader.DefaultConfig()
	cfg.LeaderCheckInterval = 50 * time.Millisecond
	cfg.StabilityPeriod = 300 * time.Millisecond
	cfg.MetadataCriteria = map[string]string{"zone": "z"}
	el := leader.NewLeaderElection(late.Cluster, cfg)
	el.Start()
	t.Cleanup(el.Stop)
	late.Join(t, a)
	late.Join(t, b)

	is := func(members, unknown []gossip.NodeID) func() bool {
		return func() bool {
			ids, heard, settled := el.Members()
			return settled && sameIDs(ids, members) && sameIDs(heard, unknown)
		}
	}
	all := []gossip.NodeID{late.ID(), a.ID(), b.ID()}
	require.Eventually(t, is(append(all, same.ID()), nil), 20*time.Second, 10*time.Millisecond,
		"nodes heard of: %v", late.Cluster.UnknownNodes())

	same.Crash()
	other.Crash()
	require.Eventually(t, is(append(all, same.ID()), nil), 30*time.Second, 10*time.Millisecond,
		"once they are dead: %v", late.Cluster.UnknownNodes())
}

func sameIDs(a, b []gossip.NodeID) bool {
	in := map[gossip.NodeID]bool{}
	for _, id := range a {
		in[id] = true
	}
	for _, id := range b {
		if !in[id] {
			return false
		}
	}
	return len(a) == len(b)
}
