package lock

import (
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/stretchr/testify/require"
)

// The group is one zone of the cluster. One of its nodes restarts where it cannot reach
// a second, and has only heard of it. A lock misses the first, and all others that have
// it restart, but the second, which is out of reach by then. Everybody left has
// answered the new leader, and only the first is synced: it must not say that nobody is
// missing.
func TestLockOnANodeOnlyHeardOf(t *testing.T) {
	cfg := Config{MaxTTL: 20 * time.Second, ReplicationTimeout: 300 * time.Millisecond}
	nodes := electedNodes(t, 4, 3, 0, cfg)
	ldr := servingLeader(t, nodes, 10*time.Second)
	rest := without(nodes, ldr)
	late, far, other := rest[0], rest[1], rest[2]

	restart := func(n *electedNode, seeds ...*electedNode) *electedNode {
		id := n.ID().String()
		back := clustertest.NewNode(t, n.Label+"'", clustertest.WithAddr(n.Addr), clustertest.WithConfig(func(c *gossip.Config) {
			c.NodeID = id
			c.StateGossipInterval = 200 * time.Millisecond
		}))
		cut(back, far.Node)
		e := attachElected(back, 3, 0, cfg)
		for _, s := range seeds {
			require.NoError(t, back.Cluster.Join([]string{s.Addr}))
		}
		return e
	}
	late.Crash()
	late = restart(late, ldr, other)
	waitFor(t, 20*time.Second, late.pool.synced.Load)
	ldr = servingLeader(t, []*electedNode{ldr, far, other}, 10*time.Second)
	members, unknown, _ := late.election.Members()
	require.Contains(t, append(members, unknown...), far.ID(), "nothing is known of the one out of reach")

	// The lock misses the one that is late.
	for _, n := range []*electedNode{ldr, far, other} {
		n.Net.DropType(late.ID(), lockReplicaPushMsg)
		n.Net.DropType(late.ID(), lockReplicaGossip)
	}
	holder := far
	var lk *Lock
	waitFor(t, 10*time.Second, func() bool {
		var err error
		lk, err = holder.pool.TryAcquire("k", 15*time.Second)
		return err == nil
	})
	if ldr == far {
		t.Skip("led by the one that is to be out of reach")
	}
	cut(far.Node, ldr.Node)
	cut(far.Node, other.Node)
	ldr.Crash()
	other.Crash()
	ldr = restart(ldr, late)
	other = restart(other, late, ldr)

	for time.Now().Before(lk.ValidUntil()) {
		got, err := late.pool.TryAcquire("k", time.Second)
		if err == nil && time.Now().Before(lk.ValidUntil()) {
			t.Fatalf("granted as %s while another has it as %s", got.Token(), lk.Token())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The nodes join and set their zone after that. The link between two of them fails in
// between, so that one still has the metadata of the other from before: it has to learn
// from the others that this one belongs to the group. Found by review.
func TestLockOnANodeWhoseZoneCameLate(t *testing.T) {
	cfg := Config{MaxTTL: 20 * time.Second, ReplicationTimeout: 300 * time.Millisecond}
	often := clustertest.WithConfig(func(c *gossip.Config) { c.StateGossipInterval = 200 * time.Millisecond })
	var nodes []*electedNode
	var ldr *electedNode
	for ldr == nil || ldr == nodes[2] || ldr == nodes[3] { // one with the broken link
		if nodes != nil {
			clustertest.StopAll([]*clustertest.Node{nodes[0].Node, nodes[1].Node, nodes[2].Node, nodes[3].Node})
		}
		built := clustertest.Build(t, 4, often)
		cut(built[2], built[3])
		nodes = nil
		for _, n := range built {
			nodes = append(nodes, attachElected(n, 3, 0, cfg))
		}
		ldr = servingLeader(t, nodes, 20*time.Second)
	}
	late, far := nodes[2], nodes[3]
	waitFor(t, 20*time.Second, func() bool {
		ids, unknown, settled := late.election.Members()
		return settled && late.pool.synced.Load() && len(ids) == 4 && len(unknown) == 0
	})
	other := without(nodes[:2], ldr)[0]

	// The lock misses the one that is late, and those that have it restart or are cut off.
	for _, n := range []*electedNode{ldr, far, other} {
		n.Net.DropType(late.ID(), lockReplicaPushMsg)
		n.Net.DropType(late.ID(), lockReplicaGossip)
	}
	var lk *Lock
	waitFor(t, 10*time.Second, func() bool {
		var err error
		lk, err = far.pool.TryAcquire("k", 15*time.Second)
		return err == nil
	})
	cut(far.Node, ldr.Node)
	cut(far.Node, other.Node)
	ldr.Crash()
	other.Crash()
	for _, x := range []*electedNode{ldr, other} {
		id := x.ID().String()
		back := clustertest.NewNode(t, x.Label+"'", clustertest.WithAddr(x.Addr), often, clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id }))
		cut(back, far.Node)
		require.NoError(t, back.Cluster.Join([]string{late.Addr}))
		attachElected(back, 3, 0, cfg)
	}
	for time.Now().Before(lk.ValidUntil()) {
		got, err := late.pool.TryAcquire("k", time.Second)
		if err == nil && time.Now().Before(lk.ValidUntil()) {
			t.Fatalf("granted as %s while another has it as %s", got.Token(), lk.Token())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// cut stops everything between a and b.
func cut(a, b *clustertest.Node) {
	a.Net.Block(b.ID())
	a.Net.BlockFrom(b.ID())
	b.Net.Block(a.ID())
	b.Net.BlockFrom(a.ID())
}
