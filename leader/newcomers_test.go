package leader

import (
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/stretchr/testify/require"
)

func TestWhoIsANewcomer(t *testing.T) {
	const L = time.Second
	old, fresh := gossip.NodeID{1}, gossip.NodeID{2}
	known := func(gossip.NodeID) bool { return true }
	standsBy := func(wait time.Duration) voteReply { return voteReply{NotReady: true, Lease: L, Wait: wait} }

	begin := func() *newcomers {
		c := &newcomers{}
		c.observe([]gossip.NodeID{old}, false, 0, L, known)
		c.observe([]gossip.NodeID{old, fresh}, true, 0, L, known)
		require.Equal(t, []gossip.NodeID{fresh}, c.list())
		return c
	}

	c := begin()
	require.False(t, c.answered(old, standsBy(L), 0, 1, L), "a node from before the election has restarted: its old vote may count for another")
	require.True(t, c.answered(fresh, standsBy(L), 0, 1, L))
	require.False(t, c.answered(fresh, voteReply{NotReady: true, Wait: L}, 0, 1, L), "it did not promise anything")
	require.Equal(t, []gossip.NodeID{fresh}, c.list(), "but is a newcomer still")

	// It restarts before it could vote, again and again, and just before if need be.
	require.True(t, c.answered(fresh, standsBy(L/100), L/10, L/10+1, L))
	for now := L / 2; now < 20*L; now += L / 2 {
		c.observe([]gossip.NodeID{old, fresh}, true, now, L, known)
		require.True(t, c.answered(fresh, standsBy(L), now, now+1, L), "at %v", now)
	}

	c = begin()
	require.True(t, c.answered(fresh, standsBy(L), 0, 1, L))
	require.False(t, c.answered(fresh, standsBy(L), L, L, L), "it may have voted and restarted unnoticed")
	require.False(t, c.answered(fresh, standsBy(L), L, L, L), "for good")

	c = begin()
	require.False(t, c.answered(fresh, voteReply{Granted: true, Lease: L}, 0, 1, L))
	require.False(t, c.answered(fresh, standsBy(L), 1, 2, L), "it has voted before")

	c = begin()
	c.observe([]gossip.NodeID{old, fresh}, true, L, L, known)
	require.Empty(t, c.list(), "it never answered")

	c = begin()
	c.observe([]gossip.NodeID{old, fresh}, false, 1, L, known)
	c.observe([]gossip.NodeID{old, fresh}, true, 2, L, known)
	require.Empty(t, c.list(), "the lead was lost and won with the newcomer in the count")

	c = begin()
	unseen := gossip.NodeID{3}
	require.True(t, c.answered(unseen, standsBy(L), 1, 2, L), "it answers before it has been seen")
	require.Contains(t, c.list(), unseen)

	c.observe(nil, true, 3, L, func(gossip.NodeID) bool { return false })
	require.Empty(t, c.counted, "nodes that are gone are not kept")
}
