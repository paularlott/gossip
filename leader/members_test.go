package leader

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/stretchr/testify/require"
)

func TestMembers(t *testing.T) {
	le, _ := loneElection(t, &Config{StabilityPeriod: 50 * time.Millisecond})
	self := le.cluster.LocalNode().ID
	other, late := gossip.NodeID(uuid.New()), gossip.NodeID(uuid.New())
	is := func(settled bool, want ...gossip.NodeID) {
		t.Helper()
		ids, unknown, ok := le.Members()
		require.Empty(t, unknown)
		require.ElementsMatch(t, want, ids)
		require.Equal(t, settled, ok)
	}
	is(false)
	le.observe()
	le.members.see(other, time.Now())
	is(false, self, other)
	time.Sleep(60 * time.Millisecond)
	is(true, self, other)

	// One that leaves and comes back says nothing about there being others.
	le.members.leave(other)
	is(true, self)
	le.members.see(other, time.Now())
	is(true, self, other)

	// A new one does.
	le.members.see(late, time.Now())
	is(false, self, other, late)
	time.Sleep(60 * time.Millisecond)
	is(true, self, other, late)

	le.SetClusterSize(3, 2)
	is(false)
	le.observe()
	is(true, self) // no more than expected
	le.members.see(other, time.Now())
	le.members.see(late, time.Now())
	is(true, self, other, late)
	le.members.see(gossip.NodeID(uuid.New()), time.Now())
	_, _, ok := le.Members()
	require.False(t, ok, "more than expected")
}
