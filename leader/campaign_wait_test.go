package leader_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/stretchr/testify/require"
)

// slowToSuspect keeps a node that does not answer among those that are asked for votes.
var slowToSuspect = clustertest.WithConfig(func(c *gossip.Config) {
	c.SuspectTimeout, c.DeadNodeTimeout = 20*time.Second, 40*time.Second
})

// Rounds are not asked for in a tight loop when they cannot be won: not when the others are
// silent, and not when one is still waiting to vote and another is silent.
func TestLostRoundsAreSpacedOut(t *testing.T) {
	for _, joins := range []bool{false, true} {
		t.Run(map[bool]string{false: "nobody answers", true: "a blank node is not ready"}[joins], func(t *testing.T) {
			t.Parallel()
			a := electionNode(t, "a", uuid.NewString(), nil, 2, slowToSuspect)
			silent := electionNode(t, "silent", uuid.NewString(), a, 2, slowToSuspect)
			waitAgreedLeader(t, []*blNode{a, silent})
			a.Net.Block(silent.ID())
			a.Net.BlockFrom(silent.ID())
			require.Eventually(t, func() bool { return !a.election.HasLeader() }, 10*time.Second, time.Millisecond)
			if joins {
				blank := electionNode(t, "blank", uuid.NewString(), a, 2, slowToSuspect)
				blank.Net.Block(silent.ID())
				blank.Net.BlockFrom(silent.ID())
			}
			before := a.Net.Refused(silent.ID(), gossip.LeaderVoteMsg)
			from := time.Now()
			for time.Since(from) < 3*time.Second && !a.election.HasLeader() {
				time.Sleep(time.Millisecond)
			}
			rounds := a.Net.Refused(silent.ID(), gossip.LeaderVoteMsg) - before
			t.Logf("%d rounds in %v, leader %v", rounds, time.Since(from).Round(time.Millisecond), a.election.HasLeader())
			require.Less(t, rounds, 120)
			require.Equal(t, joins, a.election.HasLeader())
		})
	}
}

// A member that has been dead for so long that it has gone from the node list can still be
// declared gone.
func TestForgettingAMemberThatIsNotListedAnyMore(t *testing.T) {
	short := clustertest.WithConfig(func(c *gossip.Config) {
		c.NodeRetentionTime, c.NodeCleanupInterval = 500*time.Millisecond, 100*time.Millisecond
	})
	a := electionNode(t, "a", uuid.NewString(), nil, 1, short)
	b := electionNode(t, "b", uuid.NewString(), a, 1, short)
	member := func() bool {
		ids, _, _ := a.election.Members()
		return slices.Contains(ids, b.ID())
	}
	require.Eventually(t, member, 10*time.Second, 10*time.Millisecond)
	b.Crash()
	require.Eventually(t, func() bool { return a.Cluster.GetNode(b.ID()) == nil }, 20*time.Second, 10*time.Millisecond)
	require.True(t, member())
	a.election.ForgetNodeLocal(b.ID())
	require.False(t, member())
}
