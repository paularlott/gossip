package lock

import (
	"fmt"
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/stretchr/testify/require"
)

// A server is lost with its disk, and a blank one takes its place under a new ID.

// afterALoss is a settled group of count nodes that has lost one that did not lead, and
// got over it.
func afterALoss(t *testing.T, count, minimum int, cfg Config) (left []*electedNode, ldr *electedNode) {
	t.Helper()
	nodes := electedNodes(t, count, minimum, 0, cfg)
	settled := func(nodes []*electedNode, size int) {
		waitFor(t, 30*time.Second, func() bool {
			for _, n := range nodes {
				if n.election.BaselineSize() != size {
					return false
				}
			}
			return true
		})
	}
	settled(nodes, count)
	ldr = servingLeader(t, nodes, 10*time.Second)
	lost := without(nodes, ldr)[0]
	lost.Crash()
	left = without(nodes, lost)
	settled(left, count-1)
	return left, servingLeader(t, left, 40*time.Second)
}

func blank(t *testing.T, label string, minimum int, cfg Config, seed *electedNode) *electedNode {
	t.Helper()
	n := attachElected(clustertest.NewNode(t, label), minimum, 0, cfg)
	n.Join(t, seed.Node)
	return n
}

// The leader goes on leading and serving without a break when blank nodes join, also one
// that leads alone, which will need the vote of the new one as soon as that has it.
func TestBlankNodesJoinALeader(t *testing.T) {
	cfg := Config{MaxTTL: 20 * time.Second}
	for _, tc := range []struct{ count, minimum, joins int }{{2, 1, 1}, {2, 1, 2}, {3, 2, 1}, {4, 3, 1}, {4, 2, 3}} {
		t.Run(fmt.Sprintf("%d of %d left, %d join", tc.count-1, tc.count, tc.joins), func(t *testing.T) {
			t.Parallel()
			left, ldr := afterALoss(t, tc.count, tc.minimum, cfg)
			since, _, _ := ldr.election.Tenure()
			var fresh []*electedNode
			for i := range tc.joins {
				fresh = append(fresh, blank(t, fmt.Sprint("blank", i), tc.minimum, cfg, ldr))
			}
			joined := time.Now()
			caughtUp := time.Duration(0)
			for time.Since(joined) < 8*time.Second {
				now, _, leading := ldr.election.Tenure()
				require.True(t, leading && now == since, "%v after the blank node joined the leader has lost the lead", time.Since(joined))
				lk, err := left[0].pool.TryAcquire("k", 5*time.Second)
				require.NoError(t, err, "%v after the blank node joined", time.Since(joined))
				require.NoError(t, lk.Release())
				synced := true
				for _, n := range fresh {
					synced = synced && n.pool.synced.Load()
				}
				if synced && caughtUp == 0 {
					caughtUp = time.Since(joined)
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Logf("synced after %v", caughtUp.Round(time.Millisecond))
			require.NotZero(t, caughtUp)
			require.Less(t, caughtUp, 2*time.Second)
			for _, n := range fresh {
				require.Equal(t, ldr.ID(), n.election.GetLeaderID())
			}
		})
	}
}

// The leader changes soon after the blank node has joined. Once that has caught up it
// is as good as the one it replaces. Before, there is one copy too few, and the locks
// have to run out.
func TestLeaderGoesAfterABlankNodeJoined(t *testing.T) {
	cfg := Config{MaxTTL: 8 * time.Second}
	wait := cfg.MaxTTL + cfg.MaxTTL/10
	for _, count := range []int{2, 3, 4} {
		for _, synced := range []bool{false, true} {
			for _, crash := range []bool{false, true} {
				t.Run(fmt.Sprintf("group of %d, caught up %v, crash %v", count, synced, crash), func(t *testing.T) {
					t.Parallel()
					minimum := max(count/2+1, 1)
					if count == 2 {
						minimum = 1
					}
					left, ldr := afterALoss(t, count, minimum, cfg)
					fresh := attachElected(clustertest.NewNode(t, "blank"), minimum, 0, cfg)
					if !synced {
						for _, n := range left {
							fresh.Net.DropType(n.ID(), lockStateQueryMsg)
						}
					}
					fresh.Join(t, ldr.Node)
					waitFor(t, 10*time.Second, func() bool {
						return fresh.pool.synced.Load() == synced && fresh.election.GetLeaderID() == ldr.ID()
					})
					rest := append(without(left, ldr), fresh)
					lk, err := rest[0].pool.TryAcquire("held", cfg.MaxTTL)
					require.NoError(t, err)
					if crash {
						ldr.Crash()
					} else {
						ldr.Retire()
					}
					gone := time.Now()
					fresh.Net.Heal()
					next := servingLeader(t, rest, 60*time.Second)
					without := time.Since(gone)
					t.Logf("no locks for %v, then from %s", without.Round(10*time.Millisecond), next.Label)
					if synced {
						require.Less(t, without, 8*time.Second)
					} else {
						require.Less(t, without, wait+10*time.Second)
					}
					again, err := next.pool.TryAcquire("held", time.Second)
					if err == nil && time.Now().Before(lk.ValidUntil()) {
						t.Fatalf("granted as %s while another has it as %s", again.Token(), lk.Token())
					}
				})
			}
		}
	}
}

// The blank node joins while the one left cannot lead, since it takes the two of them.
// It is the one left that is elected: it knows the locks there were, while a blank leader
// would have nobody to learn them from.
func TestBlankNodeIsNotPreferred(t *testing.T) {
	cfg := Config{MaxTTL: 4 * time.Second}
	for i := range 6 { // the IDs are drawn at random, and the lower one would be first
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			nodes := electedNodes(t, 2, 2, 0, cfg)
			ldr := servingLeader(t, nodes, 10*time.Second)
			old := without(nodes, ldr)[0]
			ldr.Crash()
			waitFor(t, 10*time.Second, func() bool { return !old.election.HasLeader() })
			fresh := blank(t, "blank", 2, cfg, old)
			joined := time.Now()
			waitFor(t, 10*time.Second, func() bool { return old.election.IsLeader() || fresh.election.IsLeader() })
			require.True(t, old.election.IsLeader(), "the blank node was elected")
			elected := time.Since(joined)
			servingLeader(t, nodes, 20*time.Second)
			t.Logf("elected %v after the blank one joined, locks after %v", elected.Round(10*time.Millisecond), time.Since(joined).Round(10*time.Millisecond))
		})
	}
}

// A blank node that dies before it can vote takes no lead away for longer than it takes
// to notice, and one that restarts time and again takes none at all.
func TestBlankNodeComesAndGoes(t *testing.T) {
	cfg := Config{MaxTTL: 20 * time.Second}
	t.Run("dies", func(t *testing.T) {
		t.Parallel()
		left, ldr := afterALoss(t, 2, 1, cfg)
		fresh := blank(t, "blank", 1, cfg, ldr)
		waitFor(t, 5*time.Second, fresh.pool.synced.Load)
		fresh.Crash()
		without, last := time.Duration(0), time.Now()
		for died := last; time.Since(died) < 8*time.Second; time.Sleep(5 * time.Millisecond) {
			now := time.Now()
			if !ldr.election.IsLeader() || !ldr.pool.tbl.servingNow() {
				without += now.Sub(last)
			}
			last = now
		}
		servingLeader(t, left, time.Second)
		t.Logf("no locks for %v", without.Round(10*time.Millisecond))
		require.Less(t, without, 4*time.Second)
	})
	t.Run("restarts", func(t *testing.T) {
		t.Parallel()
		_, ldr := afterALoss(t, 2, 1, cfg)
		since, _, _ := ldr.election.Tenure()
		fresh := blank(t, "blank", 1, cfg, ldr)
		for i := range 10 {
			for from := time.Now(); time.Since(from) < 500*time.Millisecond; time.Sleep(5 * time.Millisecond) {
				now, _, leading := ldr.election.Tenure()
				require.True(t, leading && now == since, "the lead was lost at restart %d", i)
			}
			id := fresh.ID().String()
			fresh.Crash()
			fresh = attachElected(clustertest.NewNode(t, "blank", clustertest.WithAddr(fresh.Addr), clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id })), 1, 0, cfg)
			fresh.Join(t, ldr.Node)
		}
	})
}

// Declaring the lost server gone ends the wait for its locks, as soon as the new node has
// been there for StabilityPeriod.
func TestForgettingTheLostServerEndsTheWait(t *testing.T) {
	cfg := Config{MaxTTL: 40 * time.Second}
	nodes := electedNodes(t, 2, 2, 0, cfg)
	ldr := servingLeader(t, nodes, 10*time.Second)
	old := without(nodes, ldr)[0]
	ldr.Crash()
	waitFor(t, 10*time.Second, func() bool { return !old.election.HasLeader() })
	blank(t, "blank", 2, cfg, old)
	joined := time.Now()
	waitFor(t, 10*time.Second, old.election.IsLeader)
	require.True(t, old.election.ForgetNode(ldr.ID()))
	servingLeader(t, nodes, 15*time.Second)
	t.Logf("locks %v after the blank node joined", time.Since(joined).Round(10*time.Millisecond))
}
