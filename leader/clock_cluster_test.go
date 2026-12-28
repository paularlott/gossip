package leader

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/stretchr/testify/require"
)

// skewedClock is the system clock with jumps, to stand for a process that was
// paused or a machine that was suspended.
type skewedClock struct{ mono, wall atomic.Int64 }

func (c *skewedClock) now() instant {
	i := systemClock()
	i.mono += time.Duration(c.mono.Load())
	i.wall = i.wall.Add(time.Duration(c.wall.Load()))
	return i
}

func skewedCluster(t *testing.T, count int) (els []*LeaderElection, clocks []*skewedClock) {
	t.Helper()
	for _, n := range clustertest.Build(t, count) {
		cfg := DefaultConfig()
		cfg.LeaderCheckInterval = 100 * time.Millisecond
		cfg.LeaderTimeout = time.Second
		cfg.ExpectedClusterSize = count
		el := NewLeaderElection(n.Cluster, cfg)
		c := &skewedClock{}
		el.clock = c.now
		el.Start()
		n.OnStop(el.Stop)
		els, clocks = append(els, el), append(clocks, c)
	}
	return els, clocks
}

func waitLeading(t *testing.T, els []*LeaderElection) int {
	t.Helper()
	at := -1
	require.Eventually(t, func() bool {
		for i, el := range els {
			if el.IsLeader() {
				at = i
				return true
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond)
	return at
}

// A leader that was not running for longer than its lease finds that out at the
// first question it is asked, before its timers or its loop have run, and it
// does not resume its old term.
func TestPausedLeaderHasLostItsLease(t *testing.T) {
	for name, stopped := range map[string]bool{"process paused": false, "machine suspended, monotonic clock stopped": true} {
		t.Run(name, func(t *testing.T) {
			els, clocks := skewedCluster(t, 3)
			i := waitLeading(t, els)
			ldr, term := els[i], els[i].Term()

			var toldFalse atomic.Bool
			defer ldr.WatchLeadership(func(is bool, at uint64) {
				if !is && at == term {
					toldFalse.Store(true)
				}
			})()

			// Under the lock, so that no renewal is in between.
			ldr.lock.Lock()
			clocks[i].wall.Add(int64(5 * time.Second))
			if !stopped {
				clocks[i].mono.Add(int64(5 * time.Second))
			}
			leading := ldr.leadingLocked()
			ldr.lock.Unlock()
			require.False(t, leading, "the lease outlived the pause")

			require.Eventually(t, toldFalse.Load, 2*time.Second, time.Millisecond, "watchers were not told")
			next := waitLeading(t, els)
			require.Greater(t, els[next].Term(), term)
		})
	}
}

// A voter that has seen a higher term than the leader's would refuse it for
// good. The leader moves above it without ceasing to lead.
func TestLeaderCatchesUpWithAHigherTerm(t *testing.T) {
	els, _ := skewedCluster(t, 3)
	i := waitLeading(t, els)
	ldr, voter := els[i], els[(i+1)%3]
	require.Eventually(t, func() bool { return voter.Term() == ldr.Term() }, 5*time.Second, 5*time.Millisecond)

	higher := ldr.Term() + 1_000_000
	voter.lock.Lock()
	voter.voter.promised = higher
	voter.lock.Unlock()

	deadline := time.Now().Add(5 * time.Second)
	for ldr.Term() <= higher || voter.Term() != ldr.Term() {
		require.True(t, ldr.IsLeader(), "leadership was interrupted")
		require.True(t, time.Now().Before(deadline), "leader at %d, voter saw %d and follows %d", ldr.Term(), higher, voter.Term())
		time.Sleep(time.Millisecond)
	}
	require.Equal(t, ldr.cluster.LocalNode().ID, voter.GetLeaderID())
}
