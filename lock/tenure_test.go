package lock

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paularlott/gossip"
	"github.com/stretchr/testify/require"
)

// A leader may move to a higher term while it goes on leading. It has nothing to
// recover then, and callers do not notice.

// tenuredFake is a fakeLeadership whose leader can do that.
type tenuredFake struct {
	*fakeLeadership
	since uint64
}

func (f *tenuredFake) Tenure() (since, term uint64, leading bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.since, f.term, f.isLeader
}

func (f *tenuredFake) set(since, term uint64, leading bool) {
	f.mu.Lock()
	f.since, f.term, f.isLeader = since, term, leading
	f.mu.Unlock()
	f.notify()
}

func TestTermMovesDuringATenure(t *testing.T) {
	c := newTestCluster(t)
	f := &tenuredFake{fakeLeadership: &fakeLeadership{has: true, leaderID: c.LocalNode().ID}}
	p := NewPool(c, f, &Config{Name: "tenure"})
	t.Cleanup(p.Close)
	f.set(10, 10, true)
	require.Eventually(t, func() bool { return p.tbl.servingTerm(10) }, 5*time.Second, time.Millisecond)

	first, err := p.TryAcquire("a", 10*time.Second)
	require.NoError(t, err)
	// One that is still being made durable while the term moves.
	tok, _, reason := p.tbl.acquire(10, "under way", claim{owner: c.LocalNode().ID, id: 1}, 10*time.Second)
	require.Empty(t, reason)

	f.set(10, 25, true)
	require.True(t, p.tbl.servingTerm(10), "closed for a recovery")
	require.True(t, p.stillLeading(10))
	require.EqualValues(t, 25, p.pushTerm(10), "replicas that know of the higher term refuse the lower")
	require.True(t, p.tbl.confirm("under way", tok), "the grant under way was dropped")
	second, err := p.TryAcquire("b", 10*time.Second)
	require.NoError(t, err)
	require.True(t, second.Token().After(first.Token()))
	require.NoError(t, first.Extend(20*time.Second))
	require.NoError(t, first.Release())

	// Another has led in between: this is a new tenure, however short the break was.
	f.set(40, 40, true)
	require.False(t, p.stillLeading(10))
	require.EqualValues(t, 10, p.pushTerm(10), "a write of the old tenure would pass for one of the new")
	require.Eventually(t, func() bool { return p.tbl.servingTerm(40) }, 5*time.Second, time.Millisecond)
	third, err := p.TryAcquire("c", 10*time.Second)
	require.NoError(t, err)
	require.True(t, third.Token().After(second.Token()))
}

// Voters keep hearing of terms above the leader's, so that it moves at every renewal,
// while all nodes take, extend and release locks, some of them the same ones.
func TestTermMovesUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("load test")
	}
	nodes := loadCluster(t, 4, false)
	var ldr *loadNode
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if n.elections[0].IsLeader() {
				ldr = n
			}
			lk, err := n.pools[0].TryAcquire("probe-"+n.Label, time.Second)
			if err != nil {
				return false
			}
			_ = lk.Release()
		}
		return ldr != nil
	}, 30*time.Second, 20*time.Millisecond)
	election := ldr.elections[0]
	since, term, leading := election.Tenure()
	require.True(t, leading)

	var ok, failed atomic.Int64
	fail := func(what string, err error) {
		if failed.Add(1) <= 5 {
			t.Errorf("%s: %v", what, err)
		}
	}
	var held sync.Map
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, n := range nodes {
		for w := range 12 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := 0; ; k++ {
					select {
					case <-stop:
						return
					default:
					}
					key := fmt.Sprintf("%s-%d", n.Label, w)
					if w%2 == 0 {
						key = fmt.Sprintf("shared-%d", k%5)
					}
					lk, err := n.pools[0].TryAcquire(key, 10*time.Second)
					if errors.Is(err, ErrLockNotAcquired) {
						time.Sleep(time.Millisecond)
						continue
					}
					if err != nil {
						fail("acquire", err)
						continue
					}
					if other, taken := held.LoadOrStore(key, lk.Token()); taken {
						t.Errorf("%s granted as %s while held as %s", key, lk.Token(), other)
					}
					if err := lk.Extend(10 * time.Second); err != nil {
						fail("extend", err)
					}
					held.Delete(key)
					if err := lk.Release(); err != nil {
						fail("release", err)
						continue
					}
					ok.Add(1)
				}
			}()
		}
	}

	moves := 0
	for end := time.Now().Add(12 * time.Second); time.Now().Before(end); {
		// As when a candidate has asked for a term in vain and gives it up.
		for _, n := range nodes {
			if n == ldr {
				continue
			}
			giveUpTerm(t, n, election.Term()+20)
		}
		time.Sleep(20 * time.Millisecond)
		from, now, leading := election.Tenure()
		if !leading || from != since {
			t.Fatalf("the leader was replaced, or its lease ran out: %d -> %d", since, from)
		}
		if now != term {
			moves, term = moves+1, now
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("%d moves, %d locks taken, extended and released, %d failures", moves, ok.Load(), failed.Load())
	require.GreaterOrEqual(t, moves, 8)
	require.NotZero(t, ok.Load())
	for _, n := range nodes {
		require.Eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			lk, err := n.pools[0].Acquire(ctx, "after-"+n.Label, time.Second)
			return err == nil && lk.Release() == nil
		}, 5*time.Second, 10*time.Millisecond)
	}
}

// giveUpTerm has a node tell the others that it gives a term up. It does so for a
// process that never was, so as not to give up what the node itself has.
func giveUpTerm(t *testing.T, n *loadNode, term uint64) {
	msg := struct {
		Kind        uint8     `msgpack:"k" json:"k"`
		Term        uint64    `msgpack:"t" json:"t"`
		Elected     bool      `msgpack:"e,omitempty" json:"e,omitempty"`
		LeaderTime  time.Time `msgpack:"ts" json:"ts"`
		Incarnation uint64    `msgpack:"i" json:"i"`
	}{Kind: 2, Term: term, Incarnation: 1}
	for _, peer := range n.elections[0].Candidates() {
		if peer.ID != n.Cluster.LocalNode().ID {
			if err := n.Cluster.SendToReliable(peer, gossip.LeaderVoteMsg, &msg); err != nil {
				t.Log(err)
			}
		}
	}
}
