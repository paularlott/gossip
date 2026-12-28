package lock

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/stretchr/testify/require"
)

func TestRecoveryCountsByID(t *testing.T) {
	ids := make([]gossip.NodeID, 4)
	for i := range ids {
		ids[i] = gossip.NodeID(uuid.New())
	}
	a, b, c, d := ids[0], ids[1], ids[2], ids[3]
	seen := []wireSeen{{ID: a}, {ID: b}, {ID: c, Heard: true}}
	old := nodeState{synced: true, tracks: true}
	blank := nodeState{first: true, tracks: true}
	count := func(answered map[gossip.NodeID]nodeState) (bool, int, int) {
		var r recovery
		r.count(answered, seen)
		return r.tracked, r.old, r.oldSynced
	}
	check := func(what string, answered map[gossip.NodeID]nodeState, tracked bool, n, synced int) {
		t.Helper()
		gotTracked, gotOld, gotSynced := count(answered)
		require.Equal(t, []any{tracked, n, synced}, []any{gotTracked, gotOld, gotSynced}, what)
	}
	check("nobody new", map[gossip.NodeID]nodeState{a: old}, true, 3, 1)
	check("a new one", map[gossip.NodeID]nodeState{a: old, c: blank}, true, 2, 1)
	check("one not known before", map[gossip.NodeID]nodeState{a: old, d: {tracks: true}}, true, 4, 1)
	check("a new one that is synced counts neither way", map[gossip.NodeID]nodeState{a: old, d: {first: true, synced: true, tracks: true}}, true, 3, 1)
	check("an older version", map[gossip.NodeID]nodeState{a: old, c: {synced: true}}, false, 3, 2)
}

func TestRosterRemembersForAWhile(t *testing.T) {
	now := time.Now()
	r := &roster{nowFn: func() time.Time { return now }}
	member, heard, both := gossip.NodeID(uuid.New()), gossip.NodeID(uuid.New()), gossip.NodeID(uuid.New())
	outside := map[gossip.NodeID]bool{}
	list := func(r *roster) (ids []gossip.NodeID) {
		for _, s := range r.list(time.Minute, func(id gossip.NodeID) bool { return outside[id] }) {
			ids = append(ids, s.ID)
		}
		return ids
	}
	r.see([]gossip.NodeID{member, both}, []gossip.NodeID{heard, both})
	require.ElementsMatch(t, []gossip.NodeID{member, heard, both}, list(r))

	// Known now to be of another group: only what was never more than hearsay goes.
	outside[heard], outside[both] = true, true
	require.ElementsMatch(t, []gossip.NodeID{member, both}, list(r))
	clear(outside)

	// The time goes on where it is passed on.
	now = now.Add(40 * time.Second)
	other := &roster{nowFn: r.nowFn}
	other.learn(time.Minute, r.list(time.Minute, nobody))
	now = now.Add(15 * time.Second)
	require.ElementsMatch(t, []gossip.NodeID{member, heard, both}, list(other))
	now = now.Add(6 * time.Second)
	require.Empty(t, list(other))
	require.Empty(t, list(r))
}

// A node that has gone since the last look was a member until now, not until that look.
func TestRosterCountsFromWhenANodeWent(t *testing.T) {
	now := time.Now()
	r := &roster{nowFn: func() time.Time { return now }}
	stays, goes, heard := gossip.NodeID(uuid.New()), gossip.NodeID(uuid.New()), gossip.NodeID(uuid.New())
	r.look([]gossip.NodeID{stays, goes}, []gossip.NodeID{heard})
	now = now.Add(50 * time.Second)
	r.look([]gossip.NodeID{stays}, nil)
	now = now.Add(59 * time.Second)
	require.Len(t, r.list(time.Minute, nobody), 3)
	r.look([]gossip.NodeID{stays}, nil)
	now = now.Add(2 * time.Second)
	left := r.list(time.Minute, nobody)
	require.Len(t, left, 1)
	require.Equal(t, stays, left[0].ID)
}

// A pool is the first only once, whatever is closed and made again in the process, and
// only for an ID that is new.
func TestFirstPoolOfANewID(t *testing.T) {
	cluster := func(id string, isNew bool) *gossip.Cluster {
		return clustertest.NewNode(t, "n", clustertest.WithConfig(func(c *gossip.Config) { c.NodeID, c.NodeIDIsNew = id, isNew })).Cluster
	}
	first := func(c *gossip.Cluster, name string) bool {
		p := NewPool(c, &fakeLeadership{}, &Config{Name: name})
		defer p.Close() // the last one of the cluster
		return p.first
	}
	made := cluster("", false)
	require.True(t, first(made, "p"))
	require.False(t, first(made, "p"))
	require.True(t, first(made, "q"))

	id := uuid.NewString()
	require.False(t, first(cluster(id, false), "p"))
	require.True(t, first(cluster(id, true), "p"))
	require.False(t, first(cluster(id, true), "p"), "a second cluster in the process")
}

// One of a fixed group is lost with its disk while it is needed, and a blank one takes its
// place. There are other groups in the cluster. The locks are back as soon as there is a
// leader, and those that were held still are.
func TestReplacedInAFixedGroup(t *testing.T) {
	cfg := Config{MaxTTL: 60 * time.Second}
	for _, tc := range []struct{ count, minimum int }{{2, 2}, {4, 3}} {
		for i := range 3 { // the IDs are random, and with them who leads
			t.Run(fmt.Sprintf("group of %d/%d", tc.count, i), func(t *testing.T) {
				t.Parallel()
				nodes := electedNodes(t, tc.count, tc.minimum, tc.count, cfg)
				ldr := servingLeader(t, nodes, 10*time.Second)
				rest := without(nodes, ldr)
				lk, err := rest[0].pool.TryAcquire("k", 50*time.Second)
				require.NoError(t, err)
				ldr.Crash()
				if tc.count == 4 {
					rest[2].Crash() // then two are left, too few
					rest = rest[:2]
				}
				waitFor(t, 15*time.Second, func() bool { return !rest[0].election.HasLeader() && rest[0].Cluster.NumDeadNodes() >= tc.count/2 })
				fresh := attachElected(clustertest.NewNode(t, "blank"), tc.minimum, tc.count, cfg)
				require.True(t, fresh.pool.first)
				fresh.Join(t, rest[0].Node)
				joined := time.Now()
				now := append(rest[:len(rest):len(rest)], fresh)
				got := servingLeader(t, now, 30*time.Second)
				t.Logf("locks %v after the blank node joined", time.Since(joined).Round(10*time.Millisecond))
				require.Less(t, time.Since(joined), 10*time.Second)
				held, _, tok, _, err := got.pool.Query("k")
				require.NoError(t, err)
				require.True(t, held && tok.Equal(lk.Token()))
				_, err = fresh.pool.TryAcquire("k", time.Second)
				require.Error(t, err)
				require.True(t, lk.ValidUntil().After(time.Now()))
			})
		}
	}
}

// The same, but the blank node has restarted before there was a leader, and may have
// forgotten what it was given together with the one that is lost. The wait is due.
func TestReplacementThatRestartedCounts(t *testing.T) {
	cfg := Config{MaxTTL: 10 * time.Second}
	nodes := electedNodes(t, 2, 2, 2, cfg)
	ldr := servingLeader(t, nodes, 10*time.Second)
	old := without(nodes, ldr)[0]
	ldr.Crash()
	waitFor(t, 15*time.Second, func() bool { return !old.election.HasLeader() })
	fresh := attachElected(clustertest.NewNode(t, "blank"), 2, 2, cfg)
	id := fresh.ID().String()
	fresh.Crash()
	again := attachElected(clustertest.NewNode(t, "blank", clustertest.WithAddr(fresh.Addr),
		clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id })), 2, 2, cfg)
	require.False(t, again.pool.first)
	again.Join(t, old.Node)
	pair := []*electedNode{old, again}
	waitFor(t, 15*time.Second, func() bool { return old.election.IsLeader() || again.election.IsLeader() })
	led := time.Now()
	servingLeader(t, pair, 30*time.Second)
	require.Greater(t, time.Since(led), cfg.MaxTTL)
}
