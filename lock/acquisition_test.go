package lock

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/stretchr/testify/require"
)

// Tests of the table with nothing around it: who owns a lock, for how long, and
// what late or repeated messages do.

func newID() gossip.NodeID { return gossip.NodeID(uuid.New()) }

// A release that failed for its caller, reply lost, arrives after the same node
// has the key again. Before every acquisition had its own token it released that.
func TestLateReleaseSparesTheNextAcquisition(t *testing.T) {
	tbl := newTable(time.Minute)
	serve(tbl, 1)
	x := newID()

	first, _, _ := tbl.tryAcquire("k", x, 10*time.Second)
	_, _, _ = tbl.release("k", first.Token)
	second, granted, _ := tbl.tryAcquire("k", x, 30*time.Second)
	require.True(t, granted)

	_, released, _ := tbl.release("k", first.Token)
	require.False(t, released)
	require.False(t, tbl.applyEntry(wireTomb("k", first.Token)), "nor may its tombstone")
	held, _, tok, _, _ := tbl.query("k")
	require.True(t, held && tok == second.Token)
}

func TestLateExtendDoesNotShortenOrRevive(t *testing.T) {
	tbl := newTable(time.Minute)
	serve(tbl, 1)
	clock := time.Now()
	setNow(tbl, func() time.Time { return clock })

	g, _, _ := tbl.tryAcquire("k", newID(), 10*time.Second)
	long, _, _ := tbl.extend("k", g.Token, 30*time.Second)
	late, ok, _ := tbl.extend("k", g.Token, time.Second)
	require.True(t, ok)
	require.Equal(t, long.RemainingMs, late.RemainingMs)
	require.True(t, late.Version.After(long.Version))

	clock = clock.Add(2 * time.Second)
	_, granted, _ := tbl.tryAcquire("k", newID(), time.Second)
	require.False(t, granted, "2s into an extension by 30s")

	tbl.release("k", g.Token)
	_, ok, _ = tbl.extend("k", g.Token, 30*time.Second)
	require.False(t, ok, "extended after its release")
	require.False(t, tbl.applyEntry(long), "a copy from before the release")
	require.Zero(t, tbl.count())
}

func TestCancel(t *testing.T) {
	tbl := newTable(time.Minute)
	serve(tbl, 1)
	clock := time.Now()
	setNow(tbl, func() time.Time { return clock })
	c := claim{owner: newID(), id: 1}

	g, _, _ := tbl.acquireAs("k", c, 30*time.Second)
	tomb, ok := tbl.cancel("k", c.id)
	require.True(t, ok)
	require.True(t, !tomb.Held && tomb.Token == g.Token)
	_, ok = tbl.cancel("k", c.id)
	require.True(t, ok, "a repeat has to replicate the tombstone as well: the first may have failed at that")
	_, granted, reason := tbl.acquireAs("k", c, 30*time.Second)
	require.False(t, granted, "a request that was overtaken by its cancellation was granted")
	require.Equal(t, reasonCancelled, reason)

	// Before the request it is about, and while somebody else has the key.
	other, _, _ := tbl.tryAcquire("k", c.owner, 30*time.Second)
	_, ok = tbl.cancel("k", 2)
	require.False(t, ok)
	held, _, tok, _, _ := tbl.query("k")
	require.True(t, held && tok == other.Token)
	_, granted, _ = tbl.acquireAs("elsewhere", claim{owner: c.owner, id: 2}, time.Second)
	require.False(t, granted)

	// It is not remembered for ever.
	clock = clock.Add(finishedFor + time.Second)
	tbl.reap()
	require.Empty(t, tbl.finished)
}

// A node that restarts quickly is not kept out by the locks of its earlier life.
func TestLaterIncarnationReleasesTheEarlier(t *testing.T) {
	tbl := newTable(time.Minute)
	serve(tbl, 1)
	x, y := newID(), newID()
	old := claim{owner: x, incarnation: 100, id: 1}
	tbl.acquireAs("a", old, 30*time.Second)
	old.id = 2
	tbl.acquireAs("b", old, 30*time.Second)
	tbl.acquireAs("c", claim{owner: y, incarnation: 50, id: 3}, 30*time.Second)

	// Refused, since c is taken, but the news counts and has to be replicated.
	_, changed, reason := tbl.acquire(1, "c", claim{owner: x, incarnation: 200, id: 4}, 30*time.Second)
	require.NotEmpty(t, reason)
	require.Len(t, changed, 2)
	require.Equal(t, 1, tbl.count())

	next := claim{owner: x, incarnation: 200, id: 5}
	_, granted, _ := tbl.acquireAs("a", next, 30*time.Second)
	require.True(t, granted)
	// A lower number proves nothing: the clock may have been set back.
	_, granted, _ = tbl.acquireAs("a", claim{owner: x, incarnation: 100, id: 6}, 30*time.Second)
	require.False(t, granted)
	require.Equal(t, 2, tbl.count())

	// The next leader finds out for itself.
	serve(tbl, 2)
	next.id, next.incarnation = 7, 300
	_, granted, _ = tbl.acquireAs("a", next, 30*time.Second)
	require.True(t, granted)
}

// Expiry travels as time remaining: how the clocks are set, or set anew, changes
// nothing.
func TestClocksNeedNotAgree(t *testing.T) {
	real := time.Now()
	leader, replica := newTable(30*time.Second), newTable(30*time.Second)
	setNow(leader, func() time.Time { return real.Add(time.Hour) })
	setNow(replica, func() time.Time { return real.Add(-time.Hour) })
	serve(leader, 1)
	g, _, _ := leader.tryAcquire("k", newID(), 10*time.Second)
	replica.applyEntry(g)
	serve(replica, 2)
	_, _, _, ms, _ := replica.query("k")
	require.EqualValues(t, 10_000, ms)

	// Rounding is in favour of keeping the lock.
	e := entry{token: g.Token, version: g.Token, held: true, expiresAt: real.Add(1500 * time.Microsecond)}
	require.EqualValues(t, 2, e.toWire("k", real).RemainingMs)
	e = entry{token: g.Token, releasedAt: real.Add(-1500 * time.Microsecond)}
	require.EqualValues(t, 1, e.toWire("k", real).AgeMs)
}

// Entries passed back and forth, each time a while under way, do not gain time.
func TestGossipDoesNotProlong(t *testing.T) {
	clock := time.Now()
	var tables [3]*table
	for i := range tables {
		tables[i] = newTable(10 * time.Second)
		setNow(tables[i], func() time.Time { return clock })
	}
	serve(tables[0], 1)
	grant, _, _ := tables[0].tryAcquire("held", newID(), 10*time.Second)
	gone, _, _ := tables[0].tryAcquire("gone", newID(), 10*time.Second)
	tables[0].release("gone", gone.Token)

	started := clock
	for clock.Sub(started) < 2*time.Minute {
		from, to := rand.IntN(3), rand.IntN(3)
		msg := tables[from].snapshot()
		clock = clock.Add(200 * time.Millisecond)
		tables[to].applyAll(msg)
		if rand.IntN(10) == 0 {
			tables[rand.IntN(3)].reap()
		}
		if clock.Sub(started) > 15*time.Second {
			for i := range tables {
				require.Zero(t, tables[i].count(), "still held %v after a grant for 10s", clock.Sub(started))
			}
		}
	}
	for i := range tables {
		tables[i].reap()
		require.Zero(t, tables[i].entryCount(), "entries keep each other alive: %+v", tables[i].snapshot())
	}
	require.EqualValues(t, 10_000, grant.RemainingMs)
}

// Losing and regaining service at one term must not start the counter again.
func TestReopeningAtOneTermKeepsTokensUnique(t *testing.T) {
	tbl := newTable(time.Minute)
	serve(tbl, 5)
	a, _, _ := tbl.tryAcquire("a", newID(), time.Second)
	tbl.relinquishLeadership()
	serve(tbl, 5)
	b, _, _ := tbl.tryAcquire("b", newID(), time.Second)
	require.True(t, b.Token.After(a.Token))
}

// Pages of a big table fit their limit, and everything that was in the table when
// the first was taken is on one of them, whatever happens in between.
func TestPagesOfABigTable(t *testing.T) {
	const entries, room = 200_000, 512 << 10
	tbl := newTable(time.Hour)
	serve(tbl, 2)
	owner := newID()
	for i := range entries {
		key := fmt.Sprintf("app/resource/%08d", i)
		if i%3 == 0 {
			tbl.applyEntry(wireGrant(key, Token{Term: 1, Counter: uint64(i + 1)}, owner, time.Hour))
		} else {
			tbl.applyEntry(wireTomb(key, Token{Term: 1, Counter: uint64(i + 1)}))
		}
	}

	start := time.Now()
	got := newTable(time.Hour)
	seen := map[string]int{}
	pages := 0
	var longest time.Duration
	for cur, done := (pageCursor{}), false; !done; pages++ {
		var page []replicaEntry
		at := time.Now()
		page, cur, done = tbl.page(cur, room, true)
		longest = max(longest, time.Since(at))
		size := 0
		for _, e := range page {
			size += entrySize(e.Key)
			seen[e.Key]++
		}
		require.LessOrEqual(t, size, room)
		got.applyAll(page)
		// Meanwhile locks come and go.
		for range 50 {
			key := fmt.Sprintf("app/resource/%08d", rand.IntN(entries))
			if _, _, tok, _, _ := tbl.query(key); !tok.IsZero() {
				tbl.release(key, tok)
			} else {
				tbl.tryAcquire(key, owner, time.Minute)
			}
			tbl.tryAcquire(fmt.Sprintf("new/%d", rand.Uint64()), owner, time.Minute)
		}
	}
	t.Logf("%d pages in %v, the longest %v", pages, time.Since(start), longest)
	for i := range entries {
		require.Equal(t, 1, seen[fmt.Sprintf("app/resource/%08d", i)])
	}
}

// A table so big that one bucket does not fit a page.
func TestPagesSmallerThanABucket(t *testing.T) {
	tbl := newTable(time.Hour)
	for i := range 5000 {
		tbl.applyEntry(wireTomb(fmt.Sprint(i), Token{Term: 1, Counter: 1}))
	}
	seen := map[string]int{}
	for cur, done := (pageCursor{}), false; !done; {
		var page []replicaEntry
		page, cur, done = tbl.page(cur, 3*entrySize("1234"), true)
		require.LessOrEqual(t, len(page), 4)
		require.True(t, done || len(page) > 0)
		for _, e := range page {
			seen[e.Key]++
		}
	}
	require.Len(t, seen, 5000)
	for k, n := range seen {
		require.Equal(t, 1, n, k)
	}
}

func TestSample(t *testing.T) {
	tbl := newTable(time.Hour)
	for i := range 500 {
		tbl.applyEntry(wireTomb(fmt.Sprint(i), Token{Term: 1, Counter: 1}))
	}
	require.Len(t, tbl.sample(1000), 500)
	seen := map[string]bool{}
	for range 200 {
		part := tbl.sample(50)
		require.Len(t, part, 50)
		for _, e := range part {
			seen[e.Key] = true
		}
	}
	require.Len(t, seen, 500, "some entries are never picked")
}

func TestGroupSize(t *testing.T) {
	var g groupSize
	require.Equal(t, 1, g.effective(1))
	g.learn(5, 1) // just started, and told by a leader
	require.Equal(t, 5, g.effective(1))
	require.Equal(t, 5, g.effective(3))
	require.Equal(t, 5, g.effective(5))
	require.Equal(t, 4, g.effective(4), "a node left, and the election knows")
	g.learn(5, 3)
	require.Equal(t, 4, g.effective(2), "a node left before the election had found them all")
	require.Equal(t, 7, g.effective(7))
}

func TestPushQueue(t *testing.T) {
	now := time.Now()
	acks := make(chan bool, 10)
	item := func(term uint64, keys int, until time.Time) push {
		return push{term: term, entries: make([]replicaEntry, keys), until: until, acks: acks}
	}
	later, before := now.Add(time.Second), now.Add(-time.Second)
	q := &pushQueue{waiting: []push{
		item(1, 1, before), item(1, 2, later), item(1, 2, later), item(1, 2, later), item(2, 1, later),
	}}
	limit := 5 * entrySize("")
	require.Len(t, q.next(limit, now), 2, "as much as fits")
	require.Len(t, acks, 1, "what nobody waits for is given up")
	require.False(t, <-acks)
	require.Len(t, q.next(limit, now), 1, "terms are not mixed")
	require.EqualValues(t, 2, q.next(limit, now)[0].term)
	require.Empty(t, q.next(limit, now))
	q.waiting = []push{item(1, 100, later)}
	require.Len(t, q.next(limit, now), 1, "what is too big still goes")
}
