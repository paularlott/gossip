package lock

import (
	"hash/maphash"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/paularlott/gossip"
)

// entry is a single lock-table record held in the local replica store.
type entry struct {
	owner       gossip.NodeID
	incarnation uint64 // of the owner's process
	acquireID   uint64 // of the acquisition that the token was given to
	token       Token
	version     Token     // stamp of the latest change, see replicaEntry.Version
	held        bool      // false once released (tombstone)
	expiresAt   time.Time // meaningful while held
	releasedAt  time.Time // meaningful once released

	// unconfirmed is set on a grant that this node made as the leader, until it
	// is durable. Nobody has been told of it, so it is not gossiped, nor given to
	// other nodes once this one leads no more: they would hold on to it for its
	// whole time, though it may never be confirmed.
	unconfirmed bool
	// before is the tombstone that such a grant took the place of. It is what other
	// nodes are told meanwhile, and what is left when the grant is dropped: a node
	// that missed the release may still have the lock it was for. An expired lock need
	// not be kept, as its copies expire too.
	before *entry
}

// public returns what other nodes may be told of the entry, nil for nothing.
func (e *entry) public(pending bool) *entry {
	if e.unconfirmed && !pending {
		return e.before
	}
	return e
}

// confirmed marks the entry as one that others know, or may know.
func (e *entry) confirmed() { e.unconfirmed, e.before = false, nil }

// dropUnconfirmed takes the entry of k out, and puts back what it replaced.
func dropUnconfirmed(entries map[string]*entry, k string, e *entry) {
	if e.before != nil {
		entries[k] = e.before
	} else {
		delete(entries, k)
	}
}

// expired reports whether the entry no longer keeps anybody out: it was
// released, or its lease has lapsed.
func (e *entry) expired(now time.Time) bool {
	return !e.held || now.After(e.expiresAt)
}

// stale reports whether the entry is of no use to another node: a lapsed grant,
// or a tombstone that has outlived every copy of its grant.
func (e *entry) stale(now time.Time, retain time.Duration) bool {
	if e.held {
		return now.After(e.expiresAt)
	}
	return now.After(e.releasedAt.Add(retain))
}

func (e *entry) remaining(now time.Time) time.Duration {
	return max(e.expiresAt.Sub(now), 0)
}

// toWire describes the entry in time relative to now, rounded so that the
// receiver can only hold it for longer.
func (e *entry) toWire(key string, now time.Time) replicaEntry {
	w := replicaEntry{Key: key, Token: e.token, Held: e.held}
	if e.held {
		w.Owner, w.Incarnation, w.AcquireID = e.owner, e.incarnation, e.acquireID
		w.Version = e.version
		w.RemainingMs = int64((e.expiresAt.Sub(now) + time.Millisecond - 1) / time.Millisecond)
	} else {
		w.AgeMs = max(now.Sub(e.releasedAt).Milliseconds(), 0)
	}
	return w
}

func fromWire(w replicaEntry, now time.Time) *entry {
	// Out of range only in a message no node of ours sends.
	const limit = int64(365 * 24 * time.Hour / time.Millisecond)
	ago := func(ms int64) time.Duration { return time.Duration(min(max(ms, -limit), limit)) * time.Millisecond }

	e := &entry{token: w.Token, held: w.Held}
	if w.Held {
		e.owner, e.incarnation, e.acquireID = w.Owner, w.Incarnation, w.AcquireID
		e.version = w.Version
		if e.token.After(e.version) {
			e.version = e.token
		}
		e.expiresAt = now.Add(ago(w.RemainingMs))
	} else {
		e.releasedAt = now.Add(-max(ago(w.AgeMs), 0))
	}
	return e
}

// tombstone turns the entry into the record of its own release.
func (e *entry) tombstone(now time.Time) {
	*e = entry{token: e.token, releasedAt: now}
}

const (
	// retainGrace is added to the time tombstones are kept. A copy of a grant
	// expires later than the grant itself, by the time it spent on its way from
	// node to node.
	retainGrace = 10 * time.Second

	// finishedFor is how long the ID of a finished acquisition is remembered, to
	// refuse a request for it that was held up on the way.
	finishedFor = 30 * time.Second

	// tableBuckets divides the table, so that a page of it, or a sample, can be
	// had without going through all of it.
	tableBuckets = 256
)

// table is the node's replica store of lock state. Whoever currently holds
// leadership serves reads and writes against it; everyone else receives pushed
// and gossiped entries and answers recovery queries with it.
//
// # Authority and recovery
//
// A table refuses to grant until its node has been elected leader AND completed
// recovery, which merges the replica state of a majority (see
// Pool.recoverState). There is deliberately no time-based warm-up gate. Every
// grant is made for the term the caller leads at, and refused when that is not
// the term the table was opened for.
//
// # Time
//
// Each node measures expiry on its own monotonic clock, from the time remaining
// that it was told. The time a message spends on the way therefore makes a
// replica hold a lock longer than its owner may rely on it, never shorter, and
// neither the setting of the clocks nor a change to it matters.
//
// # Merge ordering
//
// Entries merge by token: higher token wins; equal token prefers the tombstone;
// equal token held-vs-held takes the later version. Token ordering comes from
// the single election domain, so a later leader's entries always dominate a
// zombie predecessor's regardless of clocks.
type table struct {
	mu      sync.Mutex
	seed    maphash.Seed
	buckets [tableBuckets]map[string]*entry

	term uint64
	// counter numbers the changes made at term. It only starts again with a new
	// term, whatever happens in between, so that no stamp is used twice.
	counter uint64
	// serving is true only while this node is the leader and has completed
	// recovery for the current term. Grants are refused otherwise.
	serving bool

	// seen has, for the current term, the latest incarnation of each node that
	// asked for a lock: the locks of its earlier ones have been released.
	seen map[gossip.NodeID]uint64
	// finished has the IDs of acquisitions that are over, with when they ended.
	finished map[uint64]time.Time
	// cancelled has the IDs of those that were cancelled when no grant for them
	// was here. There may be one on a node that is out of reach, and it is released
	// when it turns up, so these are remembered for as long as it can last. They
	// are few: most cancellations find their grant, and its tombstone does the same.
	cancelled map[uint64]time.Time
	// revoked has the tombstones made in that way that are not replicated yet.
	revoked []replicaEntry

	retain time.Duration // how long tombstones are kept
	nowFn  func() time.Time

	closed bool
}

func newTable(maxTTL time.Duration) *table {
	t := &table{
		seed:      maphash.MakeSeed(),
		seen:      make(map[gossip.NodeID]uint64),
		finished:  make(map[uint64]time.Time),
		cancelled: make(map[uint64]time.Time),
		retain:    maxTTL + retainGrace,
		nowFn:     time.Now,
	}
	for i := range t.buckets {
		t.buckets[i] = make(map[string]*entry)
	}
	return t
}

func (t *table) bucket(key string) map[string]*entry {
	return t.buckets[maphash.String(t.seed, key)%tableBuckets]
}

// close stops the table accepting further merges. Reaping is driven by the
// pool on the cluster's gossip event, so the table owns no timer of its own.
func (t *table) close() {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
}

// assumeLeadership records the term under which this table will serve and
// closes service until recovery completes.
func (t *table) assumeLeadership(term uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if term == t.term && t.serving {
		return // already serving this term
	}

	if term != t.term {
		t.term = term
		t.counter = 0
		// A grant of an earlier term that is still unconfirmed never will be: the
		// caller was told so, or will be.
		for _, entries := range t.buckets {
			for k, e := range entries {
				if e.unconfirmed {
					dropUnconfirmed(entries, k, e)
				}
			}
		}
	}
	clear(t.seen)
	t.serving = false
}

// open marks recovery for term complete; grants may proceed. It does nothing
// when the table has moved on to another term meanwhile.
func (t *table) open(term uint64) {
	t.mu.Lock()
	if t.term == term {
		t.serving = true
	}
	t.mu.Unlock()
}

// relinquishLeadership stops the table serving. The entries are deliberately
// kept: they are this node's replica view, needed by a future recovery and
// kept current by pushed and gossiped entries.
func (t *table) relinquishLeadership() {
	t.mu.Lock()
	t.serving = false
	t.mu.Unlock()
}

func (t *table) servingNow() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.serving
}

// servingTerm reports whether the table is open for service at term.
func (t *table) servingTerm(term uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.serving && t.term == term
}

// stampLocked returns the next stamp of the current term.
func (t *table) stampLocked() Token {
	t.counter++
	return Token{Term: t.term, Counter: t.counter}
}

// claim says who asks for a lock.
type claim struct {
	owner       gossip.NodeID
	incarnation uint64
	id          uint64 // of the acquisition; a repeated request has the same
}

// acquire grants a lock if the key is free, for a leader at term. It returns the
// changed entries, which have to be replicated also when the lock is refused:
//
//   - A repeat of the request that was granted is granted again, with the same
//     token and its full time.
//   - A later incarnation of a node than those before proves that these are
//     gone, so their locks are released.
func (t *table) acquire(term uint64, key string, c claim, ttl time.Duration) (token Token, changed []replicaEntry, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()

	if !t.serving || t.term != term {
		return Token{}, nil, reasonRecovering
	}
	if t.overLocked(c.id) {
		return Token{}, nil, reasonCancelled
	}
	if c.incarnation > t.seen[c.owner] {
		t.seen[c.owner] = c.incarnation
		changed = t.releaseLocked(now, func(e *entry) bool {
			return e.owner == c.owner && e.incarnation < c.incarnation
		})
	}

	entries := t.bucket(key)
	if e, ok := entries[key]; ok && !e.expired(now) {
		if e.acquireID != c.id {
			return Token{}, changed, "already held"
		}
		t.extendLocked(e, now, ttl)
		return e.token, append(changed, e.toWire(key, now)), ""
	}

	token = t.stampLocked()
	e := &entry{
		owner:       c.owner,
		incarnation: c.incarnation,
		acquireID:   c.id,
		token:       token,
		version:     token,
		held:        true,
		expiresAt:   now.Add(ttl),
		unconfirmed: true,
	}
	if old := entries[key]; old != nil {
		if old.unconfirmed {
			old = old.before
		}
		if old != nil && !old.held {
			e.before = old
		}
	}
	entries[key] = e
	return token, append(changed, e.toWire(key, now)), ""
}

// confirm notes that a grant is durable, and may be made known. It reports false
// when there is no such grant any more.
func (t *table) confirm(key string, token Token) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.bucket(key)[key]
	if !ok || !e.held || !e.token.Equal(token) {
		return false
	}
	e.confirmed()
	return true
}

// overLocked reports whether the acquisition id has ended.
func (t *table) overLocked(id uint64) bool {
	if _, over := t.finished[id]; over {
		return true
	}
	_, over := t.cancelled[id]
	return over
}

// cancel ends the acquisition id of key: what it was granted is released, and a
// request for it that is still on its way will be refused. It returns the
// tombstone to replicate, also when the key was released before, in case that
// has not reached enough nodes.
func (t *table) cancel(key string, id uint64) (replicaEntry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()
	e, ok := t.bucket(key)[key]
	if _, before := t.finished[id]; before || (ok && e.held && e.acquireID == id) {
		t.finished[id] = now
	} else {
		t.cancelled[id] = now
	}
	if !ok || (e.held && e.acquireID != id) {
		return replicaEntry{}, false
	}
	if e.held {
		e.tombstone(now)
	}
	return e.toWire(key, now), true
}

// release converts a held grant into a release record when the token matches,
// returning the tombstone for replication. Releasing an absent or expired key
// succeeds silently (idempotent). Releasing the same grant again returns its
// tombstone again, so that a release that was not made durable can be retried.
func (t *table) release(key string, token Token) (replicaEntry, bool, string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()

	e, ok := t.bucket(key)[key]
	if ok && !e.held && e.token.Equal(token) {
		return e.toWire(key, now), true, ""
	}
	if !ok || e.expired(now) {
		return replicaEntry{}, true, ""
	}
	if !e.token.Equal(token) {
		return replicaEntry{}, false, "token mismatch"
	}

	t.finished[e.acquireID] = now
	e.tombstone(now)
	return e.toWire(key, now), true, ""
}

// extend gives a held lock at least ttl from now when the token matches,
// returning the updated entry for replication. It never takes time away, so an
// extend that arrives late or twice does no harm.
func (t *table) extend(key string, token Token, ttl time.Duration) (replicaEntry, bool, string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()

	if !t.serving {
		return replicaEntry{}, false, reasonRecovering
	}
	e, ok := t.bucket(key)[key]
	if !ok || e.expired(now) {
		return replicaEntry{}, false, "not held"
	}
	if !e.token.Equal(token) {
		return replicaEntry{}, false, "token mismatch"
	}
	t.extendLocked(e, now, ttl)
	return e.toWire(key, now), true, ""
}

func (t *table) extendLocked(e *entry, now time.Time, ttl time.Duration) {
	e.version = t.stampLocked()
	if until := now.Add(ttl); until.After(e.expiresAt) {
		e.expiresAt = until
	}
}

// releaseLocked tombstones every live lock that match picks and returns the
// tombstones.
func (t *table) releaseLocked(now time.Time, match func(*entry) bool) (tombs []replicaEntry) {
	for _, entries := range t.buckets {
		for k, e := range entries {
			if !e.expired(now) && match(e) {
				t.finished[e.acquireID] = now
				e.tombstone(now)
				tombs = append(tombs, e.toWire(k, now))
			}
		}
	}
	return tombs
}

// heldBy returns the versions of the live locks held by a node, by key.
func (t *table) heldBy(owner gossip.NodeID) map[string]Token {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()
	out := make(map[string]Token)
	for _, entries := range t.buckets {
		for k, e := range entries {
			if e.owner == owner && !e.expired(now) {
				out[k] = e.version
			}
		}
	}
	return out
}

// releaseHeldBy tombstones the locks of a node that has died, so that they are free
// at once rather than at the end of their TTLs: those that heldBy returned, except any
// that the node has asked for or extended since, and except those of the process that
// is alive, if not zero.
func (t *table) releaseHeldBy(owner gossip.NodeID, held map[string]Token, alive uint64) (tombs []replicaEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()
	for k, version := range held {
		e, ok := t.bucket(k)[k]
		if ok && e.owner == owner && !e.expired(now) && e.version.Equal(version) && (alive == 0 || e.incarnation != alive) {
			t.finished[e.acquireID] = now
			e.tombstone(now)
			tombs = append(tombs, e.toWire(k, now))
		}
	}
	return tombs
}

// owners returns the nodes that hold a lock.
func (t *table) owners() map[gossip.NodeID]struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()
	out := make(map[gossip.NodeID]struct{})
	for _, entries := range t.buckets {
		for _, e := range entries {
			if !e.expired(now) {
				out[e.owner] = struct{}{}
			}
		}
	}
	return out
}

// query reports a key's current state. ready is false when the table is not
// currently the serving authority, in which case callers must not treat the
// key as free.
func (t *table) query(key string) (held bool, owner gossip.NodeID, token Token, remainingMs int64, ready bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.serving {
		return false, gossip.EmptyNodeID, Token{}, 0, false
	}

	now := t.nowFn()
	e, ok := t.bucket(key)[key]
	if !ok || e.expired(now) {
		return false, gossip.EmptyNodeID, Token{}, 0, true
	}

	return true, e.owner, e.token, e.remaining(now).Milliseconds(), true
}

// applyEntry merges one entry from a peer (push, gossip, or recovery) using the
// token-ordered rules. Returns false when the entry was dominated.
func (t *table) applyEntry(w replicaEntry) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.applyEntryLocked(w, t.nowFn())
}

func (t *table) applyEntryLocked(w replicaEntry, now time.Time) bool {
	if t.closed || w.Key == "" {
		return false
	}

	incoming := fromWire(w, now)
	entries := t.bucket(w.Key)
	cur, ok := entries[w.Key]
	if _, over := t.cancelled[incoming.acquireID]; over && incoming.held {
		incoming.tombstone(now)
		if !ok || incoming.token.After(cur.token) || (cur.held && cur.token.Equal(incoming.token)) {
			t.revoked = append(t.revoked, incoming.toWire(w.Key, now))
		}
	}
	switch {
	case !ok && incoming.stale(now, t.retain):
		return false // forgotten here already, and rightly so
	case !ok, incoming.token.After(cur.token):
		entries[w.Key] = incoming
		t.advanceCounterLocked(incoming)
		return true
	case cur.token.After(incoming.token):
		return false // dominated; stale write arriving late
	case !incoming.held && cur.held:
		entries[w.Key] = incoming // tombstone beats its grant
		return true
	case incoming.held && !cur.held:
		return false // already released; a grant cannot resurrect
	case incoming.held && incoming.version.After(cur.version):
		cur.confirmed() // a later leader has found it on a replica, and gone on with it
		cur.version = incoming.version
		if incoming.expiresAt.After(cur.expiresAt) {
			cur.expiresAt = incoming.expiresAt
		}
		t.advanceCounterLocked(incoming)
		return true
	default:
		// The same fact again. The time noted when it was first heard is the
		// closest to the truth: taking the later one would have an entry gain
		// time each time it is passed on, without end.
		return true
	}
}

// advanceCounterLocked keeps the local counter past any stamp seen of the
// current term, so freshly minted ones cannot collide.
func (t *table) advanceCounterLocked(e *entry) {
	for _, tok := range []Token{e.token, e.version} {
		if tok.Term == t.term && tok.Counter > t.counter {
			t.counter = tok.Counter
		}
	}
}

// takeRevoked returns the tombstones of grants that turned up after they had been
// cancelled, for replication.
func (t *table) takeRevoked() []replicaEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := t.revoked
	t.revoked = nil
	return out
}

// applyAll merges a batch of entries and reports how many were adopted.
func (t *table) applyAll(entries []replicaEntry) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()
	n := 0
	for _, w := range entries {
		if t.applyEntryLocked(w, now) {
			n++
		}
	}
	return n
}

// page returns the entries from a cursor on, live grants and tombstones, as many
// as fit in room bytes (see entrySize) but at least one, and where to go on.
// Tombstones travel so that a released grant cannot be resurrected by a node
// that never saw the release.
//
// Grants that are not durable yet are on it only if pending is set, as it must be
// while this node serves as the leader. The node that asks may have acknowledged
// one before it restarted, and is counted among those that hold it.
//
// The table may change between pages. Every key that was there when the first
// was asked for is on one of them all the same, in the state it had then or a
// later one, unless it has gone stale.
func (t *table) page(from pageCursor, room int, pending bool) (out []replicaEntry, next pageCursor, done bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()
	for b := max(from.Bucket, 0); b < tableBuckets; b++ {
		after := ""
		if b == from.Bucket {
			after = from.After
		}
		entries := t.buckets[b]
		keys := make([]string, 0, len(entries))
		size := 0
		for k, e := range entries {
			if e = e.public(pending); k > after && e != nil && !e.stale(now, t.retain) {
				keys = append(keys, k)
				size += entrySize(k)
			}
		}
		if size > room {
			if len(out) > 0 {
				return out, pageCursor{Bucket: b}, false
			}
			// More than a page in one bucket: give it out in order of key.
			slices.Sort(keys)
			for i, k := range keys {
				if room -= entrySize(k); room < 0 && i > 0 {
					return out, pageCursor{Bucket: b, After: keys[i-1]}, false
				}
				out = append(out, entries[k].public(pending).toWire(k, now))
			}
			continue
		}
		room -= size
		for _, k := range keys {
			out = append(out, entries[k].public(pending).toWire(k, now))
		}
	}
	return out, pageCursor{}, true
}

// sample returns up to n entries, picked at random when there are more.
func (t *table) sample(n int) []replicaEntry {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()
	var out []replicaEntry
	first := rand.IntN(tableBuckets)
	for i := range tableBuckets {
		for k, e := range t.buckets[(first+i)%tableBuckets] {
			if e = e.public(false); e == nil || e.stale(now, t.retain) {
				continue
			}
			if len(out) == n {
				return out
			}
			out = append(out, e.toWire(k, now))
		}
	}
	return out
}

// count reports the number of live locks (used by tests and diagnostics).
func (t *table) count() int {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.nowFn()
	n := 0
	for _, entries := range t.buckets {
		for _, e := range entries {
			if !e.expired(now) {
				n++
			}
		}
	}
	return n
}

// reap clears expired grants and GCs tombstones so the map does not grow
// without bound. Called by the pool on the cluster's gossip event; expiry
// itself is also checked lazily on every read, so reaping is memory hygiene,
// not correctness. Tombstones are kept until any grant they killed is expired
// everywhere (see replicaEntry.AgeMs).
func (t *table) reap() {
	for _, entries := range t.buckets {
		t.mu.Lock() // for each bucket anew, so as not to hold up a big table's users
		now := t.nowFn()
		for k, e := range entries {
			switch {
			case !e.stale(now, t.retain):
			case e.unconfirmed:
				dropUnconfirmed(entries, k, e)
			default:
				delete(entries, k)
			}
		}
		t.mu.Unlock()
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.nowFn()
	for id, at := range t.finished {
		if now.Sub(at) > finishedFor {
			delete(t.finished, id)
		}
	}
	for id, at := range t.cancelled {
		if now.Sub(at) > t.retain {
			delete(t.cancelled, id)
		}
	}
}
