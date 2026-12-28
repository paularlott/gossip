package lock

import (
	"math/rand/v2"
	"time"

	"github.com/paularlott/gossip"
)

func (t *table) currentTerm() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.term
}

// tryAcquire is a new acquisition at whatever term the table is at, for tests of
// the table alone.
func (t *table) tryAcquire(key string, owner gossip.NodeID, ttl time.Duration) (replicaEntry, bool, string) {
	return t.acquireAs(key, claim{owner: owner, id: rand.Uint64()}, ttl)
}

func (t *table) acquireAs(key string, c claim, ttl time.Duration) (replicaEntry, bool, string) {
	_, changed, reason := t.acquire(t.currentTerm(), key, c, ttl)
	if reason != "" {
		return replicaEntry{}, false, reason
	}
	return changed[len(changed)-1], true, ""
}

// openForService opens the table at whatever term it is at.
func (t *table) openForService() { t.open(t.currentTerm()) }

// snapshot is the whole table in one page.
func (t *table) snapshot() []replicaEntry {
	entries, _, _ := t.page(pageCursor{}, 1<<40, true)
	return entries
}

// entryCount is the number of entries, tombstones included.
func (t *table) entryCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, entries := range t.buckets {
		n += len(entries)
	}
	return n
}

func (t *table) acquireAt(term uint64, key string, c claim, ttl time.Duration) (Token, string) {
	tok, _, reason := t.acquire(term, key, c, ttl)
	return tok, reason
}
