package lock

import (
	"errors"
	"sync"
	"time"
)

// Reason strings sent over the wire when the leader refuses a request.
const (
	reasonNotLeader   = "not leader"
	reasonRecovering  = "recovering state"
	reasonWriteQuorum = "write not durable"
	reasonCancelled   = "acquisition is over"
)

var (
	// ErrLockNotAcquired means the key is currently held, by another node or by
	// another call on this one.
	ErrLockNotAcquired = errors.New("lock: not acquired")

	// ErrTTLOutOfRange means the requested TTL falls outside [MinTTL, MaxTTL].
	ErrTTLOutOfRange = errors.New("lock: TTL out of range")

	// ErrNoLeader means no leader is currently available to serve the request.
	// This is transient: blocking Acquire retries through it.
	ErrNoLeader = errors.New("lock: no leader available")

	// ErrWarmingUp means a newly elected leader is still collecting the locks
	// issued by its predecessor. Also transient.
	ErrWarmingUp = errors.New("lock: leader warming up")

	// ErrPoolClosed means the pool has been shut down.
	ErrPoolClosed = errors.New("lock: pool closed")

	// ErrWriteQuorum means a mutation could not be made durable on the
	// required number of replicas, and must not be relied on.
	// Transient: a blocking Acquire retries through it.
	ErrWriteQuorum = errors.New("lock: write not durable")
)

// Lock is a held distributed lock.
//
// Callers should Release when done. TTL expiry is the safety net if the holder
// crashes, so a lock is never held indefinitely.
type Lock struct {
	key       string
	token     Token
	acquireID uint64

	mu    sync.Mutex
	pool  *Pool // nil once released
	until time.Time

	// margin is what ValidUntil gives up of the time until then.
	margin time.Duration
}

// clockMargin is the part of a lock's time, one in so many, that its holder gives
// up for a clock that runs slower than the leader's.
const clockMargin = 10

// Release gives up the lock. Safe to call more than once; once it has succeeded
// or been refused, later calls are no-ops.
// Also safe on a nil Lock, so `lk, _ := pool.TryAcquire(...); defer lk.Release()`
// cannot panic when the acquire failed.
//
// ErrNoLeader, ErrWarmingUp and ErrWriteQuorum are transient: the release may not
// have lasted yet. It is repeated in the background until it has or the lock has
// expired; calling Release again is for who wants to know. In any case the lock
// must no longer be relied on. Any other error means the leader would not honour
// the release — typically because the lock had already expired and been taken by
// somebody else, in which case this holder was no longer the owner anyway.
func (l *Lock) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	pool, until := l.pool, l.until
	l.pool = nil
	l.mu.Unlock()
	if pool == nil {
		return nil
	}
	err := pool.release(l.key, l.token)
	if isRetryable(err) {
		pool.abandon(l.key, l.acquireID, until)
		l.mu.Lock()
		l.pool = pool
		l.mu.Unlock()
	}
	return err
}

// Extend makes the lock last for at least ttl from now. It never shortens it. ttl
// is required and must be within the pool's configured bounds.
//
// After an error the lock lasts as long as it did before the call.
func (l *Lock) Extend(ttl time.Duration) error {
	if l == nil {
		return ErrLockNotAcquired
	}
	l.mu.Lock()
	pool := l.pool
	l.mu.Unlock()
	if pool == nil {
		return ErrLockNotAcquired
	}
	until := time.Now().Add(ttl)
	if err := pool.extend(l.key, l.token, ttl); err != nil {
		return err
	}
	l.mu.Lock()
	if margin := ttl / clockMargin; until.Add(-margin).After(l.until.Add(-l.margin)) {
		l.until, l.margin = until, margin
	}
	l.mu.Unlock()
	return nil
}

// ValidUntil returns until when the lock can be relied on unless it is extended. The
// time is counted from before the leader was asked, by this process's own clock,
// and is a tenth of the TTL short of it, so the lock is not given to anybody else
// before then for having expired, even if this clock runs up to 10% slower than
// the leader's.
//
// A machine that was suspended must not trust it: that clock may have stood still
// meanwhile. Call Extend after waking up, or fence with Token.
func (l *Lock) ValidUntil() time.Time {
	if l == nil {
		return time.Time{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.until.Add(-l.margin)
}

// Key returns the locked key.
func (l *Lock) Key() string {
	if l == nil {
		return ""
	}
	return l.key
}

// Token returns the fencing token for this acquisition. No other has the same
// one, by this node or any.
//
// Tokens are ordered pairs of (election term, counter) and form a strict total
// order across leaders. Pass this to whatever resource the lock protects and
// have it reject anything carrying a token below the highest it has seen; that
// way a stale holder cannot act even if it still believes it holds the lock.
func (l *Lock) Token() Token {
	if l == nil {
		return Token{}
	}
	return l.token
}
