package lock

import (
	"time"

	"github.com/paularlott/gossip"
)

// Token is a fencing token: an ordered pair of (election term, per-term counter).
// The term is the one its leader was elected at. While that leads without a break the
// election may move to a higher one, which the tokens do not follow.
//
// Ordering is lexicographic — term first, then counter. Because the term comes
// from leader election it is higher for every new leader, and the counter is
// monotonic within a term. That gives a strict total order across leaders. It
// depends on clocks only when so many nodes restart together that no voter
// remembers the last term (see leader.LeaderElection.Term).
//
// The token is also the version key for replica merging, which is why the
// ordering matters beyond fencing: an entry from a later term always dominates
// an entry from an earlier one, so a zombie leader's writes can never displace
// a legitimate successor's.
type Token struct {
	Term    uint64 `msgpack:"t" json:"t"`
	Counter uint64 `msgpack:"c" json:"c"`
}

// After reports whether t is strictly later than other.
func (t Token) After(other Token) bool {
	if t.Term != other.Term {
		return t.Term > other.Term
	}
	return t.Counter > other.Counter
}

// Before reports whether t is strictly earlier than other.
func (t Token) Before(other Token) bool { return other.After(t) }

// Equal reports whether the two tokens are identical.
func (t Token) Equal(other Token) bool {
	return t.Term == other.Term && t.Counter == other.Counter
}

// IsZero reports whether this is the zero token (never issued).
func (t Token) IsZero() bool { return t.Term == 0 && t.Counter == 0 }

// String renders the token as "term.counter".
func (t Token) String() string {
	return itoa(t.Term) + "." + itoa(t.Counter)
}

func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// replicaEntry is one lock-table entry as it travels between nodes — in push
// acks, gossip fan-out, and recovery responses.
//
// An entry is a fact about a mutation: a grant mints a token; a release is the
// same token marked Held=false (a tombstone); an extend is the same token with a
// later version. Receivers merge by token:
//
//  1. Higher token wins (a later term or a later counter dominates).
//  2. Equal token: released beats held (a tombstone kills exactly its grant).
//  3. Equal token, both held: the later version wins. With equal versions too it
//     is the same fact again and changes nothing.
//
// Times are relative to the moment of sending, since nodes' clocks are not
// comparable. Entries take time to arrive, so a copy runs late, never early.
type replicaEntry struct {
	Key string `msgpack:"k" json:"k"`

	// Owner is the node holding the grant, Incarnation the run of it that asked
	// (gossip.Cluster.Incarnation), and AcquireID the call that did. Zero on
	// tombstones.
	Owner       gossip.NodeID `msgpack:"o,omitempty" json:"o,omitempty"`
	Incarnation uint64        `msgpack:"i,omitempty" json:"i,omitempty"`
	AcquireID   uint64        `msgpack:"a,omitempty" json:"a,omitempty"`

	Token Token `msgpack:"t" json:"t"`

	// Version orders the states of one grant: Token itself at first, and a new
	// stamp of the same kind for each extend. It has the term of the leader that
	// extended, so that two leaders' extends are never taken for the same one.
	Version Token `msgpack:"v,omitempty" json:"v,omitempty"`

	// Held is false once the lock has been released (tombstone).
	Held bool `msgpack:"h" json:"h"`

	// RemainingMs is how long the grant still lasts, rounded up, meaningful
	// while Held.
	RemainingMs int64 `msgpack:"e,omitempty" json:"e,omitempty"`

	// AgeMs is how long ago the release was, rounded down, set on tombstones.
	// They are garbage collected at an age of MaxTTL and some grace: a grant
	// lasts at most MaxTTL from when it was made or extended, which was before
	// its release, and the grace is for copies of it that were long under way.
	AgeMs int64 `msgpack:"r,omitempty" json:"r,omitempty"`
}

// entrySize estimates how much of a message an entry takes, for splitting what
// would not fit in one.
func entrySize(key string) int { return len(key) + 100 }

// acquireRequest asks the leader to grant a lock.
type acquireRequest struct {
	PoolName    string        `msgpack:"p" json:"p"`
	Key         string        `msgpack:"k" json:"k"`
	TTL         time.Duration `msgpack:"ttl" json:"ttl"`
	RequesterID gossip.NodeID `msgpack:"rid" json:"rid"`
	Incarnation uint64        `msgpack:"i" json:"i"` // of the requester
	AcquireID   uint64        `msgpack:"a" json:"a"` // the same when the request is repeated
}

// acquireResponse is the leader's verdict on an acquire.
type acquireResponse struct {
	Granted bool   `msgpack:"g" json:"g"`
	Token   Token  `msgpack:"t" json:"t"`
	Reason  string `msgpack:"r,omitempty" json:"r,omitempty"`

	// Unsure means that the lock was granted but could not be confirmed, so that
	// nodes may hold on to it. The requester asks again or cancels.
	Unsure bool `msgpack:"u,omitempty" json:"u,omitempty"`
}

// cancelRequest tells the leader of acquisitions that have been given up, whose
// outcome the requester does not know.
type cancelRequest struct {
	PoolName string       `msgpack:"p" json:"p"`
	Items    []cancelItem `msgpack:"i" json:"i"`
}

type cancelItem struct {
	Key       string `msgpack:"k" json:"k"`
	AcquireID uint64 `msgpack:"a" json:"a"`
}

// cancelResponse confirms that none of them holds its lock, or will.
type cancelResponse struct {
	Reason string `msgpack:"r,omitempty" json:"r,omitempty"`
}

// releaseRequest asks the leader to release a held lock.
type releaseRequest struct {
	PoolName string `msgpack:"p" json:"p"`
	Key      string `msgpack:"k" json:"k"`
	Token    Token  `msgpack:"t" json:"t"`
}

// releaseResponse confirms a release.
type releaseResponse struct {
	Released bool   `msgpack:"r" json:"r"`
	Reason   string `msgpack:"rs,omitempty" json:"rs,omitempty"`
}

// extendRequest asks the leader to refresh a lock's TTL.
type extendRequest struct {
	PoolName string        `msgpack:"p" json:"p"`
	Key      string        `msgpack:"k" json:"k"`
	Token    Token         `msgpack:"t" json:"t"`
	TTL      time.Duration `msgpack:"ttl" json:"ttl"`
}

// extendResponse confirms an extend.
type extendResponse struct {
	Extended bool   `msgpack:"e" json:"e"`
	Reason   string `msgpack:"r,omitempty" json:"r,omitempty"`
}

// queryRequest asks the leader about a key's current state.
type queryRequest struct {
	PoolName string `msgpack:"p" json:"p"`
	Key      string `msgpack:"k" json:"k"`
}

// queryResponse reports a key's current state.
type queryResponse struct {
	Held   bool          `msgpack:"h" json:"h"`
	Owner  gossip.NodeID `msgpack:"o,omitempty" json:"o,omitempty"`
	Token  Token         `msgpack:"t,omitempty" json:"t,omitempty"`
	TTLMs  int64         `msgpack:"ttl,omitempty" json:"ttl,omitempty"`
	Reason string        `msgpack:"r,omitempty" json:"r,omitempty"`
}

// replicaPush carries entries from the leader to a replica and expects an
// ack, making the write durable. Used on the W-write path; batching lets a
// holder's death release all its locks in one round trip.
//
// Term is the term the sender leads at. A replica that knows of a later leader
// refuses the push, so that the sender learns it has been replaced.
type replicaPush struct {
	PoolName string         `msgpack:"p" json:"p"`
	Term     uint64         `msgpack:"t" json:"t"`
	Figure   wireFigure     `msgpack:"g" json:"g"` // the leader's, see figures
	Entries  []replicaEntry `msgpack:"e" json:"e"`
}

// replicaAck confirms a replica applied a pushed entry.
type replicaAck struct {
	Applied bool `msgpack:"a" json:"a"`
}

// replicaGossipBroadcast carries a payload-sized batch of entries as
// fire-and-forget gossip, spreading entries beyond the W replicas so that
// recovery merges find copies even when the original replica set has thinned.
// Never load-bearing for correctness — the anti-entropy re-gossip heals lost
// deliveries.
type replicaGossipBroadcast struct {
	PoolName string         `msgpack:"p" json:"p"`
	Entries  []replicaEntry `msgpack:"e" json:"e"`
}

// stateQueryRequest asks a node for its current replica state, a page at a time.
// Sent by a newly elected leader to every live peer during recovery, and by a
// node that has just started to the leader.
type stateQueryRequest struct {
	PoolName string     `msgpack:"p" json:"p"`
	From     pageCursor `msgpack:"f" json:"f"` // zero for the first page
	Figure   wireFigure `msgpack:"g" json:"g"` // of the one asking, see figures
}

// pageCursor is a position in a table. It means something only to the pool that
// gave it out.
type pageCursor struct {
	Bucket int    `msgpack:"b" json:"b"`
	After  string `msgpack:"a" json:"a"` // the last key had from that bucket
}

// stateQueryResponse is one page of a node's current replica view, including
// tombstones. What is said about the node has to be said on every page to count
// (see Pool.queryState).
type stateQueryResponse struct {
	Entries []replicaEntry `msgpack:"e" json:"e"`

	More bool       `msgpack:"m" json:"m"` // there are more pages, from Next on
	Next pageCursor `msgpack:"n" json:"n"`

	// Instance identifies the pool that answers. One that was started again
	// has forgotten the pages before.
	Instance uint64 `msgpack:"x" json:"x"`

	// Synced means the node still has every mutation it ever acknowledged (see
	// Pool.synced), so its answer counts towards a recovery majority.
	Synced bool `msgpack:"s" json:"s"`

	// Serving means the node was the serving leader when it took the page, at
	// Term.
	Serving bool   `msgpack:"l" json:"l"`
	Term    uint64 `msgpack:"t" json:"t"`

	// Size and Quorum are what the node takes for the size of the group and for
	// a majority of it. The one asking may just have started, and not know.
	Size   int `msgpack:"z" json:"z"`
	Quorum int `msgpack:"q" json:"q"`

	// Figures are what it knows of the size of the group lately, see figures.
	Figures []wireFigure `msgpack:"g" json:"g"`

	// Members are the nodes it knows to belong to the group, alive or not, and
	// Settled whether it takes them for all there are (see Membership).
	Members []gossip.NodeID `msgpack:"b,omitempty" json:"b,omitempty"`
	Settled bool            `msgpack:"d,omitempty" json:"d,omitempty"`
	// Unknown are those that may belong to it as well.
	Unknown []gossip.NodeID `msgpack:"u,omitempty" json:"u,omitempty"`

	// First means that no pool of this name ever ran before under the node's ID, so that
	// this one has forgotten nothing. Seen are the nodes that were or may have been
	// members lately, see roster; Tracks says that the node keeps that. Versions before
	// 0.33 leave all three out.
	First  bool       `msgpack:"y,omitempty" json:"y,omitempty"`
	Seen   []wireSeen `msgpack:"w,omitempty" json:"w,omitempty"`
	Tracks bool       `msgpack:"k,omitempty" json:"k,omitempty"`
}
