package leader

import (
	"maps"
	"slices"
	"time"

	"github.com/paularlott/gossip"
)

// This file holds the rules of the election with no network, locks or real
// clock in them, so they can be tested exhaustively (see model_test.go). They
// follow PaxosLease: a leader is a node holding unexpired votes from a
// majority, and a vote is a promise, kept in memory only, not to vote for
// anybody else until it expires.
//
// Three facts make two leaders at once impossible while the majorities
// overlap:
//
//   - a voter's promise outlives the lease it backs: the candidate counts the
//     lease from before it asked and gives up a margin for clocks that run at
//     different rates (see newLease);
//   - a voter that has restarted has forgotten its promises, so it votes for
//     nobody until any it may have made have expired (voter.start), and one that
//     joins the voters waits as long, for promises made by whoever it replaces;
//   - a leader checks its lease at the moment it is asked (lease.valid), so
//     one that was paused or suspended does not go on believing in it.

// instant is one reading of both clocks. The monotonic one measures; the wall
// clock is only consulted to notice time the monotonic one missed, because it
// may stop while the machine is suspended.
type instant struct {
	mono time.Duration
	wall time.Time
}

var clockBase = time.Now()

func systemClock() instant {
	now := time.Now()
	return instant{mono: now.Sub(clockBase), wall: now.Round(0)}
}

// since returns the time elapsed from start by whichever clock says more.
func (i instant) since(start instant) time.Duration {
	return max(i.mono-start.mono, i.wall.Sub(start.wall))
}

// lease is a leader's right to lead, bounded in time.
type lease struct {
	start instant
	dur   time.Duration
}

// leaseMargin is the fraction (one in leaseMargin) of a granted vote that the
// candidate does not use, which covers clocks running up to about 10% apart.
const leaseMargin = 10

// newLease is the lease a candidate holds from votes lasting granted, asked
// for at start. It runs from before the request was sent, so it ends before
// the votes do however long the replies took.
func newLease(start instant, granted time.Duration) lease {
	return lease{start: start, dur: granted - granted/leaseMargin}
}

func (l lease) remaining(now instant) time.Duration {
	return l.dur - now.since(l.start)
}

func (l lease) valid(now instant) bool {
	return l.dur > 0 && l.remaining(now) > 0
}

// voteReply is a voter's answer to a vote request.
type voteReply struct {
	Granted bool `msgpack:"g" json:"g"`

	// Promised is the highest term the voter has voted for or heard a leader
	// at. A candidate has to go above it. It is one more when the term asked for
	// is another's or was given up: a leader at that very term would otherwise not
	// notice that it will never have this vote.
	Promised uint64 `msgpack:"p" json:"p"`

	// Quorum is how many votes the voter itself thinks an election takes.
	Quorum int `msgpack:"q" json:"q"`

	// Lease is how long the vote lasts from when it was given.
	Lease time.Duration `msgpack:"l,omitempty" json:"l,omitempty"`

	// Wait is, on a refusal, how long until the voter could say yes. It only
	// helps the candidate choose when to try again.
	Wait time.Duration `msgpack:"w,omitempty" json:"w,omitempty"`

	// Rival tells the candidate that another process with its node ID is, or was
	// a moment ago, running as well.
	Rival bool `msgpack:"r,omitempty" json:"r,omitempty"`

	// NotReady says that the voter is in its wait after a start, for Wait from now: it
	// has no vote to give, as an earlier life may have given that to another. When Lease
	// is set it has promised a leader, who asked for a renewal, all the same to vote for
	// nobody else for that long.
	NotReady bool `msgpack:"n,omitempty" json:"n,omitempty"`
}

// process is one run of a node. Votes are for a process rather than a node: a
// second one with the same ID, be it a restarted node or a mistake, is another
// candidate, and does not share the first one's votes.
type process struct {
	id          gossip.NodeID
	incarnation uint64 // see gossip.Cluster.Incarnation; only compared for equality
}

// sightings notices nodes that run twice at the same time.
type sightings map[gossip.NodeID]sighting

type sighting struct {
	incarnation uint64
	at          time.Duration
}

// add records having heard from p, and reports whether another process with its
// ID was heard within the last lease.
func (s sightings) add(p process, now, lease time.Duration) (rival bool) {
	if len(s) >= 64 { // IDs may be new ones each time a node starts
		maps.DeleteFunc(s, func(_ gossip.NodeID, l sighting) bool { return now-l.at >= lease })
	}
	last, ok := s[p.id]
	s[p.id] = sighting{p.incarnation, now}
	return ok && last.incarnation != p.incarnation && now-last.at < lease
}

// voter is one node's vote. Times are the voter's own monotonic clock.
type voter struct {
	started bool
	readyAt time.Duration // no votes before this: an earlier life may have promised one

	promised uint64  // highest term voted for or heard
	owner    process // the only one that may be given a vote at promised

	holder   process       // the one the current vote was given to
	heldTerm uint64        // term it was given at
	expiry   time.Duration // when it lapses
}

// start opens the voter once a vote given before now by somebody else in its
// place must have expired: an earlier process with this node's ID, or a node that
// this one replaces among those that may vote.
func (v *voter) start(now, lease time.Duration) {
	v.started = true
	v.readyAt = now + lease
}

// consider answers a request for a vote at term, lasting lease. With pre set it
// only says whether some term would be granted and changes nothing. A refusal
// never changes anything either.
func (v *voter) consider(now time.Duration, from process, term uint64, lease time.Duration, pre bool) voteReply {
	refuse := func(wait time.Duration) voteReply {
		return voteReply{Promised: v.promised, Wait: wait}
	}
	switch {
	case !v.started:
		return voteReply{NotReady: true, Promised: v.promised, Wait: lease}
	case now < v.readyAt:
		return voteReply{NotReady: true, Promised: v.promised, Wait: v.readyAt - now}
	case v.holder != (process{}) && v.holder != from && now < v.expiry:
		return refuse(v.expiry - now)
	case pre:
		return voteReply{Granted: true, Promised: v.promised, Lease: lease}
	case term < v.promised:
		return refuse(0)
	case term == v.promised && v.owner != from:
		return voteReply{Promised: v.promised + 1}
	}
	v.promised, v.owner = term, from
	v.holder, v.heldTerm, v.expiry = from, term, now+lease
	return voteReply{Granted: true, Promised: term, Lease: lease}
}

// standBy is the answer to a leader's request for a renewal by a voter that is not ready.
// The leader does not get a vote, but nobody else gets one either for as long as one
// would last. refusal is what consider had to say.
func (v *voter) standBy(now time.Duration, from process, term uint64, lease time.Duration, refusal voteReply) voteReply {
	switch {
	case v.holder != (process{}) && v.holder != from && now < v.expiry:
		return refusal
	case term < v.promised:
		return refusal
	case term == v.promised && v.owner != from:
		refusal.Promised = v.promised + 1
		return refusal
	}
	v.promised, v.owner = term, from
	v.holder, v.heldTerm, v.expiry = from, term, now+lease
	return voteReply{NotReady: true, Promised: term, Lease: lease, Wait: refusal.Wait}
}

// heard records that from leads at term. It does not touch the current vote:
// that is a promise to somebody else, and stands until it expires.
func (v *voter) heard(from process, term uint64) {
	if term > v.promised {
		v.promised, v.owner = term, from
	}
}

// release gives back the vote from holds at term or below: from has stopped
// using it. The term is spent, so that a request overtaken by its own release
// is not granted afterwards. Reports whether a vote was freed.
func (v *voter) release(from process, term uint64) bool {
	if term > v.promised || (term == v.promised && v.owner == from) {
		v.promised, v.owner = term, process{}
	}
	if v.holder != from || v.heldTerm > term {
		return false
	}
	v.holder, v.heldTerm, v.expiry = process{}, 0, 0
	return true
}

// released is the last process heard to have given up leading, and up to which term.
//
// Terms are taken from the clock, so two nodes may ask for the same one. At most one
// of them wins it, since a voter gives a term to one candidate only, but the other
// gives it up, after it has asked in vain, while the winner leads at it. So what is
// given up is the term of a process, never the term as such.
type released struct {
	by   process
	term uint64
}

func (r *released) add(by process, term uint64) {
	if r.by == by {
		term = max(term, r.term)
	}
	*r = released{by, term}
}

func (r released) covers(p process, term uint64) bool { return r.by == p && term <= r.term }

// followed is what a node knows of the leader: the last one, at which term, and when
// that sent the newest message accepted from it.
type followed struct {
	leader   process
	term     uint64
	sent     time.Time
	released released
}

// accepts reports whether a message that from leads at term, sent then, is news: from
// a later leader, or a later one from the same.
func (f followed) accepts(from process, term uint64, sent time.Time) bool {
	switch {
	case f.released.covers(from, term):
		return false // still on its way when it was given up
	case term == f.term:
		return from == f.leader && sent.After(f.sent)
	default:
		return term > f.term
	}
}

// newcomers are the nodes that have joined while this one leads and have not been able to
// vote yet. A leader renews its lease without them (ballot.excuse), as if they joined once
// they can vote. Otherwise one that leads alone, or with just enough votes, would lose its
// lease to every node that joins.
//
// A node is one only as long as it cannot have voted for somebody else. An answer that it
// is not ready also says for how long it will not, and it has to be heard again before that
// is over: it may have voted and restarted since. From then on it counts like any other, and
// so does every node that was there when this one was elected. Restarting does not help it.
type newcomers struct {
	counted map[gossip.NodeID]bool
	waiting map[gossip.NodeID]time.Duration // until when it cannot vote
}

// observe takes note of the nodes in sight.
func (c *newcomers) observe(ids []gossip.NodeID, leading bool, now, lease time.Duration, known func(gossip.NodeID) bool) {
	if c.counted == nil {
		c.counted = make(map[gossip.NodeID]bool)
	}
	was := c.waiting
	c.waiting = make(map[gossip.NodeID]time.Duration)
	for _, id := range ids {
		switch until, ok := was[id]; {
		case c.counted[id]:
		case !leading || (ok && now >= until):
			c.counted[id] = true
		case ok:
			c.waiting[id] = until
		default:
			c.waiting[id] = now + lease - lease/leaseMargin
		}
	}
	maps.DeleteFunc(c.counted, func(id gossip.NodeID, _ bool) bool { return !known(id) })
}

// answered takes the answer of id to the leader's request sent at asked, and reports
// whether it can do without that vote. One not in sight before is so from now on: it has
// just joined, or is suspected.
func (c *newcomers) answered(id gossip.NodeID, r voteReply, asked, now, lease time.Duration) bool {
	if c.counted[id] {
		return false
	}
	until, ok := c.waiting[id]
	if !ok {
		until = asked + lease - lease/leaseMargin
	}
	if !r.NotReady || now >= until {
		delete(c.waiting, id)
		c.counted[id] = true
		return false
	}
	bound := max(r.Wait, r.Lease) // restarting makes it longer
	c.waiting[id] = max(until, asked+bound-bound/leaseMargin)
	return r.Lease > 0
}

func (c *newcomers) list() []gossip.NodeID { return slices.Collect(maps.Keys(c.waiting)) }

// nextTerm picks a term above everything known. Seeding it from the clock
// keeps terms rising when every node has restarted and forgotten the old ones,
// provided the nodes' clocks agree to within LeaderTimeout, which is how long
// a restarted node waits before it votes.
func nextTerm(known uint64, wall time.Time) uint64 {
	return max(known+1, uint64(max(wall.UnixMilli(), 0)))
}

// ballot collects the answers to one round of requests.
type ballot struct {
	own     int // votes this candidate thinks it needs
	pending int // requests not answered yet

	granted, refused []int // quorums reported by those who said yes and no
	waits            []time.Duration
	lease            time.Duration // shortest vote granted
	promised         uint64        // highest term reported
}

func newBallot(own, asked int) *ballot {
	return &ballot{own: max(own, 1), pending: asked}
}

func (b *ballot) add(r voteReply) {
	b.pending--
	b.promised = max(b.promised, r.Promised)
	if !r.Granted {
		b.refused = append(b.refused, r.Quorum)
		b.waits = append(b.waits, r.Wait)
		return
	}
	b.granted = append(b.granted, r.Quorum)
	if b.lease == 0 || r.Lease < b.lease {
		b.lease = r.Lease
	}
}

// excuse records the answer of a newcomer that stands by for the leader (voter.standBy).
// It counts neither as a voter nor in the number of votes needed, which is own without it.
//
// The votes are then a majority of the others. Those that have neither voted for the
// leader nor stand by for it are less than half of them, too few to elect anybody while
// the lease lasts. Votes given before that are the reason why it has to be a newcomer,
// one that cannot have voted yet as far as the leader knows: see newcomers.
func (b *ballot) excuse(r voteReply, own int) {
	b.pending--
	b.own = max(own, 1)
	b.promised = max(b.promised, r.Promised)
	if b.lease == 0 || r.Lease < b.lease {
		b.lease = r.Lease
	}
}

// miss records a request that failed.
func (b *ballot) miss() { b.pending-- }

func (b *ballot) won() bool { return votesSuffice(b.own, b.granted, b.refused) }

// lost reports that no outstanding answer can win the round.
func (b *ballot) lost() bool {
	return len(b.granted)+b.pending < b.own || (b.pending == 0 && !b.won())
}

// wait is how long until enough of the nodes that refused could agree, or zero
// when that is not known.
func (b *ballot) wait() time.Duration {
	need := b.own - len(b.granted)
	if need <= 0 || need > len(b.waits) {
		return 0
	}
	slices.Sort(b.waits)
	return b.waits[need-1]
}

// votesSuffice decides an election from the quorum each voter reported.
//
// The candidate's own figure is not enough on its own: one that has just
// restarted may believe in a smaller cluster than its voters do. So the votes
// must also be a majority in the eyes of those who gave them: k is the largest
// number of voters who all think that k votes (or fewer) will do, and k must
// reach the candidate's own figure.
//
// Voters who want more than k are ignored rather than given a veto, since one
// node with a stale high baseline must not block every election. But when at
// least as many answers, yes or no, want more than k as agree on k, it is the
// k that are more likely to be behind: without this a candidate that believes
// it is alone would win on its own vote whatever the others told it.
func votesSuffice(own int, granted, refused []int) bool {
	q := slices.Clone(granted)
	slices.Sort(q)
	k := 0
	for i, need := range q {
		if need <= i+1 {
			k = i + 1
		}
	}
	if k < max(own, 1) {
		return false
	}
	more := len(granted) - k
	for _, need := range refused {
		if need > k {
			more++
		}
	}
	return more < k
}
