package lock

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/paularlott/gossip"
)

const (
	// recoveryRetry is how often a recovering leader asks again those who have
	// not answered.
	recoveryRetry = 100 * time.Millisecond

	// A node that is not synced asks the leader for its state as soon as there
	// is a new one, and again when that leader's first push shows that it has
	// opened. Between those it asks after catchUpRetry and then ever less
	// often, up to catchUpMaxRetry.
	catchUpRetry    = 50 * time.Millisecond
	catchUpMaxRetry = time.Second

	// pageTimeout bounds the wait for one page of a node's state.
	pageTimeout = 5 * time.Second

	// statusRetry is how often a recovering leader asks those that have answered
	// whether they know more of the group by now.
	statusRetry = 2 * time.Second

	// A leader that cannot serve yet says why after waitNotice, and again every
	// waitReminder.
	waitNotice   = time.Second
	waitReminder = 30 * time.Second

	// pageTries is how often a page of a node's state is asked for before
	// starting on it again from the beginning.
	pageTries = 3

	// maxPushes is how many pushes to one peer are under way at a time. What
	// comes meanwhile waits and goes together, so that a slow peer, or a great
	// many callers, take neither more connections nor more messages.
	maxPushes = 4

	// gossipDelay is how long changes are collected before they are gossiped.
	gossipDelay = 20 * time.Millisecond

	// gossipBytes is how much is gossiped in one message, by the estimate of
	// entrySize: what a UDP packet takes.
	gossipBytes = 1200

	// sweepEntries bounds what one sweep, or one gossip of changes, sends. The
	// send queue is shared with everything else the cluster has to say.
	sweepEntries = 1000
)

// maxMessageBytes is how much state goes into one message, by the estimate of
// entrySize. That is well below MaxPacketSize, since a text codec may need more
// than the estimate.
func (p *Pool) maxMessageBytes() int {
	const most = 512 << 10
	if limit := p.cluster.MaxPacketSize(); limit > 0 {
		return min(most, limit/8)
	}
	return most
}

// stateQueryConcurrency caps the fan-out of recovery queries so a very large
// group does not open a connection per node at once.
const stateQueryConcurrency = 64

// replicationTargets returns the pool's peers as candidate replica targets,
// drawn from the election's candidate list — group-scoped for a group-scoped
// election, and already event-maintained by the cluster's node tracking, so
// there is nothing to cache here: every mutation is a network round trip,
// making the query cost irrelevant. The local node is excluded — it is
// already one of the W replicas.
func (p *Pool) replicationTargets() []*gossip.Node {
	nodes := p.leadership.Candidates()

	self := p.cluster.LocalNode().ID
	out := make([]*gossip.Node, 0, len(nodes))
	for _, n := range nodes {
		if n == nil || n.ID == self {
			continue
		}
		if n.GetObservedState() != gossip.NodeAlive {
			continue
		}
		out = append(out, n)
	}
	return out
}

// majority returns how many nodes, this one included, make a majority of the
// group while peers others are alive. That is the election's figure, raised when
// more nodes are alive than it has adopted yet; like the election's own quorum
// it is never lowered by what is out of reach.
func (p *Pool) majority(peers int) int {
	return max(p.leadership.WriteQuorum(), (peers+1)/2+1)
}

// writeQuorum returns how many nodes, this one included, must hold a mutation.
func (p *Pool) writeQuorum(peers int) int {
	if w := p.config.WriteReplicas; w > 0 {
		return min(w, max(p.leadership.BaselineSize(), peers+1))
	}
	return p.majority(peers)
}

// replicateBatch makes a set of mutations durable: it pushes the entries to
// peers in parallel and requires all but one (this node) of the write quorum to
// ack within the timeout, retrying once against replacement peers before giving
// up. With fewer peers alive than that it fails at once. More entries than fit
// in one message are made durable a message at a time.
//
// An error does not mean that no replica has the entries.
func (p *Pool) replicateBatch(term uint64, entries []replicaEntry) error {
	for _, part := range splitBySize(entries, p.maxMessageBytes()) {
		if err := p.replicatePart(term, part); err != nil {
			return err
		}
	}
	return nil
}

func (p *Pool) replicatePart(term uint64, entries []replicaEntry) error {
	targets := p.replicationTargets()
	need := p.writeQuorum(len(targets)) - 1
	if need > len(targets) {
		return fmt.Errorf("%w: need %d replica acks, %d peers alive", ErrWriteQuorum, need, len(targets))
	}
	if need == 0 {
		// Nothing to push for durability; still spread best-effort so a
		// later-joining peer can pick the state up.
		p.spread(entries)
		return nil
	}

	rand.Shuffle(len(targets), func(i, j int) { targets[i], targets[j] = targets[j], targets[i] })

	// Push to one more than required when available, so a single failed ack
	// does not cost the round.
	pushTo := min(need+1, len(targets))
	got := p.pushForAcks(term, targets[:pushTo], entries, need)

	// One retry round against replacement peers.
	if rest := targets[pushTo:]; got < need && len(rest) > 0 {
		got += p.pushForAcks(term, rest[:min(pushTo, len(rest))], entries, need-got)
	}
	if got < need {
		return fmt.Errorf("%w: need %d replica acks, got %d", ErrWriteQuorum, need, got)
	}
	p.spread(entries)
	return nil
}

// splitBySize divides entries into messages of about limit bytes.
func splitBySize(entries []replicaEntry, limit int) [][]replicaEntry {
	var out [][]replicaEntry
	start, size := 0, 0
	for i := range entries {
		n := entrySize(entries[i].Key)
		if size+n > limit && i > start {
			out = append(out, entries[start:i])
			start, size = i, 0
		}
		size += n
	}
	if start < len(entries) {
		out = append(out, entries[start:])
	}
	return out
}

// pushForAcks sends the entries to each target in parallel and counts acks until
// there are enough, every target has answered or ReplicationTimeout has passed.
// Pushes not waited for still run to that deadline and are applied by the peer —
// only this node's count misses them — so under-counting is always the
// conservative direction.
func (p *Pool) pushForAcks(term uint64, targets []*gossip.Node, entries []replicaEntry, enough int) int {
	acks := make(chan bool, len(targets))
	until := time.Now().Add(p.config.ReplicationTimeout)
	for _, n := range targets {
		p.push(n, push{term: term, entries: entries, until: until, acks: acks})
	}

	deadline := time.NewTimer(p.config.ReplicationTimeout)
	defer deadline.Stop()
	count := 0
	for range targets {
		select {
		case ok := <-acks:
			if ok {
				count++
			}
			if count >= enough {
				return count
			}
		case <-deadline.C:
			return count
		case <-p.stopCh:
			return count
		}
	}
	return count
}

// push is a set of entries for one peer. acks must have room for its answer.
type push struct {
	term    uint64 // the leader's, as leading gives it
	entries []replicaEntry
	until   time.Time // nobody waits for the ack after this
	acks    chan<- bool
}

type pushQueue struct {
	active  int // pushes under way
	waiting []push
}

// pushQueues has a queue for each peer that is being pushed to.
type pushQueues struct {
	mu     sync.Mutex
	byNode map[gossip.NodeID]*pushQueue
}

func (p *Pool) push(n *gossip.Node, item push) {
	p.pushes.mu.Lock()
	defer p.pushes.mu.Unlock()
	if p.pushes.byNode == nil {
		p.pushes.byNode = make(map[gossip.NodeID]*pushQueue)
	}
	q := p.pushes.byNode[n.ID]
	if q == nil {
		q = &pushQueue{}
		p.pushes.byNode[n.ID] = q
	}
	if q.active >= maxPushes {
		q.waiting = append(q.waiting, item)
		return
	}
	q.active++
	go p.pushWaiting(n, q, []push{item})
}

// pushWaiting sends batch, and then what has come in for the same peer in the
// meantime, until there is nothing left.
func (p *Pool) pushWaiting(n *gossip.Node, q *pushQueue, batch []push) {
	for len(batch) > 0 {
		req := &replicaPush{PoolName: p.config.Name, Figure: p.figures.current()}
		for _, b := range batch {
			req.Entries = append(req.Entries, b.entries...)
		}
		// The last to come waits longest.
		ctx, cancel := context.WithDeadline(context.Background(), batch[len(batch)-1].until)
		var ack replicaAck
		var err error
		for {
			req.Term = p.pushTerm(batch[0].term)
			ack = replicaAck{}
			err = p.cluster.SendToWithResponseContext(ctx, n, lockReplicaPushMsg, req, &ack)
			if err != nil || ack.Applied || p.pushTerm(batch[0].term) <= req.Term {
				break
			}
			// Refused because this leader moved to a higher term meanwhile.
		}
		cancel()
		for _, b := range batch {
			b.acks <- err == nil && ack.Applied
		}

		p.pushes.mu.Lock()
		batch = q.next(p.maxMessageBytes(), time.Now())
		if len(batch) == 0 {
			if q.active--; q.active == 0 {
				delete(p.pushes.byNode, n.ID)
			}
		}
		p.pushes.mu.Unlock()
	}
}

// next takes from the queue what goes into one message: pushes of one term, up
// to limit bytes. Those that nobody waits for any more are dropped; gossip
// spreads what was in them, if it was made durable elsewhere.
func (q *pushQueue) next(limit int, now time.Time) (batch []push) {
	size := 0
	for i, item := range q.waiting {
		if now.After(item.until) {
			item.acks <- false
			continue
		}
		for _, e := range item.entries {
			size += entrySize(e.Key)
		}
		if len(batch) > 0 && (size > limit || item.term != batch[0].term) {
			q.waiting = slices.Clone(q.waiting[i:])
			return batch
		}
		batch = append(batch, item)
	}
	q.waiting = nil
	return batch
}

// spread gossips changes soon, together with others made at about the same time.
// What is too much is left to the sweeps.
func (p *Pool) spread(entries []replicaEntry) {
	p.outboxMu.Lock()
	defer p.outboxMu.Unlock()
	first := len(p.outbox) == 0
	p.outbox = append(p.outbox, entries[:min(len(entries), sweepEntries-len(p.outbox))]...)
	if first && len(p.outbox) > 0 {
		time.AfterFunc(gossipDelay, func() {
			p.outboxMu.Lock()
			out := p.outbox
			p.outbox = nil
			p.outboxMu.Unlock()
			if p.checkClosed() == nil {
				p.gossipEntries(out)
			}
		})
	}
}

// gossipEntries spreads entries to the pool's candidates as fire-and-forget
// direct sends — scoped to the group for a group-scoped election, and to the
// alive nodes for a cluster-wide one. This is recovery-hit-rate insurance,
// never load-bearing: it raises steady-state replication beyond the W write
// replicas so a later recovery merge finds copies even when the original
// replica set has thinned. Lost deliveries are healed by the anti-entropy
// re-gossip.
func (p *Pool) gossipEntries(entries []replicaEntry) {
	peers := p.replicationTargets()
	if len(entries) == 0 || len(peers) == 0 {
		return
	}
	for _, batch := range splitBySize(entries, gossipBytes) {
		p.gossipTo(peers, batch)
	}
}

func (p *Pool) gossipTo(peers []*gossip.Node, batch []replicaEntry) {
	msg := &replicaGossipBroadcast{PoolName: p.config.Name, Entries: batch}
	if err := p.cluster.SendToPeers(peers, lockReplicaGossip, msg); err != nil {
		p.cluster.Logger().WithError(err).Debug("lock: replica gossip send failed")
	}
}

// nodeState is what a node said about itself along with its whole state.
type nodeState struct {
	synced, serving bool
	size, quorum    int
	members         []gossip.NodeID
	unknown         []gossip.NodeID // that may be members
	settled         bool
	instance        uint64
	first, tracks   bool
	seen            []wireSeen
}

var errStateChanged = errors.New("lock: node started again while its state was read")

// queryState asks a node for its replica state, page by page, and merges it into
// the local store, before returning what the node said about it.
//
// The table goes on changing between pages, which is all right for both uses.
// A mutation that the node had acknowledged before the first page was asked for
// is on one of the pages, or a later one of the same key is. A recovering leader
// needs no more: what a replica acknowledges after that is for a leader whose
// term is over, and who will not report it. Nor does a node catching up: the
// mutations it may have forgotten are older than its question, and those that
// come after are pushed to it like to anybody else.
//
// It does take a node that was the same, and as it says, from the first page to
// the last: synced only ever goes from false to true, so every page has to say
// it; and serving has to be at one term, for a leader that lost office in between
// may have missed what its successor did.
func (p *Pool) queryState(n *gossip.Node) (nodeState, error) {
	var st nodeState
	var instance, term uint64
	p.noteFigures()
	req := &stateQueryRequest{PoolName: p.config.Name, Figure: p.figures.current()}
	for first := true; ; first = false {
		resp, err := p.queryPage(n, req)
		if err != nil {
			return st, err
		}
		if first {
			instance, term = resp.Instance, resp.Term
			st = nodeState{synced: true, serving: true, instance: instance, first: true, tracks: true}
		}
		if resp.Instance != instance {
			return st, errStateChanged
		}
		st.synced = st.synced && resp.Synced
		st.serving = st.serving && resp.Serving && resp.Term == term
		st.size, st.quorum = resp.Size, resp.Quorum
		st.members, st.unknown, st.settled = resp.Members, resp.Unknown, resp.Settled
		st.first, st.tracks, st.seen = st.first && resp.First, st.tracks && resp.Tracks, resp.Seen
		p.merge(resp.Entries)
		if !resp.More {
			p.figures.learn(p.figuresKept(), resp.Figures...)
			p.learnRoster(resp)
			return st, nil
		}
		req.From = resp.Next
	}
}

// queryStatus asks a node what it knows of the group now, with none of its state.
func (p *Pool) queryStatus(n *gossip.Node) (st nodeState, err error) {
	resp, err := p.queryPage(n, &stateQueryRequest{PoolName: p.config.Name, Figure: p.figures.current(), From: pageCursor{Bucket: tableBuckets}})
	if err == nil {
		p.figures.learn(p.figuresKept(), resp.Figures...)
		p.learnRoster(resp)
	}
	return nodeState{size: resp.Size, quorum: resp.Quorum, members: resp.Members, unknown: resp.Unknown, settled: resp.Settled,
		instance: resp.Instance, first: resp.First, tracks: resp.Tracks, seen: resp.Seen}, err
}

// learnRoster takes over whom another node knows of. A version that does not keep a
// roster says at least who the members are now.
func (p *Pool) learnRoster(resp stateQueryResponse) {
	p.roster.learn(p.figuresKept(), resp.Seen)
	p.roster.see(resp.Members, resp.Unknown)
}

func (p *Pool) queryPage(n *gossip.Node, req *stateQueryRequest) (resp stateQueryResponse, err error) {
	for range pageTries {
		resp = stateQueryResponse{}
		ctx, cancel := context.WithTimeout(p.ctx, pageTimeout)
		err = p.cluster.SendToWithResponseContext(ctx, n, lockStateQueryMsg, req, &resp)
		cancel()
		if err == nil || p.ctx.Err() != nil {
			break
		}
	}
	return resp, err
}

// answerState is the other side of queryState: one page of this node's state.
func (p *Pool) answerState(from pageCursor) *stateQueryResponse {
	// What is claimed for the page has to hold for it: synced is read before,
	// and leadership checked on both sides, since entries granted by a successor
	// would be missing.
	resp := &stateQueryResponse{Instance: p.instance, Synced: p.synced.Load()}
	term, leading := p.leading()
	serving := leading && p.tbl.servingTerm(term)
	entries, next, done := p.tbl.page(from, p.maxMessageBytes(), serving)
	resp.Entries, resp.Next, resp.More = entries, next, !done
	resp.Serving, resp.Term = serving && p.stillLeading(term), term
	resp.Size = p.group.effective(p.leadership.BaselineSize())
	resp.Quorum = max(p.leadership.WriteQuorum(), resp.Size/2+1)
	resp.Members, resp.Unknown, resp.Settled = p.members()
	resp.Figures = p.figures.list(p.figuresKept())
	resp.First, resp.Tracks = p.first, true
	if p.fixedSize() > 0 {
		resp.Seen = p.roster.list(p.figuresKept(), p.outsider)
	}
	return resp
}

// groupSize remembers the size of the group as others gave it. The election of a
// node that has just started begins with those it sees, which may be a few or
// none, and works its way up; until then this node must not tell anybody, or
// believe itself, that these few are all there are.
type groupSize struct {
	mu    sync.Mutex
	known int // zero when only the election's own figure counts
	own   int // that figure when last looked at
}

// effective returns the larger of the election's figure and the known one. When
// the former falls, because nodes left or an operator said so, the latter falls
// with it.
func (g *groupSize) effective(own int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if own < g.own {
		g.known -= g.own - own
	}
	g.own = own
	return max(own, g.known)
}

func (g *groupSize) learn(known, own int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.known, g.own = known, own
}

// figure is a size that the group has had, and how few nodes may have held a
// mutation that was acknowledged then.
type figure struct {
	size  int
	floor int // zero when nothing is certain
	fixed int // the size that the group was promised to have, zero without a promise
}

// wireFigure is a figure as told to another node.
type wireFigure struct {
	Size  int   `msgpack:"s" json:"s"`
	Floor int   `msgpack:"w" json:"w"`
	Fixed int   `msgpack:"x" json:"x"`
	AgeMs int64 `msgpack:"a" json:"a"` // since it was last in force, rounded down
}

func (f figure) wire(age time.Duration) wireFigure {
	return wireFigure{Size: f.size, Floor: f.floor, Fixed: f.fixed, AgeMs: age.Milliseconds()}
}

// figures remembers those in force at any moment that a lock can still be held
// from. When a node leaves, or an operator lowers the minimum, locks granted
// before that are held by as many nodes as they were, out of as many.
type figures struct {
	mu   sync.Mutex
	now  figure
	past map[figure]time.Time // when last in force

	nowFn func() time.Time // time.Now unless a test has its own
}

func (g *figures) time() time.Time {
	if g.nowFn != nil {
		return g.nowFn()
	}
	return time.Now()
}

// note takes f for what is in force from now on.
func (g *figures) note(f figure) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if f != g.now {
		g.pastLocked(g.now, g.time())
		g.now = f
	}
}

// current returns what is in force now.
func (g *figures) current() wireFigure {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.now.wire(0)
}

func (g *figures) pastLocked(f figure, at time.Time) {
	if f == (figure{}) && g.now == f {
		return // nothing has been noted yet
	}
	if g.past == nil {
		g.past = make(map[figure]time.Time)
	}
	if at.After(g.past[f]) {
		g.past[f] = at
	}
}

// learn takes over what another node knows. One that says nothing may have
// written to as few nodes as it liked.
func (g *figures) learn(keep time.Duration, told ...wireFigure) {
	if len(told) == 0 {
		told = []wireFigure{{}}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.time()
	if g.past == nil {
		g.past = make(map[figure]time.Time)
	}
	for _, w := range told {
		age := time.Duration(min(max(w.AgeMs, 0), keep.Milliseconds()+1)) * time.Millisecond
		f := figure{size: w.Size, floor: max(w.Floor, 0), fixed: max(w.Fixed, 0)}
		if at := now.Add(-age); at.After(g.past[f]) {
			g.past[f] = at
		}
	}
}

// list returns those that were in force within the time keep, up to now.
func (g *figures) list(keep time.Duration) []wireFigure {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.time()
	out := []wireFigure{g.now.wire(0)}
	for f, at := range g.past {
		age := now.Sub(at)
		if age > keep {
			delete(g.past, f)
			continue
		}
		out = append(out, f.wire(age))
	}
	return out
}

// bounds returns the largest size and the lowest floor among them, and the promised
// size if they agree on it, or else zero.
func bounds(all []wireFigure) (largest, floor, fixed int) {
	for i, w := range all {
		largest = max(largest, w.Size)
		if i == 0 {
			floor, fixed = w.Floor, w.Fixed
		}
		floor = min(floor, w.Floor)
		if w.Fixed != fixed {
			fixed = 0
		}
	}
	return largest, floor, fixed
}

// figuresKept is for how long a figure counts: until every lock from when it was in
// force has expired, on a clock that need not run quite like the others.
func (p *Pool) figuresKept() time.Duration { return p.config.MaxTTL + p.config.MaxTTL/10 }

// noteFigures looks at how large the group is. Every node counts that this one
// knows to belong to it, not only those that the election has adopted, which it does
// after a while; and also those in extra, which are about to become synced by this
// node's word.
func (p *Pool) noteFigures(extra ...gossip.NodeID) {
	ids := map[gossip.NodeID]bool{p.cluster.LocalNode().ID: true}
	for _, n := range p.replicationTargets() {
		ids[n.ID] = true
	}
	members, unknown, _ := p.members()
	for _, id := range append(members[:len(members):len(members)], extra...) {
		ids[id] = true
	}
	p.roster.look(slices.Collect(maps.Keys(ids)), unknown)
	p.figures.note(figure{
		size:  max(len(ids), p.group.effective(p.leadership.BaselineSize())),
		floor: p.writeFloor(),
		fixed: p.fixedSize(),
	})
}

// writeFloor returns how many nodes hold every mutation that this node
// acknowledges, whatever it knows of the group at the time, or zero if that is not
// certain. WriteReplicas is capped to what the node sees, so it is not.
func (p *Pool) writeFloor() int {
	if m, ok := p.leadership.(FixedGroup); ok && p.config.WriteReplicas == 0 {
		return max(m.MinClusterSize(), 0)
	}
	return 0
}

func (p *Pool) fixedSize() int {
	if m, ok := p.leadership.(FixedGroup); ok {
		return max(m.ExpectedClusterSize(), 0)
	}
	return 0
}

// catchUp takes the full state from the serving leader. Until a node has done
// that it may have forgotten mutations it acknowledged before it restarted, and
// does not count as synced. Only a serving leader will do: any other node may
// itself be missing some.
func (p *Pool) catchUp() {
	retry := catchUpRetry
	for !p.synced.Load() {
		if n, err := p.leaderNode(); err == nil {
			if st, err := p.queryState(n); err == nil && st.serving {
				p.group.learn(st.size, p.leadership.BaselineSize())
				p.synced.Store(true)
				return
			}
		}
		select {
		case <-p.catchUpNow:
			retry = catchUpRetry
		case <-time.After(retry):
			retry = min(2*retry, catchUpMaxRetry)
		case <-p.stopCh:
			return
		}
	}
}

// regossipAll sends the table to every peer — the sweep used by rare,
// high-signal triggers (membership events) — or a random part of a big one.
func (p *Pool) regossipAll() {
	p.gossipEntries(p.tbl.sample(sweepEntries))
}

// regossip is the anti-entropy sweep: a random part of the table, in
// payload-sized batches. A fire-and-forget gossip delivery that was lost is
// healed on a later tick, and steady-state replication rises towards the whole
// candidate set over time.
func (p *Pool) regossip() {
	peers := p.replicationTargets()
	if len(peers) == 0 {
		return
	}
	entries := p.tbl.sample(sweepEntries)
	if len(entries) == 0 {
		return
	}
	batches := splitBySize(entries, gossipBytes)
	if len(batches) == 1 {
		// The whole table fits one payload: sweep every peer, so small groups
		// fully reconcile each tick.
		p.gossipTo(peers, batches[0])
		return
	}
	// Large table: one random peer per batch per tick, so traffic spreads and
	// every peer converges over successive ticks.
	for _, batch := range batches {
		p.gossipTo([]*gossip.Node{peers[rand.IntN(len(peers))]}, batch)
	}
}

// hurryCatchUp makes a node that is not synced yet ask the leader now.
func (p *Pool) hurryCatchUp() {
	if p.synced.Load() {
		return
	}
	select {
	case p.catchUpNow <- struct{}{}:
	default:
	}
}

func (p *Pool) members() (ids, unknown []gossip.NodeID, settled bool) {
	if m, ok := p.leadership.(Membership); ok {
		return m.Members()
	}
	return nil, nil, false
}

// recovery counts the answers of a leader's recovery. The size of the group and
// what makes a majority of it are the largest figures that this node or any that
// answered gave, see groupSize.
type recovery struct {
	size       int
	majority   int
	ownFigure  int  // the majority by this node's figures alone
	answered   int  // nodes heard from, the leader included
	synced     int  // of those, the ones that are synced
	settled    bool // one of these takes the members it knows for the whole group
	unanswered int  // alive nodes not heard from yet
	missing    int  // members known to any that answered, alive or not, not heard from
	unknown    int  // others that one that answered has heard of, and cannot tell whether they are members
	timedOut   bool // the wait is over, see maxWait

	largest int // the most nodes there can have been since a lock was granted that may still be held
	floor   int // the fewest that hold any mutation acknowledged since then; zero if not certain
	fixed   int // the size that the group was promised to have all that time; zero without a promise

	tracked     bool // all that answered keep a roster
	old         int  // nodes known of since then, but for those that have answered and run for the first time
	oldSynced   int  // of those, the synced ones that have answered
	firstSynced int  // synced ones that have answered and run for the first time
}

// count sets tracked and what follows it from the answers and from the IDs of all that were
// or may have been members since a lock was granted that may still be held.
func (r *recovery) count(answered map[gossip.NodeID]nodeState, seen []wireSeen) {
	ids := make(map[gossip.NodeID]bool, len(seen))
	for _, s := range seen {
		ids[s.ID] = true
	}
	r.tracked, r.oldSynced, r.firstSynced = true, 0, 0
	for id, st := range answered {
		r.tracked = r.tracked && st.tracks
		switch {
		case st.first:
			delete(ids, id)
			if st.synced {
				r.firstSynced++
			}
		default:
			ids[id] = true
			if st.synced {
				r.oldSynced++
			}
		}
	}
	r.old = len(ids)
}

// replaced reports whether the group is a fixed one, but for nodes that are here for the
// first time, and enough of the others are synced to know every lock. See known.
func (r recovery) replaced() bool {
	if !r.tracked || r.fixed == 0 || r.floor == 0 || r.old > r.fixed {
		return false
	}
	// A synced node may be taken for one of the group though it runs for the first time, as
	// they all do before any has restarted, for as long as there is room for it.
	members := min(r.firstSynced, r.fixed-r.old)
	return r.oldSynced+members > max(r.fixed-r.floor, 0)
}

// bound sets largest, floor and fixed, from the figures known and from who has been heard
// of by now.
func (r *recovery) bound(all []wireFigure) {
	r.largest, r.floor, r.fixed = bounds(all)
	r.largest = max(r.largest, r.size, r.answered+r.missing)
}

// enough returns how many synced nodes leave none out that knows of a lock. That is a
// majority, or fewer in a group that is known to be fixed, see known.
func (r recovery) enough() int {
	if r.fixed > 0 && r.floor > 0 && r.largest <= r.fixed {
		return min(r.majority, max(r.fixed-r.floor, 0)+1)
	}
	return r.majority
}

// known reports whether the leader knows of every lock that was acknowledged and
// that any node still remembers:
//
//   - A majority of synced nodes has answered. Each acknowledged mutation is held
//     by a majority too (with the default WriteReplicas) and the two share a
//     node, which has not forgotten it.
//   - More synced nodes have than can be without any one mutation, in a group that
//     is fixed. At least floor nodes were given it, out of fixed, which leaves
//     fixed - floor that were not. Of the nodes that were given it, those that
//     have forgotten it since are not synced, or have become so again by taking it
//     from a leader. So have those that joined later. One that was becoming synced at
//     that very moment is among the fixed - floor. With four nodes of which three
//     are needed, two synced ones are enough: any mutation is missing on one at most.
//     Nobody can work out for himself that a group is fixed: a node may have joined
//     others while these here were cut off, and be one of those given the mutation.
//     So it takes the operator's word, and no sign that it does not hold.
//   - The same without those that run for the first time under their ID and have
//     answered, as a blank node does that takes the place of a lost one. Such a node has
//     every mutation that it was ever given, synced or not. If it has not been given
//     one, then all of the floor nodes that were are among the others, and of these
//     there are no more than fixed. If it is synced it may be counted as one of the
//     group instead, but then in both numbers: it may have become synced before the
//     mutation, and the node it replaces may not be gone but cut off, and be one of the
//     floor. The others are counted by ID, with all that anybody
//     here has known in that time, and those that have started again are among them.
//   - Every node that is there has, a majority of the group, and none of them is
//     synced. This is a cluster started from nothing. A majority has forgotten,
//     so nothing can be missed that was not lost already.
//   - Every node of the group has. What none of them has is gone. It takes one
//     that is synced, and has not met anybody new for a while, to say who belongs
//     to the group; and nobody may know of another. A number will not do: that
//     as many have answered as there should be does not mean that it was those.
//     In a group that is young or takes in a node, or after that, the one that is
//     missing may be the last to have a lock.
func (r recovery) known() bool {
	switch {
	case r.answered >= r.majority && (r.synced >= r.enough() || r.replaced()):
		return true
	case r.unanswered > 0 || r.answered < r.majority:
		return false
	case r.synced == 0:
		return true
	default:
		return r.settled && r.missing == 0 && r.unknown == 0 && r.answered >= r.size
	}
}

// complete reports whether the leader may serve: it knows every lock, or has
// waited for maxWait and heard from a majority of any nodes. In that case the
// majority is this node's own figure, the one it was elected by, so that a node
// with an outdated idea of the group cannot keep it from serving for ever.
func (r recovery) complete() bool {
	return r.known() || (r.timedOut && r.answered >= r.ownFigure)
}

// maxWait is how long a leader waits when it cannot know every lock, and whether
// that is long enough for all of them to have expired: they were granted, or
// extended, before it was elected, and for no more than MaxTTL. The tenth is for
// clocks that do not run alike, like the one that the election allows for.
func (c *Config) maxWait() (d time.Duration, safe bool) {
	d = c.MaxTTL + c.MaxTTL/10
	if c.RecoveryTimeout > 0 && c.RecoveryTimeout < d {
		return c.RecoveryTimeout, false
	}
	return d, true
}

// describeNodes names nodes for a log.
func (p *Pool) describeNodes(ids []gossip.NodeID) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		s := id.String()
		if n := p.cluster.GetNode(id); n != nil {
			s += " (" + n.AdvertisedAddr() + ", " + n.GetObservedState().String() + ")"
		}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

// recoverState runs on a newly elected leader: it collects the replica view of
// its peers, asking again those who do not answer, and opens the table for
// service once recovery.complete says so. Without a majority it never does.
// Answers that arrive after opening are still merged — token ordering makes late
// entries safe.
func (p *Pool) recoverState(term uint64) {
	type answer struct {
		id     gossip.NodeID
		ok     bool
		status bool // without the state
		nodeState
	}
	answers := make(chan answer, stateQueryConcurrency)
	asking := make(map[gossip.NodeID]bool)
	answered := make(map[gossip.NodeID]nodeState)
	self := p.cluster.LocalNode().ID

	again := time.NewTicker(recoveryRetry)
	defer again.Stop()
	started := time.Now()
	maxWait, safe := p.config.maxWait()
	timeout := time.NewTimer(maxWait)
	defer timeout.Stop()
	timedOut := false
	nextNotice := waitNotice
	lastStatus := started

	for p.stillLeading(term) {
		own := nodeState{synced: p.synced.Load(), size: p.group.effective(p.leadership.BaselineSize()), first: p.first, tracks: true}
		own.members, own.unknown, own.settled = p.members()
		answered[self] = own
		targets := p.replicationTargets()
		figure := p.majority(len(targets))
		r := recovery{
			majority:  figure,
			ownFigure: figure,
			answered:  len(answered),
			timedOut:  timedOut,
		}
		missing := make(map[gossip.NodeID]bool)
		unknown := make(map[gossip.NodeID]bool)
		var forgot []gossip.NodeID
		for id, st := range answered {
			if st.synced {
				r.synced++
				r.settled = r.settled || st.settled
			} else {
				forgot = append(forgot, id)
			}
			for _, m := range st.members {
				if _, ok := answered[m]; !ok {
					missing[m] = true
				}
			}
			for _, m := range st.unknown {
				if _, ok := answered[m]; !ok {
					unknown[m] = true
				}
			}
			r.size = max(r.size, st.size)
			r.majority = max(r.majority, st.quorum, st.size/2+1)
		}
		askStatus := time.Since(lastStatus) >= statusRetry
		if askStatus {
			lastStatus = time.Now()
		}
		for _, n := range targets {
			if st, ok := answered[n.ID]; ok {
				if askStatus && ((st.synced && !st.settled) || len(st.unknown) > 0) && !asking[n.ID] && len(asking) < stateQueryConcurrency {
					asking[n.ID] = true
					go func() {
						st, err := p.queryStatus(n)
						answers <- answer{n.ID, err == nil, true, st}
					}()
				}
				continue
			}
			r.unanswered++
			missing[n.ID] = true
			if asking[n.ID] || len(asking) >= stateQueryConcurrency {
				continue
			}
			asking[n.ID] = true
			go func() {
				st, err := p.queryState(n)
				answers <- answer{n.ID, err == nil, false, st} // never blocks: one slot for each being asked
			}()
		}
		r.missing, r.unknown = len(missing), len(unknown)
		p.noteFigures()
		r.bound(p.figures.list(p.figuresKept()))
		r.count(answered, p.roster.list(p.figuresKept(), p.outsider))
		waited := time.Since(started).Round(time.Millisecond)
		if r.complete() {
			log := p.cluster.Logger().With("pool", p.config.Name).With("waited", waited.String())
			switch {
			case r.known():
				p.group.learn(r.size, p.leadership.BaselineSize())
				if waited >= waitNotice {
					log.Info("lock: serving, the nodes needed have answered")
				}
			case safe:
				p.group.learn(0, p.leadership.BaselineSize())
				log.Info("lock: serving, every lock granted before has expired")
			default:
				p.group.learn(0, p.leadership.BaselineSize())
				log.Warn("lock: serving after RecoveryTimeout without the nodes needed; a lock that only they know of can be granted twice",
					"not_heard_from", p.describeNodes(slices.Collect(maps.Keys(missing))), "restarted", p.describeNodes(forgot))
			}
			p.synced.Store(true)
			p.tbl.open(term)
			p.releaseAlreadyDead(term)
			return
		}
		if waited >= nextNotice {
			nextNotice = waited + waitReminder
			maps.Copy(missing, unknown)
			why := "not enough nodes have answered to know which locks are held"
			if r.answered >= r.ownFigure {
				why = "too many nodes have restarted and forgotten which locks are held; those not heard from may know of more"
			}
			p.cluster.Logger().Warn("lock: this node leads, but no locks can be taken yet: "+why,
				"pool", p.config.Name,
				"not_heard_from", p.describeNodes(slices.Collect(maps.Keys(missing))),
				"restarted", p.describeNodes(forgot),
				"answered", r.answered, "with_full_state", r.synced, "full_state_needed", r.enough(),
				"waited", waited.String(), "waits_at_most_another", max(maxWait-waited, 0).String())
		}

		select {
		case a := <-answers:
			delete(asking, a.id)
			switch was := answered[a.id]; {
			case !a.ok:
			case !a.status:
				answered[a.id] = a.nodeState
			case a.instance == was.instance: // or it has started again, and knows less
				a.synced, a.serving = was.synced, was.serving
				answered[a.id] = a.nodeState
			}
		case <-again.C:
		case <-timeout.C:
			timedOut = true
		case <-p.stopCh:
			return
		}
	}
}
