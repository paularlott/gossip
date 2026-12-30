package leader

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/baseline"
)

// forgetMessage carries an operator assertion that a node is permanently gone.
type forgetMessage struct {
	NodeID gossip.NodeID `msgpack:"nid" json:"nid"`
}

// heartbeatMessage tells everyone who leads. It carries no authority of its
// own: a leader sends it only after a majority has renewed its votes.
type heartbeatMessage struct {
	// LeaderTime orders the heartbeats of one term, so that a late or repeated
	// one does not make a silent leader look alive. It is only ever compared
	// with others from the same leader.
	LeaderTime time.Time `msgpack:"ts" json:"ts"`
	Term       uint64    `msgpack:"term" json:"term"` // Election term/epoch number

	Incarnation uint64 `msgpack:"i" json:"i"` // of the leader
}

type voteKind uint8

const (
	votePre     voteKind = iota // would you vote for me? changes nothing
	voteReal                    // vote for me
	voteRelease                 // I have stopped using your vote
)

// voteRequest is sent directly to each voter. A release expects no answer.
type voteRequest struct {
	Kind voteKind `msgpack:"k" json:"k"`
	Term uint64   `msgpack:"t" json:"t"`

	// Elected marks the renewal of a term already won: for the voter it is a
	// heartbeat as well.
	Elected    bool      `msgpack:"e,omitempty" json:"e,omitempty"`
	LeaderTime time.Time `msgpack:"ts" json:"ts"`

	Incarnation uint64 `msgpack:"i" json:"i"` // of the sender

	// Leads marks a renewal by the leader, also one that moves to a higher term.
	Leads bool `msgpack:"l,omitempty" json:"l,omitempty"`
	// Waiting are the leader's newcomers. The voter leaves them out of the nodes it sees
	// when it says how many votes it takes.
	Waiting []gossip.NodeID `msgpack:"w,omitempty" json:"w,omitempty"`
}

// LeaderElection handles the logic for electing a leader in the cluster
type LeaderElection struct {
	cluster *gossip.Cluster
	config  *Config
	clock   func() instant
	self    process

	// lock guards the fields down to asked. Nothing sends or waits on the
	// network while holding it.
	lock          sync.RWMutex
	leaderID      gossip.NodeID
	leaderRun     uint64    // its incarnation
	leaderTime    time.Time // of the newest heartbeat accepted from leaderID
	lastHeartbeat instant   // when it arrived
	hasLeader     bool
	currentTerm   uint64 // changes only by hearing a leader or by winning
	released      released
	isLeader      bool   // won currentTerm; leads only while lease is valid
	since         uint64 // the term it was elected at, currentTerm or below
	lease         lease
	expiryTimer   *time.Timer // steps down when lease ends
	voter         voter
	mayVote       bool      // whether this node was eligible when last looked at
	heardFrom     sightings // of candidates and leaders
	highest       uint64    // highest term any voter has reported
	asked         uint64    // highest term this node has asked votes for
	newcomers     newcomers
	termStep      time.Duration // for tests: rounds the clock that terms are taken from

	ctx           context.Context
	cancel        context.CancelFunc
	eventHandlers *leaderEventHandlers
	nodeGroup     *gossip.NodeGroup
	stateHandler  gossip.HandlerID
	observing     sync.Mutex // held while the node list is taken into baseline and members
	baseline      *baseline.Tracker
	members       members
	stability     time.Duration       // StabilityPeriod or what is derived for it
	minSize       atomic.Pointer[int] // replaces Config.MinClusterSize once SetClusterSize has run
	startStopMu   sync.Mutex
	wg            sync.WaitGroup
	started       bool
	stopped       bool

	// wake makes the election loop look again at once: the leader has gone.
	wake chan struct{}
	// campaignAt is when to stand for election, zero when not planned. Only
	// the election loop uses it.
	campaignAt time.Duration

	// watchers receive a callback on every leadership mutation — including
	// transitions the four public events do not cover, such as a term
	// advancing while the same node stays leader. Consumers that must react to
	// every change (the lock pool's recovery, for instance) subscribe here
	// instead of polling.
	watchersMu    sync.Mutex
	watchers      []watcherReg
	nextWatcherID uint64
	notifying     bool // a goroutine is calling the watchers
	notifyAgain   bool // and has to go round again
}

// LeadershipWatcherFn is notified with a consistent snapshot whenever the
// local node's leadership state changes. It is invoked after the election's
// lock is released, so it may call back into the election freely — but it runs
// on the goroutine that observed the change (the election loop or an inbound
// message handler), so it must not block: a leader whose loop is held up cannot
// renew its lease.
//
// It is an alias so that implementations satisfy interfaces requiring the
// plain function type.
type LeadershipWatcherFn = func(isLeader bool, term uint64)

// watcherReg pairs a watcher with an identity, since function values cannot be
// compared for removal.
type watcherReg struct {
	id uint64
	fn LeadershipWatcherFn
}

// WatchLeadership registers fn to be called on every leadership change, and
// immediately invokes it with the current state so callers can dispense with a
// separate initial poll. Changes in quick succession may be reported as
// one, with the latest state.
//
// The returned cancel unregisters fn and must be called before the consumer is
// discarded; without it the election retains the consumer for its own lifetime.
func (le *LeaderElection) WatchLeadership(fn LeadershipWatcherFn) (cancel func()) {
	// It joins the others once the state it was given is still the current one,
	// with the list locked: any later change is then reported to it, and this
	// call cannot come after that report with an older state.
	var id uint64
	for registered := false; !registered; {
		is, term := le.leadership()
		fn(is, term)

		le.watchersMu.Lock()
		if nowIs, nowTerm := le.leadership(); nowIs == is && nowTerm == term {
			le.nextWatcherID++
			id = le.nextWatcherID
			le.watchers = append(le.watchers, watcherReg{id: id, fn: fn})
			registered = true
		}
		le.watchersMu.Unlock()
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			le.watchersMu.Lock()
			for i, r := range le.watchers {
				if r.id == id {
					le.watchers = append(le.watchers[:i], le.watchers[i+1:]...)
					break
				}
			}
			le.watchersMu.Unlock()
		})
	}
}

// leadership is the effective state: whether this node leads right now, and the
// term.
func (le *LeaderElection) leadership() (isLeader bool, term uint64) {
	le.lock.RLock()
	defer le.lock.RUnlock()
	return le.leadingLocked(), le.currentTerm
}

// notifyLeadershipWatchers invokes every watcher with the current state.
// Callers must not hold le.lock. One goroutine at a time does the calling, so
// the last state a watcher is given is never an old one; a change that arrives
// meanwhile (also one made by a watcher) has that goroutine go round again.
func (le *LeaderElection) notifyLeadershipWatchers() {
	le.watchersMu.Lock()
	le.notifyAgain = true
	if le.notifying {
		le.watchersMu.Unlock()
		return
	}
	le.notifying = true
	for le.notifyAgain {
		le.notifyAgain = false
		regs := make([]LeadershipWatcherFn, 0, len(le.watchers))
		for _, r := range le.watchers {
			regs = append(regs, r.fn)
		}
		le.watchersMu.Unlock()

		is, term := le.leadership()
		for _, fn := range regs {
			fn(is, term)
		}
		le.watchersMu.Lock()
	}
	le.notifying = false
	le.watchersMu.Unlock()
}

// applyState mutates leadership state under the election lock and notifies
// watchers when fn reports a change. Every mutation of the watcher-visible
// fields — isLeader, currentTerm, hasLeader, leaderID — goes through here,
// which makes watcher notification structural: no call site can change
// leadership state without the notification following. fn must not re-enter
// the election; it runs under the writer lock. It queues the public events with
// emit, so that they are delivered in the order the changes were made.
func (le *LeaderElection) applyState(fn func() bool) bool {
	le.lock.Lock()
	changed := fn()
	le.lock.Unlock()
	if changed {
		le.notifyLeadershipWatchers()
	}
	return changed
}

func (le *LeaderElection) emit(event EventType, id gossip.NodeID) {
	le.eventHandlers.enqueue(event, id)
}

// NewLeaderElection creates a new leader election manager
func NewLeaderElection(cluster *gossip.Cluster, config *Config) *LeaderElection {
	config = normalizeConfig(config)

	ctx, cancel := context.WithCancel(context.Background())

	// The stability period must outlast failure detection, otherwise a count
	// sampled mid-transition gets latched as the cluster's real size.
	stability := config.StabilityPeriod
	if stability <= 0 {
		stability = 2 * cluster.DeadNodeTimeout()
		if stability <= 0 {
			stability = 30 * time.Second
		}
	}

	// The shrink dwell is deliberately much longer than the stability period: a
	// transient partition must have healed before the baseline follows the
	// observed count downward.
	shrinkDwell := config.ShrinkDwell
	if shrinkDwell <= 0 {
		shrinkDwell = 4 * cluster.DeadNodeTimeout()
		if shrinkDwell <= 0 {
			shrinkDwell = 60 * time.Second
		}
	}

	election := &LeaderElection{
		cluster:       cluster,
		config:        config,
		clock:         systemClock,
		self:          process{cluster.LocalNode().ID, cluster.Incarnation()},
		heardFrom:     make(sightings),
		ctx:           ctx,
		cancel:        cancel,
		eventHandlers: newLeaderEventHandlers(cluster.Logger()),
		baseline:      baseline.New(stability, shrinkDwell, !config.AutoShrinkDisabled, cluster),
		stability:     stability,
		wake:          make(chan struct{}, 1),
	}
	if config.ExpectedClusterSize > 0 {
		election.baseline.SetFloor(config.ExpectedClusterSize)
	}

	// The node group must exist before any handler is registered. Handlers run on
	// the cluster's inbound goroutines, and both the heartbeat and state-change
	// paths read election.nodeGroup — registering first leaves a window where an
	// arriving heartbeat races that assignment and, worse, sees a nil group and
	// skips the eligibility filter entirely.
	if len(config.MetadataCriteria) > 0 {
		election.nodeGroup = gossip.NewNodeGroup(cluster, config.MetadataCriteria, nil)
	}

	// Register event listeners
	election.stateHandler = cluster.HandleNodeStateChangeFunc(election.handleNodeStateChange)
	if err := cluster.HandleFunc(config.HeartbeatMessageType, election.handleLeaderHeartbeat); err != nil {
		panic(err)
	}
	// A failure here means the reserved message type is occupied by something
	// other than library code — either an application violating the reserved
	// range (applications start from UserMsg) or a library bug. Fail fast
	// rather than run a half-configured election.
	if err := cluster.HandleFunc(config.ForgetMessageType, election.handleForget); err != nil {
		panic(err)
	}
	if err := cluster.HandleFuncWithReply(config.VoteMessageType, election.handleVote); err != nil {
		panic(err)
	}

	return election
}

func normalizeConfig(config *Config) *Config {
	defaults := DefaultConfig()
	if config == nil {
		config = defaults
	}

	normalized := *config

	if normalized.LeaderCheckInterval <= 0 {
		normalized.LeaderCheckInterval = defaults.LeaderCheckInterval
	}
	if normalized.LeaderTimeout <= 0 {
		normalized.LeaderTimeout = defaults.LeaderTimeout
	}
	if normalized.LeaderTimeout < normalized.LeaderCheckInterval {
		normalized.LeaderTimeout = normalized.LeaderCheckInterval
	}
	if normalized.HeartbeatMessageType < gossip.ReservedMsgsStart {
		normalized.HeartbeatMessageType = defaults.HeartbeatMessageType
	}
	if normalized.ForgetMessageType < gossip.ReservedMsgsStart {
		normalized.ForgetMessageType = defaults.ForgetMessageType
	}
	if normalized.ForgetMessageType == normalized.HeartbeatMessageType {
		normalized.ForgetMessageType = normalized.HeartbeatMessageType + 1
	}
	if normalized.VoteMessageType < gossip.ReservedMsgsStart {
		// A second election on the cluster already has to have a forget type of
		// its own, so following it keeps the vote types apart as well.
		if normalized.ForgetMessageType == gossip.LeaderForgetMessage {
			normalized.VoteMessageType = gossip.LeaderVoteMsg
		} else {
			normalized.VoteMessageType = normalized.ForgetMessageType + 1
		}
	}
	for normalized.VoteMessageType == normalized.HeartbeatMessageType ||
		normalized.VoteMessageType == normalized.ForgetMessageType {
		normalized.VoteMessageType++
	}

	return &normalized
}

// renewInterval is how often a leader renews its votes: LeaderCheckInterval, or
// more often when that would leave fewer than three attempts in a lease.
func (le *LeaderElection) renewInterval() time.Duration {
	return min(le.config.LeaderCheckInterval, le.config.LeaderTimeout/3)
}

// roundTimeout bounds one round of votes. It is well below the lease, so that a
// round that fails leaves time for another.
func (le *LeaderElection) roundTimeout() time.Duration {
	return le.config.LeaderTimeout / 4
}

func (le *LeaderElection) HandleEventFunc(eventType EventType, handler LeaderEventHandler) {
	le.eventHandlers.add(eventType, handler)
}

// Start the election check process.
//
// A node takes no part in electing anybody for the first LeaderTimeout, since
// it may have voted just before it was restarted and has no record of it.
func (le *LeaderElection) Start() {
	le.startStopMu.Lock()
	defer le.startStopMu.Unlock()

	if le.started || le.stopped {
		return
	}

	le.started = true

	le.observe()
	le.lock.Lock()
	le.mayVote = le.localEligible()
	le.voter.start(le.clock().mono, le.config.LeaderTimeout)
	le.lock.Unlock()

	le.wg.Add(1)
	go le.runElectionLoop()
}

// runElectionLoop checks on the leader, or renews this node's lease, until the
// election stops. Everything that waits for votes happens on this goroutine.
func (le *LeaderElection) runElectionLoop() {
	defer le.wg.Done()
	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
		case <-le.wake:
			le.campaignAt = 0 // circumstances have changed: plan afresh
		case <-le.ctx.Done():
			return
		}
		timer.Reset(max(le.checkAndElectLeader(), time.Millisecond))
	}
}

// Stop terminates the leader election process. A leader first stops leading and
// then gives its votes back, so that the others can replace it without waiting
// for them to expire.
func (le *LeaderElection) Stop() {
	le.startStopMu.Lock()
	if le.stopped {
		le.startStopMu.Unlock()
		return
	}
	le.stopped = true
	le.startStopMu.Unlock()

	le.cancel()
	le.wg.Wait()
	le.stepDown("election stopped", nil)
	// Bounded, because a handler may be what called Stop.
	le.eventHandlers.wait(le.config.LeaderTimeout)

	if le.nodeGroup != nil {
		le.nodeGroup.Close()
	}
	le.cluster.RemoveNodeStateChangeHandler(le.stateHandler)
	le.cluster.UnregisterMessageType(le.config.HeartbeatMessageType)
	le.cluster.UnregisterMessageType(le.config.ForgetMessageType)
	le.cluster.UnregisterMessageType(le.config.VoteMessageType)
}

// getEligibleNodes returns nodes that are eligible for leader election: the alive nodes, and with metadata filtering
// only those with matching metadata. A node group also tracks suspect nodes; they are left out here so that a scoped
// election counts exactly what an unscoped one does (a suspect node counted as eligible would, for one, hold a
// baseline re-derived by SetClusterSize above the cluster's new size until the node is declared dead).
func (le *LeaderElection) getEligibleNodes() []*gossip.Node {
	if le.nodeGroup != nil {
		nodes := le.nodeGroup.GetNodes(nil)
		alive := make([]*gossip.Node, 0, len(nodes))
		for _, n := range nodes {
			if n.Alive() {
				alive = append(alive, n)
			}
		}
		return alive
	}

	return le.cluster.AliveNodes()
}

// voters returns the other nodes to ask for a vote. Suspect nodes are asked
// too: they are often only slow, and unlike a guess at who is alive a vote
// received is a fact.
func (le *LeaderElection) voters() []*gossip.Node {
	var nodes []*gossip.Node
	if le.nodeGroup != nil {
		nodes = le.nodeGroup.GetNodes(nil)
	} else {
		nodes = le.cluster.RoutableNodes()
	}
	self := le.cluster.LocalNode().ID
	peers := make([]*gossip.Node, 0, len(nodes))
	for _, n := range nodes {
		if n.ID != self && n.Routable() {
			peers = append(peers, n)
		}
	}
	return peers
}

// eligible reports whether the node may lead and vote.
func (le *LeaderElection) eligible(node *gossip.Node) bool {
	return len(le.config.MetadataCriteria) == 0 ||
		gossip.NodeMatchesCriteria(node, le.config.MetadataCriteria)
}

// localEligible reports whether this node may lead and vote: it matches the
// criteria and is not on its way out of the cluster.
func (le *LeaderElection) localEligible() bool {
	local := le.cluster.LocalNode()
	return local.Alive() && le.eligible(local)
}

// checkEligibleLocked is localEligible, and has a node that has just become
// eligible wait before it votes, as after Start: it may have taken the place of
// another whose vote still counts. The nodes that vote are then no more than
// before at any time, and the majorities among them go on overlapping. Caller
// holds le.lock.
func (le *LeaderElection) checkEligibleLocked() bool {
	eligible := le.localEligible()
	if eligible && !le.mayVote && le.voter.started {
		le.voter.start(le.clock().mono, le.config.LeaderTimeout)
	}
	le.mayVote = eligible
	return eligible
}

// checkAndElectLeader renews the lease of a leader, and otherwise sees to it
// that there is one. It returns how long to wait before the next check.
func (le *LeaderElection) checkAndElectLeader() time.Duration {
	// Keep the quorum baseline current before any quorum decision is taken.
	le.observe()

	interval := le.renewInterval()

	le.lock.Lock()
	eligible := le.checkEligibleLocked()
	le.lock.Unlock()
	if !eligible {
		le.stepDown("no longer eligible", nil)
		le.dropLostLeader()
		le.campaignAt = 0
		return interval
	}

	le.expireLease()
	if le.IsLeader() {
		le.campaignAt = 0
		return le.renew()
	}
	if le.HasLeader() {
		le.campaignAt = 0
		// Look again as soon as this leader's silence is long enough.
		le.lock.RLock()
		left := le.config.LeaderTimeout - le.clock().since(le.lastHeartbeat)
		le.lock.RUnlock()
		return min(interval, left+time.Millisecond)
	}
	le.dropLostLeader()

	now := le.clock().mono
	if le.campaignAt == 0 {
		le.campaignAt = now + le.standingDelay()
	}
	if left := le.campaignAt - now; left > 0 {
		return min(left, interval)
	}

	won, retry := le.campaign()
	if won {
		le.campaignAt = 0
		return interval
	}
	le.campaignAt = le.clock().mono + retry
	return min(retry, interval)
}

// standingDelay is how long this node holds back before standing for election.
// It grows with the node's rank by ID, so the lowest ID is normally elected,
// while the others still try when it is unable to win.
func (le *LeaderElection) standingDelay() time.Duration {
	self := le.cluster.LocalNode().ID.String()
	rank, nodes := 0, le.getEligibleNodes()
	for _, n := range nodes {
		if n.ID.String() < self {
			rank++
		}
	}
	// One that has not known a leader since it started comes after all the others, who are
	// likely to know more of what the last one did.
	le.lock.RLock()
	if le.currentTerm == 0 {
		rank += len(nodes)
	}
	le.lock.RUnlock()
	step := max(le.renewInterval()/4, 10*time.Millisecond)
	// In a large cluster the last in line must not wait for ever.
	delay := min(time.Duration(rank)*step, le.config.LeaderTimeout)
	return delay + rand.N(step/2)
}

// leadingLocked reports whether this node leads at this very moment. Caller
// holds le.lock.
func (le *LeaderElection) leadingLocked() bool {
	return le.isLeader && le.lease.valid(le.clock())
}

// IsLeader returns true if the local node is the current leader. It holds only
// for the instant of the call: the lease behind it is checked every time.
func (le *LeaderElection) IsLeader() bool {
	le.lock.RLock()
	defer le.lock.RUnlock()
	return le.leadingLocked()
}

// GetLeaderID returns the ID of the current leader node
func (le *LeaderElection) GetLeaderID() gossip.NodeID {
	le.lock.RLock()
	defer le.lock.RUnlock()
	return le.leaderID
}

func (le *LeaderElection) GetLeader() *gossip.Node {
	if !le.HasLeader() {
		return nil // No leader currently
	}

	return le.cluster.GetNode(le.GetLeaderID())
}

// HasLeader reports whether there is a leader: this node, while its lease
// lasts, or another that is alive and has been heard from within LeaderTimeout.
// It does not count the visible nodes: only a leader that keeps being given a
// majority's votes sends heartbeats.
func (le *LeaderElection) HasLeader() bool {
	le.lock.RLock()
	defer le.lock.RUnlock()

	if le.isLeader {
		return le.leadingLocked()
	}
	return le.followingLocked()
}

// followingLocked reports whether another node is known to lead. Caller holds
// le.lock.
func (le *LeaderElection) followingLocked() bool {
	if !le.hasLeader || le.isLeader || le.clock().since(le.lastHeartbeat) > le.config.LeaderTimeout {
		return false
	}
	leader := le.cluster.GetNode(le.leaderID)
	return leader != nil && leader.Alive() && le.eligible(leader)
}

// dropLostLeader clears a leader that HasLeader no longer accepts.
func (le *LeaderElection) dropLostLeader() {
	le.applyState(func() bool {
		if !le.hasLeader || le.isLeader || le.followingLocked() {
			return false
		}
		le.cluster.Logger().Debug("lost leader", "leader_id", le.leaderID.String(), "term", le.currentTerm)
		le.hasLeader = false
		le.emit(LeaderLostEvent, le.leaderID)
		return true
	})
}

// --- Standing for election and staying elected ---

// round asks every voter, this node included, and returns as soon as the
// outcome is known. Requests still out at that point run on to their deadline,
// so a slow voter's promise is renewed too, and what else their answers say is
// taken note of (learn). They do not change the outcome.
//
// A leader that asks for a renewal does without the votes of newcomers.
func (le *LeaderElection) round(req voteRequest) (b *ballot, started instant) {
	seen := nodeIDs(le.getEligibleNodes())
	peers := le.voters()
	if req.Leads {
		le.lock.RLock()
		req.Waiting = le.newcomers.list()
		le.lock.RUnlock()
	}

	// The clock is read before anything is asked: see newLease.
	started = le.clock()
	req.LeaderTime = clockBase.Round(0).Add(started.mono)
	req.Incarnation = le.self.incarnation
	if req.Kind == voteReal {
		le.lock.Lock()
		le.asked = max(le.asked, req.Term)
		le.lock.Unlock()
	}

	b = newBallot(le.calculateQuorumForNodes(len(seen)), len(peers)+1)
	mine := le.answer(le.cluster.LocalNode(), req)
	le.learn(mine)
	b.add(mine)
	if b.lost() {
		return b, started // not enough voters in sight to be worth asking
	}

	// The lease hangs on these messages: they must not wait for a connection that
	// other traffic has taken.
	ctx, cancel := context.WithTimeout(gossip.WithDedicatedConnection(le.ctx), le.roundTimeout())
	type answer struct {
		*voteReply
		from    gossip.NodeID
		excused bool
	}
	replies := make(chan answer, len(peers))
	var out sync.WaitGroup
	for _, peer := range peers {
		out.Add(1)
		le.wg.Add(1)
		go func() {
			defer le.wg.Done()
			defer out.Done()
			reply := &voteReply{}
			if err := le.cluster.SendToWithResponseContext(ctx, peer, le.config.VoteMessageType, &req, reply); err != nil {
				replies <- answer{}
				return
			}
			le.learn(*reply)
			excused := false
			if req.Leads {
				le.lock.Lock()
				excused = le.newcomers.answered(peer.ID, *reply, started.mono, le.clock().mono, le.config.LeaderTimeout)
				le.lock.Unlock()
			}
			replies <- answer{reply, peer.ID, excused}
		}()
	}
	le.wg.Add(1)
	go func() {
		defer le.wg.Done()
		out.Wait()
		cancel()
	}()

	// A pre-vote that is already won still listens a moment longer, for voters
	// who know the cluster to be larger than this node thinks (votesSuffice).
	var settled <-chan time.Time
	for !b.lost() && b.pending > 0 {
		if b.won() {
			if req.Kind != votePre {
				break
			}
			if settled == nil {
				settled = time.After(le.config.LeaderTimeout / 20)
			}
		}
		select {
		case reply := <-replies:
			switch {
			case reply.voteReply == nil:
				b.miss()
			case reply.excused:
				seen = without(seen, reply.from)
				b.excuse(*reply.voteReply, le.calculateQuorumForNodes(len(seen)))
			default:
				b.add(*reply.voteReply)
			}
			continue
		case <-settled:
		case <-ctx.Done():
		}
		break
	}

	return b, started
}

func nodeIDs(nodes []*gossip.Node) []gossip.NodeID {
	ids := make([]gossip.NodeID, len(nodes))
	for i, n := range nodes {
		ids[i] = n.ID
	}
	return ids
}

func without(ids []gossip.NodeID, gone ...gossip.NodeID) []gossip.NodeID {
	return slices.DeleteFunc(ids, func(id gossip.NodeID) bool { return slices.Contains(gone, id) })
}

// learn takes from a voter's answer what matters beyond the round it was given in.
// It is called for every answer, also when the round has been decided without it: a
// voter may always be the last, and be the only one to know.
//
// The Quorum of such an answer is not among it. With MinClusterSize above half of the
// group a majority has agreed already, and no answer can outweigh it.
func (le *LeaderElection) learn(r voteReply) {
	le.lock.Lock()
	le.highest = max(le.highest, r.Promised)
	// Two processes have this node's ID. They must not both vote in its name, so
	// neither does while the other is about. During the wait after Start it is
	// most likely this node's own earlier life that was heard; if not, it will
	// be heard again.
	now := le.clock().mono
	rival := r.Rival && now >= le.voter.readyAt
	if rival {
		le.voter.start(now, le.config.LeaderTimeout)
	}
	le.lock.Unlock()
	if rival {
		le.cluster.Logger().Error("another process is running with this node's ID", "node_id", le.self.id.String())
	}
}

// campaign stands for election. When it does not win it returns how long to
// wait before trying again.
func (le *LeaderElection) campaign() (won bool, retry time.Duration) {
	// Asking first whether the votes are there to be had keeps a node that
	// cannot win (cut off, or the only one to have lost sight of the leader)
	// from driving up terms and tying up votes.
	pre, asked := le.round(voteRequest{Kind: votePre})
	if !pre.won() {
		wait := pre.wait()
		if wait <= 0 {
			wait = le.renewInterval() / 2
		} else {
			// It runs from when the voters answered, and the round goes on after that for
			// as long as one of them is silent. A little is added for the way there, so
			// that the next round does not come just too early.
			margin := le.config.LeaderTimeout / 100
			wait = max(wait-le.clock().since(asked), 0) + margin
		}
		return false, wait + le.standingDelay()
	}

	// A term asked for before is not asked for again: a release of it may still
	// be on its way, and would free the new votes while they are in use.
	le.lock.RLock()
	known := max(le.highest, le.voter.promised, le.currentTerm, le.asked)
	le.lock.RUnlock()
	term := nextTerm(known, le.clock().wall.Truncate(le.termStep))

	b, started := le.round(voteRequest{Kind: voteReal, Term: term})
	if b.won() && le.takeOffice(term, newLease(started, b.lease)) {
		le.cluster.Logger().Debug("elected leader", "term", term, "votes", len(b.granted), "quorum", b.own)
		le.sendLeaderHeartbeat()
		return true, 0
	}
	le.releaseVotes(term)
	return false, le.renewInterval()/4 + le.standingDelay()
}

// takeOffice makes this node the leader at a term it has won.
func (le *LeaderElection) takeOffice(term uint64, l lease) bool {
	return le.applyState(func() bool {
		// A leader heard at this term or above while the votes came in, a round
		// that took too long, or a Stop: the votes are given back unused.
		if le.ctx.Err() != nil || term <= le.currentTerm || !l.valid(le.clock()) {
			return false
		}
		self := le.self.id
		le.currentTerm, le.since = term, term
		le.leaderID, le.leaderRun = self, le.self.incarnation
		le.hasLeader = true
		le.isLeader = true
		le.setLeaseLocked(l)
		le.emit(BecameLeaderEvent, self)
		le.emit(LeaderElectedEvent, self)
		return true
	})
}

// renew extends the lease of a leader and returns how long to wait before the
// next renewal.
func (le *LeaderElection) renew() time.Duration {
	le.lock.RLock()
	current := le.currentTerm
	known := max(le.highest, le.voter.promised)
	asked := le.asked
	le.lock.RUnlock()

	// A voter that has seen a higher term will not vote for this one again, and
	// its followers would not accept it. Moving to a higher term, under the
	// lease already held, brings them back without a change of leader.
	term := current
	if known > current {
		term = nextTerm(max(known, asked), le.clock().wall.Truncate(le.termStep))
	}

	b, started := le.round(voteRequest{Kind: voteReal, Term: term, Elected: term == current, Leads: true})
	if !b.won() {
		return le.renewInterval() / 4 // the lease still runs; try again soon
	}

	renewed := false
	le.applyState(func() bool {
		l := newLease(started, b.lease)
		// A lease that has lapsed is not picked up again, even with the votes
		// in hand: others may have been told that this node leads no more.
		if le.ctx.Err() != nil || !le.leadingLocked() || le.currentTerm != current || !l.valid(le.clock()) {
			return false
		}
		renewed = true
		le.setLeaseLocked(l)
		le.currentTerm = term
		return term != current
	})
	if !renewed {
		le.expireLease()
		if !le.IsLeader() {
			le.releaseVotes(term)
		}
		return 0
	}

	le.sendLeaderHeartbeat()
	if b.promised > term {
		return 0
	}
	return le.renewInterval() - le.clock().since(started)
}

// setLeaseLocked installs a lease and the timer that ends it. Caller holds
// le.lock.
func (le *LeaderElection) setLeaseLocked(l lease) {
	le.lease = l
	left := l.remaining(le.clock())
	if le.expiryTimer == nil {
		le.expiryTimer = time.AfterFunc(left, le.expireLease)
	} else {
		le.expiryTimer.Reset(left)
	}
}

// expireLease steps down when the lease has run out. IsLeader is already false
// by then; this is what tells everybody else.
func (le *LeaderElection) expireLease() {
	le.stepDown("lease expired", func() bool { return !le.leadingLocked() })

	le.lock.Lock()
	if le.isLeader && le.expiryTimer != nil {
		le.expiryTimer.Reset(max(le.lease.remaining(le.clock()), time.Millisecond)) // it was renewed meanwhile
	}
	le.lock.Unlock()
}

// stepDown ends this node's leadership, if it has it and when (called under
// le.lock, nil for always) agrees, and gives its votes back.
func (le *LeaderElection) stepDown(reason string, when func() bool) {
	var asked uint64
	stepped := le.applyState(func() bool {
		if !le.isLeader || (when != nil && !when()) {
			return false
		}
		asked = le.asked
		le.hasLeader = false
		le.resignLocked()
		le.emit(LeaderLostEvent, le.leaderID)
		return true
	})
	if stepped {
		le.cluster.Logger().Info("stepping down as leader", "reason", reason)
		le.releaseVotes(asked)
	}
}

// resignLocked is the part of stepping down common to every reason for it.
// Caller holds le.lock.
func (le *LeaderElection) resignLocked() {
	le.isLeader = false
	le.lease = lease{}
	if le.expiryTimer != nil {
		le.expiryTimer.Stop()
	}
	le.emit(SteppedDownEvent, le.cluster.LocalNode().ID)
}

// releaseVotes tells every voter that this node no longer uses votes given to
// it at term or below. The caller must have stopped leading. Delivery is not
// awaited: a voter that misses it is free when the vote expires.
func (le *LeaderElection) releaseVotes(term uint64) {
	le.lock.Lock()
	le.voter.release(le.self, term)
	le.lock.Unlock()

	req := voteRequest{Kind: voteRelease, Term: term, Incarnation: le.self.incarnation}
	for _, peer := range le.voters() {
		if err := le.cluster.SendToReliable(peer, le.config.VoteMessageType, &req); err != nil {
			le.cluster.Logger().WithError(err).Debug("failed to release vote", "node_id", peer.ID.String())
		}
	}
}

// --- Voting ---

// handleVote answers a candidate, or takes back a vote it has finished with.
func (le *LeaderElection) handleVote(sender *gossip.Node, packet *gossip.Packet) (interface{}, error) {
	if sender == nil {
		return nil, nil
	}
	var req voteRequest
	if err := packet.Unmarshal(&req); err != nil {
		return nil, err
	}
	if req.Kind == voteRelease {
		le.takeRelease(process{sender.ID, req.Incarnation}, req.Term)
		return nil, nil
	}
	reply := le.answer(sender, req)
	return &reply, nil
}

// answer is this node's vote on a request, its own included.
func (le *LeaderElection) answer(from *gossip.Node, req voteRequest) voteReply {
	quorum := le.calculateQuorumForNodes(len(without(nodeIDs(le.getEligibleNodes()), req.Waiting...)))
	who := process{from.ID, req.Incarnation}

	var reply voteReply
	le.applyState(func() bool {
		now := le.clock()
		rival := who != le.self && le.heardFrom.add(who, now.mono, le.config.LeaderTimeout)
		reply = voteReply{Promised: le.voter.promised, Rival: rival}
		if le.ctx.Err() != nil || !le.checkEligibleLocked() || !le.eligible(from) {
			return false
		}
		// Whoever still hears a leader does not help to replace it, even when
		// its vote went elsewhere or has been forgotten. A renewal is judged by
		// its term alone.
		if !req.Elected && le.leaderLocked() != who && le.followingLocked() {
			reply.Wait = le.config.LeaderTimeout - now.since(le.lastHeartbeat)
			return false
		}
		reply = le.voter.consider(now.mono, who, req.Term, le.config.LeaderTimeout, req.Kind == votePre)
		if reply.NotReady && req.Leads {
			reply = le.voter.standBy(now.mono, who, req.Term, le.config.LeaderTimeout, reply)
		}
		reply.Rival = rival
		if !reply.Granted || !req.Elected || who == le.self {
			return false
		}
		return le.followLocked(from, req.Incarnation, req.Term, req.LeaderTime)
	})
	reply.Quorum = quorum
	return reply
}

// leaderLocked is the process last known to lead. Caller holds le.lock.
func (le *LeaderElection) leaderLocked() process { return process{le.leaderID, le.leaderRun} }

// takeRelease frees the vote given to a node that has stopped leading, or that
// failed to be elected, and looks for a new leader at once.
func (le *LeaderElection) takeRelease(from process, term uint64) {
	freed := false
	le.applyState(func() bool {
		freed = le.voter.release(from, term)
		if le.isLeader || le.leaderLocked() != from || le.currentTerm > term {
			return false
		}
		// A heartbeat still on its way must not bring it back.
		le.released.add(from, term)
		if !le.hasLeader {
			return false
		}
		freed = true
		le.hasLeader = false
		le.emit(LeaderLostEvent, from.id)
		return true
	})
	if freed {
		le.wakeLoop()
	}
}

func (le *LeaderElection) wakeLoop() {
	select {
	case le.wake <- struct{}{}:
	default:
	}
}

// followLocked takes sender as the leader at term, or notes that it is still
// there. It reports whether that changed anything. Caller holds le.lock.
func (le *LeaderElection) followLocked(sender *gossip.Node, incarnation, term uint64, sent time.Time) bool {
	who := process{sender.ID, incarnation}
	same := le.leaderLocked() == who
	known := followed{le.leaderLocked(), le.currentTerm, le.leaderTime, le.released}
	if (le.isLeader && term == le.currentTerm) || !known.accepts(who, term, sent) {
		return false
	}

	le.voter.heard(who, term)
	// A leader this node cannot see alive is not one it can use. It is taken up
	// once the cluster finds it alive again.
	usable := sender.Alive()
	newLeader := !le.hasLeader || !same
	changed := !same || le.hasLeader != usable || term != le.currentTerm
	le.currentTerm = term
	le.leaderID, le.leaderRun = sender.ID, incarnation
	le.leaderTime = sent
	le.lastHeartbeat = le.clock()

	if le.isLeader {
		le.resignLocked()
	}
	le.hasLeader = usable
	if newLeader && usable {
		le.cluster.Logger().Debug("following leader", "leader_id", sender.ID.String(), "term", term)
		le.emit(LeaderElectedEvent, sender.ID)
	}
	return changed
}

// sendLeaderHeartbeat announces our leadership to the cluster
func (le *LeaderElection) sendLeaderHeartbeat() {
	le.lock.RLock()
	leading, term := le.leadingLocked(), le.currentTerm
	sent := clockBase.Round(0).Add(le.clock().mono)
	le.lock.RUnlock()
	if !leading {
		return
	}

	msg := heartbeatMessage{LeaderTime: sent, Term: term, Incarnation: le.self.incarnation}
	if err := le.cluster.Send(le.config.HeartbeatMessageType, &msg); err != nil {
		le.cluster.Logger().WithError(err).Warn("failed to send leader heartbeat")
	}
}

// handleLeaderHeartbeat is called to process incoming heartbeat messages
func (le *LeaderElection) handleLeaderHeartbeat(sender *gossip.Node, packet *gossip.Packet) error {
	if le.ctx.Err() != nil || sender == nil || !le.eligible(sender) || sender.ID == le.cluster.LocalNode().ID {
		return nil
	}

	var msg heartbeatMessage
	if err := packet.Unmarshal(&msg); err != nil {
		le.cluster.Logger().Error("failed to unmarshal heartbeat message", "error", err)
		return err
	}

	var led bool
	var asked uint64
	le.applyState(func() bool {
		led, asked = le.isLeader, le.asked
		le.heardFrom.add(process{sender.ID, msg.Incarnation}, le.clock().mono, le.config.LeaderTimeout)
		changed := le.followLocked(sender, msg.Incarnation, msg.Term, msg.LeaderTime)
		led = led && !le.isLeader
		return changed
	})
	if led {
		le.cluster.Logger().Info("stepping down as leader", "reason", "another leads at a higher term", "leader_id", sender.ID.String())
		le.releaseVotes(asked)
	}
	return nil
}

// handleNodeStateChange is called when any node's state changes
func (le *LeaderElection) handleNodeStateChange(node *gossip.Node, prevState gossip.NodeState) {
	select {
	case <-le.ctx.Done():
		return
	default:
	}

	le.cluster.Logger().
		With("nodeId", node.ID.String()).
		With("prevState", prevState.String()).
		With("newState", node.GetObservedState().String()).
		Debug("Node state changed")

	// Membership changes feed the baseline the moment they happen; the check
	// interval remains as the clock that advances stability and dwell windows.
	if le.baseline != nil {
		le.observe()
	}

	// A node that announced its departure is a positive signal from outside the
	// failure domain, so it is safe to discount from the quorum baseline. A
	// crash or partition produces no such announcement and is deliberately not
	// discounted, keeping quorum conservative.
	if node.GetObservedState() == gossip.NodeLeaving && le.baseline != nil &&
		le.wasEligibleForBaseline(node, prevState) {
		before := le.baseline.Size()
		le.members.leave(node.ID)
		left := slices.DeleteFunc(slices.Clone(le.getEligibleNodes()), func(n *gossip.Node) bool { return n.ID == node.ID })
		if le.baseline.NoteGracefulDeparture(node.ID, len(left)) {
			if after := le.baseline.Size(); after < before {
				le.cluster.Logger().Info("node left gracefully; quorum baseline reduced",
					"node_id", node.ID.String(),
					"baseline", after)
			} else {
				le.cluster.Logger().Info("node left gracefully; quorum baseline pinned",
					"node_id", node.ID.String(),
					"baseline", after)
			}
		}
	}

	if node.GetObservedState() == gossip.NodeAlive {
		return
	}
	if node.ID == le.cluster.LocalNode().ID {
		le.stepDown("leaving the cluster", nil)
		return
	}

	// If the current leader has failed, look for another. Its vote stands until
	// it expires: it may be cut off from this node only.
	lost := le.applyState(func() bool {
		if !le.hasLeader || le.isLeader || le.leaderID != node.ID {
			return false
		}
		le.cluster.Logger().Warn("Leader node is down, clearing leader state",
			"leader_id", node.ID.String(), "term", le.currentTerm)
		le.hasLeader = false
		le.emit(LeaderLostEvent, node.ID)
		return true
	})
	if lost {
		le.wakeLoop()
	}
}

// wasEligibleForBaseline reports whether a node that has just transitioned away
// was, immediately before the transition, part of this election's eligible set.
//
// prevState is the state the node held a moment before the change; Alive and
// Suspect are the states eligibility is drawn from (node groups track both, and
// a Suspect node was Alive until shortly before). When the election is scoped by
// MetadataCriteria the node's metadata is matched directly against them — the
// group itself cannot be asked here, because its state-change handler runs
// before this one and has already removed the departing node from the group.
func (le *LeaderElection) wasEligibleForBaseline(node *gossip.Node, prevState gossip.NodeState) bool {
	if prevState != gossip.NodeAlive && prevState != gossip.NodeSuspect {
		return false
	}
	if len(le.config.MetadataCriteria) == 0 {
		return true
	}
	return gossip.NodeMatchesCriteria(node, le.config.MetadataCriteria)
}

// calculateQuorumForNodes returns the minimum number of eligible nodes required
// to elect or retain a leader, given how many are currently observed.
//
// Two ingredients:
//
//   - A strict majority of the observed count. This term varies per node, so on
//     its own it cannot prevent split brain: two sides of a partition each
//     compute a majority of their own view and both pass.
//
//   - MinClusterSize, a constant floor. Because it does not depend on the local
//     view it is a lower bound on every node's threshold, so both sides of a
//     split can only qualify if N >= 2*MinClusterSize. Keeping the floor above
//     half the cluster makes two simultaneous leaders impossible.
//
// The result is the larger of the two. The varying term only ever adds
// strictness, which is always safe; the floor is what supplies the guarantee.
func (le *LeaderElection) calculateQuorumForNodes(numNodes int) int {
	required := 0

	// Never accept half or fewer of what we can see.
	if numNodes > 0 {
		required = numNodes/2 + 1
	}

	// The adaptive baseline: a majority of the cluster size we have settled on.
	// This is what removes the need to re-tune MinClusterSize as the cluster
	// grows, and it only ever shrinks on evidence of a deliberate departure.
	if le.baseline != nil {
		if bl := le.baseline.Size(); bl > 0 {
			if majority := bl/2 + 1; majority > required {
				required = majority
			}
		}
	}

	if m := le.minClusterSize(); m > required {
		required = m
	}

	return required
}

// BaselineSize returns the cluster size quorum is currently measured against.
// Exposed for diagnostics: when leadership cannot be established, this is
// usually the number to look at first. With Config.ExpectedClusterSize set it
// is never less than that value.
func (le *LeaderElection) BaselineSize() int {
	if le.baseline == nil {
		return 0
	}
	return le.baseline.Size()
}

// QuorumSize returns the number of eligible nodes currently required to elect or
// retain a leader.
func (le *LeaderElection) QuorumSize() int {
	return le.calculateQuorumForNodes(len(le.getEligibleNodes()))
}

// WriteQuorum returns the number of nodes — the local node included — that
// must hold a replicated write for it to be a majority of the cluster:
// BaselineSize()/2+1, raised to MinClusterSize if that is larger, and never
// less than 1.
//
// Unlike QuorumSize it does not depend on how many nodes are currently
// visible, only on the cluster size quorum is measured against, so it is the
// stable figure to replicate writes against. With Config.ExpectedClusterSize
// set it is at least ExpectedClusterSize/2+1.
func (le *LeaderElection) WriteQuorum() int {
	q := le.BaselineSize()/2 + 1
	if m := le.minClusterSize(); m > q {
		q = m
	}
	return q
}

// ForgetNode discounts a node from the quorum baseline across the whole cluster
// and drops it from the node list.
//
// A crashed node cannot be distinguished from a partitioned one, so the cluster
// deliberately keeps counting it and quorum stays conservative. This is the
// operator's way of asserting, from outside the cluster, that a node is
// permanently gone — which allows quorum to shrink safely.
//
// The assertion is broadcast, so a single call on any one node reaches them all.
// That matters at scale: reducing a 100-node cluster should not mean visiting 100
// nodes. Delivery is best-effort gossip, so a node that misses it simply keeps
// the higher baseline — the strict, safe direction — until it is told again or
// the node ages out of its list.
//
// Returns true if the local node discounted it. Use ForgetNodeLocal to apply the
// change only here. In either form, only nodes this cluster knows about can be
// forgotten: unknown IDs are rejected, and lower nothing.
func (le *LeaderElection) ForgetNode(id gossip.NodeID) bool {
	if id == le.cluster.LocalNode().ID {
		return false // a node cannot forget itself, and peers must not be told to
	}

	applied := le.ForgetNodeLocal(id)

	// Tell everyone else. Best-effort: quorum only ever errs strict if this is
	// missed.
	if err := le.cluster.Send(le.config.ForgetMessageType, &forgetMessage{NodeID: id}); err != nil {
		le.cluster.Logger().WithError(err).Warn("failed to broadcast node forget",
			"node_id", id.String())
	}

	return applied
}

// ForgetNodeLocal applies a forget to this node only, without broadcasting.
//
// It returns true if the node was a member here (Members), also one lost for so long that
// it has gone from the node list. Any other, one never seen or of another group, is not
// counted and lowers nothing: a cluster member asserting an ID that was never seen must not
// be able to lower quorum. Nor does a member lower the baseline below the number of members
// left, as when it had been replaced already, or was lost before this node started.
func (le *LeaderElection) ForgetNodeLocal(id gossip.NodeID) bool {
	if le.baseline == nil {
		return false
	}
	if id == le.cluster.LocalNode().ID {
		return false // a node cannot forget itself
	}
	le.cluster.ForgetNode(id) // first, so that observe doesn't find it there again

	le.observing.Lock()
	left, was := le.members.leave(id)
	before := le.baseline.Size()
	if was {
		le.baseline.Forget(id, left)
	}
	after := le.baseline.Size()
	le.observing.Unlock()

	if after < before {
		le.cluster.Logger().Info("node forgotten; quorum baseline reduced",
			"node_id", id.String(),
			"baseline", after,
			"quorum", le.QuorumSize())
	}
	return was
}

// handleForget applies a forget assertion received from a peer.
func (le *LeaderElection) handleForget(sender *gossip.Node, packet *gossip.Packet) error {
	var msg forgetMessage
	if err := packet.Unmarshal(&msg); err != nil {
		return err
	}

	// Applied locally only; the broadcast is already being relayed by the
	// cluster's own forwarding, so re-broadcasting here would amplify it.
	le.ForgetNodeLocal(msg.NodeID)
	return nil
}

// ResetQuorumBaseline discards the tracked baseline so it is re-derived from
// what is currently visible. Use after a deliberate resize when the accumulated
// baseline no longer reflects reality. Config.ExpectedClusterSize, when set,
// still applies: the re-derived baseline is never below it.
func (le *LeaderElection) ResetQuorumBaseline() {
	if le.baseline != nil {
		le.baseline.Reset()
		le.members.reset()
	}
}

// SetClusterSize changes Config.ExpectedClusterSize and Config.MinClusterSize while the election runs, for a
// deliberate resize of the cluster: the baseline's floor becomes expected and the tracked baseline is discarded, so
// it is re-derived from what is visible and never below the new floor (a smaller size takes effect at once, without
// waiting for evidence of departures). Values below zero are treated as zero (no floor, no minimum).
func (le *LeaderElection) SetClusterSize(expected, min int) {
	m := max(min, 0)
	le.minSize.Store(&m)
	if le.baseline != nil {
		le.baseline.SetFloor(max(expected, 0))
		le.baseline.Reset()
		le.members.reset()
	}
}

// MinClusterSize returns Config.MinClusterSize, or the value SetClusterSize set: no write that counts on WriteQuorum
// is ever held by fewer nodes than that.
func (le *LeaderElection) MinClusterSize() int { return le.minClusterSize() }

// ExpectedClusterSize returns Config.ExpectedClusterSize, or the value SetClusterSize set; zero when unset.
func (le *LeaderElection) ExpectedClusterSize() int {
	if le.baseline == nil {
		return 0
	}
	return le.baseline.Floor()
}

// minClusterSize is Config.MinClusterSize, or the value SetClusterSize set.
func (le *LeaderElection) minClusterSize() int {
	if m := le.minSize.Load(); m != nil {
		return *m
	}
	return le.config.MinClusterSize
}

// Candidates returns the nodes currently eligible to become leader.
//
// When the election is scoped by MetadataCriteria this is the matching node
// group; otherwise it is all alive nodes. Useful for predicting a successor
// during a planned handover.
func (le *LeaderElection) Candidates() []*gossip.Node {
	return le.getEligibleNodes()
}

// Term returns the current election term: that of the newest leader this node
// has heard of or been. A term belongs to one leader, and each leader's is higher
// than those before it, so callers can use it for fencing. Terms are not
// consecutive: a new one is the Unix time in milliseconds, or one above the
// highest known if that is more.
//
// The order does not depend on clocks as long as a voter remembers the last
// term. When so many nodes restart together that none of those voting does, it
// takes their clocks agreeing to within LeaderTimeout.
func (le *LeaderElection) Term() uint64 {
	le.lock.RLock()
	defer le.lock.RUnlock()
	return le.currentTerm
}

// Tenure reports whether this node leads right now, at which term, and since which:
// a leader may move to a higher term under the lease it has, to bring back a voter
// that knows of one. It has not ceased to lead then, and nobody else has led since
// the term it was elected at.
func (le *LeaderElection) Tenure() (since, term uint64, leading bool) {
	le.lock.RLock()
	defer le.lock.RUnlock()
	return le.since, le.currentTerm, le.leadingLocked()
}

// GetNodeGroup returns the node group used for leader election, if any
func (le *LeaderElection) GetNodeGroup() *gossip.NodeGroup {
	return le.nodeGroup
}

func (le *LeaderElection) SendToPeers(msgType gossip.MessageType, data interface{}) error {
	if le.nodeGroup != nil {
		return le.nodeGroup.SendToPeers(msgType, data)
	}
	return le.cluster.Send(msgType, data)
}

func (le *LeaderElection) SendToPeersReliable(msgType gossip.MessageType, data interface{}) error {
	if le.nodeGroup != nil {
		return le.nodeGroup.SendToPeersReliable(msgType, data)
	}
	return le.cluster.SendReliable(msgType, data)
}
