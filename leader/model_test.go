package leader

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/paularlott/gossip"
)

// The model runs the election's own rules (voter, ballot, lease, votesSuffice,
// nextTerm) in virtual time against a hostile network: messages are lost,
// delayed past the lease, reordered and repeated, nodes restart having
// forgotten everything, processes run under the ID of another, nodes join and
// leave those that vote, and their clocks run at different rates. After every
// step it checks what the whole design exists for: no two valid leases at once,
// and no term won by two nodes.
//
// With follow set the nodes also keep track of the leader as they do for real, and
// once the network has healed each of them has to follow the one there is.

const modelLease = time.Second

type modelOpts struct {
	nodes int
	steps int

	drift       float64 // clocks run between 1-drift and 1+drift
	twins       bool    // the last node runs under the first one's ID
	spare       int     // nodes above the others, that take turns at being eligible
	forgetful   bool    // break a rule: vote straight after a restart
	leaseFromIn bool    // break a rule: count the lease from the last reply
	oneID       bool    // break a rule: do not tell processes with one ID apart
	eager       bool    // break a rule: vote straight after becoming eligible

	follow    bool          // nodes follow the leader, and do not stand while they have one
	step      time.Duration // of the clock terms are taken from: candidates often ask for the same
	anyones   bool          // break a rule: a term given up by one is given up for all
	keepsTerm bool          // break a rule: a leader is not told that its term is not to be had
	slow      bool          // the first node is always the last to answer, also after the faults
	deaf      bool          // break a rule: an answer that is not needed any more is not read

	joins    int           // nodes that come in one after another while the others run
	min      int           // MinClusterSize; with joins the quorum follows what a node sees
	lag      time.Duration // it can take this long until a node sees one that has joined
	blinking bool          // what the nodes see of each other changes at random
	flapping bool          // those that join restart all the time
	restless bool          // and so soon that they never get to vote
	unbound  bool          // break a rule: a newcomer that is not ready promises nothing
}

type modelNode struct {
	id   gossip.NodeID
	rate float64
	skew time.Duration // of its wall clock
	life int           // answers to an earlier one are lost
	run  uint64        // incarnation, never used twice
	out  bool          // not eligible

	voter     voter
	lease     lease
	leading   bool
	term      uint64
	highest   uint64
	round     int // current round; answers to an earlier one are ignored
	ballot    *ballot
	started   instant
	roundTerm uint64
	kind      voteKind

	followed  followed
	hasLeader bool
	heardAt   instant

	newcomers newcomers
	sees      map[int]time.Duration // nodes by index, and from when on
}

type modelEvent struct {
	at  time.Duration
	seq int
	fn  func()
}

type modelQueue []modelEvent

func (q modelQueue) Len() int { return len(q) }
func (q modelQueue) Less(i, j int) bool {
	return q[i].at < q[j].at || (q[i].at == q[j].at && q[i].seq < q[j].seq)
}
func (q modelQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *modelQueue) Push(x any)   { *q = append(*q, x.(modelEvent)) }
func (q *modelQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

type model struct {
	modelOpts
	rng    *rand.Rand
	now    time.Duration
	seq    int
	events modelQueue
	nodes  []*modelNode
	winner map[uint64]int
	runs   uint64
	wins   int
	fault  string
	healed bool
	shared int // terms asked for by several
	askers map[uint64]int
}

func newModel(o modelOpts, seed uint64) *model {
	m := &model{modelOpts: o, rng: rand.New(rand.NewPCG(seed, 1)), winner: map[uint64]int{}, askers: map[uint64]int{}, now: time.Hour}
	for i := range o.nodes + o.spare {
		n := &modelNode{
			run:  m.newRun(),
			out:  i >= o.nodes,
			rate: 1 + o.drift*(2*m.rng.Float64()-1),
			skew: time.Duration(m.rng.Int64N(int64(modelLease / 2))),
		}
		if o.step > 0 {
			n.skew = 0 // the steps take up all that clocks may differ by
		}
		binary.BigEndian.PutUint64(n.id[8:], uint64(i+1))
		if o.twins && i == o.nodes-1 {
			n.id = m.nodes[0].id
		}
		m.nodes = append(m.nodes, n)
		n.voter.start(m.clock(n).mono, modelLease)
		m.after(m.upTo(modelLease), func() { m.tick(i, 0) })
	}
	return m
}

// joiner adds a node to the group.
func (m *model) joiner() {
	i := len(m.nodes)
	n := &modelNode{
		run:  m.newRun(),
		rate: 1 + m.drift*(2*m.rng.Float64()-1),
		skew: time.Duration(m.rng.Int64N(int64(modelLease / 2))),
		sees: map[int]time.Duration{i: 0},
	}
	binary.BigEndian.PutUint64(n.id[8:], uint64(i+1))
	for j, peer := range m.nodes {
		if peer.sees == nil {
			peer.sees = map[int]time.Duration{}
			for k := range m.nodes {
				peer.sees[k] = 0
			}
		}
		peer.sees[i], n.sees[j] = m.now+m.upTo(m.lag+1), 0
	}
	m.nodes = append(m.nodes, n)
	n.voter.start(m.clock(n).mono, modelLease)
	m.after(m.upTo(modelLease), func() { m.tick(i, 0) })
	if m.restless {
		var again func()
		again = func() {
			m.restart(i)
			m.after(modelLease/2+m.upTo(modelLease/4), again)
		}
		m.after(m.upTo(modelLease*3/4), again)
	}
}

// view is who n sees.
func (m *model) view(n *modelNode) (ids []gossip.NodeID) {
	for j, peer := range m.nodes {
		if n.sees == nil || (n.sees[j] <= m.now && (peer == n || !m.blinking || m.chance(0.7))) {
			ids = append(ids, peer.id)
		}
	}
	return ids
}

func (m *model) quorumIn(view []gossip.NodeID) int {
	if m.joins == 0 {
		return m.quorum()
	}
	return max(len(view)/2+1, m.min)
}

func (m *model) upTo(d time.Duration) time.Duration { return time.Duration(m.rng.Int64N(int64(d))) }
func (m *model) chance(p float64) bool              { return m.rng.Float64() < p }

func (m *model) clock(n *modelNode) instant {
	return instant{
		mono: time.Duration(float64(m.now) * n.rate),
		wall: time.UnixMilli(0).Add(m.now + n.skew),
	}
}

func (m *model) after(d time.Duration, fn func()) {
	m.seq++
	heap.Push(&m.events, modelEvent{m.now + d, m.seq, fn})
}

// send delivers fn never, once or twice, after any delay up to twice the lease.
func (m *model) send(fn func()) {
	if m.healed {
		m.after(m.upTo(modelLease/50), fn)
		return
	}
	if m.chance(0.15) {
		return
	}
	copies := 1
	if m.chance(0.1) {
		copies = 2
	}
	for range copies {
		delay := m.upTo(modelLease / 20)
		if m.chance(0.1) {
			delay = m.upTo(2 * modelLease)
		}
		m.after(delay, fn)
	}
}

func (m *model) newRun() uint64 {
	m.runs++
	return m.runs
}

func (m *model) who(n *modelNode) process {
	if m.oneID {
		return process{id: n.id}
	}
	return process{n.id, n.run}
}

// swap has an eligible node change places with one that is not.
func (m *model) swap() {
	var in, out []*modelNode
	for _, n := range m.nodes {
		if n.out {
			out = append(out, n)
		} else {
			in = append(in, n)
		}
	}
	if len(out) == 0 {
		return
	}
	leaves, joins := in[m.rng.IntN(len(in))], out[m.rng.IntN(len(out))]
	leaves.out, joins.out = true, false
	if !m.eager && joins.voter.started {
		joins.voter.start(m.clock(joins).mono, modelLease)
	}
}

func (m *model) quorum() int { return m.modelOpts.nodes/2 + 1 }

func (m *model) tick(i, life int) {
	n := m.nodes[i]
	if n.life != life {
		return
	}
	now := m.clock(n)
	if n.hasLeader && (n.leading || now.since(n.heardAt) > modelLease) {
		n.hasLeader = false
	}
	if n.leading && (n.out || !n.lease.valid(now)) {
		n.leading = false
		n.round++ // votes still coming in for the old term are not used
		m.release(i, n.roundTerm)
	}
	switch {
	case n.leading:
		term := n.term
		if known := max(n.highest, n.voter.promised); known > term {
			term = nextTerm(max(known, m.roundTermOf(n)), m.termTime(n))
		}
		m.ask(i, voteReal, term)
	case n.out || n.hasLeader:
	case m.chance(0.7):
		m.ask(i, votePre, 0)
	}
	m.after(modelLease/10+m.upTo(modelLease/3), func() { m.tick(i, life) })
}

func (m *model) termTime(n *modelNode) time.Time { return m.clock(n).wall.Truncate(m.step) }

// roundTermOf is the highest term n has asked for, which its rules keep it from
// asking for again.
func (m *model) roundTermOf(n *modelNode) uint64 {
	if m.follow {
		return n.roundTerm
	}
	return 0
}

func (m *model) release(i int, term uint64) {
	id := m.who(m.nodes[i])
	m.nodes[i].voter.release(id, term)
	for j, peer := range m.nodes {
		if j != i {
			m.send(func() { m.takeRelease(peer, id, term) })
		}
	}
}

func (m *model) takeRelease(n *modelNode, from process, term uint64) {
	n.voter.release(from, term)
	if !m.follow || n.leading || n.followed.leader != from || n.followed.term > term {
		return
	}
	n.followed.released.add(from, term)
	n.hasLeader = false
}

// hear tells n that from leads.
func (m *model) hear(n *modelNode, from process, term uint64, sent time.Time) {
	f := n.followed
	if m.anyones && f.leader == from && term <= f.released.term {
		return
	}
	if (n.leading && term == n.term) || !f.accepts(from, term, sent) {
		return
	}
	n.voter.heard(from, term)
	n.followed.leader, n.followed.term, n.followed.sent = from, term, sent
	n.hasLeader, n.heardAt = true, m.clock(n)
}

func (m *model) ask(i int, kind voteKind, term uint64) {
	n := m.nodes[i]
	if kind == voteReal && term != n.roundTerm {
		if m.askers[term]++; m.askers[term] == 2 {
			m.shared++
		}
	}
	n.round++
	n.kind, n.roundTerm = kind, max(term, n.roundTerm)
	n.started = m.clock(n)
	leads := n.leading && m.joins > 0
	n.newcomers.observe(m.view(n), leads, n.started.mono, modelLease, func(gossip.NodeID) bool { return true })
	seen, waiting := m.view(n), n.newcomers.list()
	if !leads {
		waiting = nil
	}
	n.ballot = newBallot(m.quorumIn(seen), len(m.nodes))
	round, life, asked := n.round, n.life, n.started.mono

	who := m.who(n)
	sent := time.Time{}.Add(n.started.mono)
	elected := n.leading && term == n.term
	vote := func(j int) voteReply {
		r := voteReply{}
		v := m.nodes[j]
		switch now := m.clock(v); {
		case v.out:
		case m.follow && !elected && v.followed.leader != who && v.hasLeader && now.since(v.heardAt) <= modelLease:
			r.Promised, r.Wait = v.voter.promised, modelLease-now.since(v.heardAt)
		default:
			before := v.voter
			r = v.voter.consider(now.mono, who, term, modelLease, kind == votePre)
			if r.NotReady && leads {
				r = v.voter.standBy(now.mono, who, term, modelLease, r)
				if m.unbound {
					v.voter = before
				}
			}
			if m.keepsTerm && !r.Granted {
				r.Promised = v.voter.promised
			}
			if m.follow && r.Granted && elected && v != n {
				m.hear(v, who, term, sent)
			}
		}
		r.Quorum = m.quorumIn(without(m.view(v), waiting...))
		return r
	}
	n.ballot.add(vote(i))
	for j := range m.nodes {
		if j == i {
			continue
		}
		answered := false
		m.send(func() {
			reply := vote(j)
			answer := func() {
				if n.life == life && !m.deaf {
					n.highest = max(n.highest, reply.Promised) // as in learn
				}
				excused := false
				if n.life == life && leads {
					excused = n.newcomers.answered(m.nodes[j].id, reply, asked, m.clock(n).mono, modelLease)
				}
				if n.life == life && n.round == round && !answered {
					answered = true // a request has one answer, however often it arrives
					if excused {
						seen = without(seen, m.nodes[j].id)
						n.ballot.excuse(reply, m.quorumIn(seen))
					} else {
						n.ballot.add(reply)
					}
					m.count(i, term)
				}
			}
			if m.slow && j == 0 {
				m.send(func() { m.after(modelLease/20, answer) })
			} else {
				m.send(answer)
			}
		})
	}
	m.count(i, term)
}

func (m *model) count(i int, term uint64) {
	n := m.nodes[i]
	b := n.ballot
	n.highest = max(n.highest, b.promised)
	if !b.won() {
		if b.lost() && n.kind == voteReal && !n.leading {
			n.round++
			m.release(i, term)
		}
		return
	}
	n.round++ // decided
	if n.kind == votePre {
		if !n.leading {
			m.ask(i, voteReal, nextTerm(max(n.highest, n.voter.promised, n.term, n.roundTerm), m.termTime(n)))
		}
		return
	}
	now := m.clock(n)
	l := newLease(n.started, b.lease)
	if m.leaseFromIn {
		l = newLease(now, b.lease)
	}
	if !l.valid(now) || (n.leading && !n.lease.valid(now)) || (!n.leading && term <= n.term) {
		n.leading = false
		m.release(i, term)
		return
	}
	if m.follow && term < n.followed.term { // it has heard of a later leader meanwhile
		n.leading = false
		m.release(i, term)
		return
	}
	n.lease, n.leading = l, true
	if m.follow {
		n.followed.leader, n.followed.term = m.who(n), term
		defer m.announce(i, term)
	}
	if term == n.term {
		return
	}
	n.term = term
	m.wins++
	if other, taken := m.winner[term]; taken && other != i {
		m.fault = fmt.Sprintf("term %d won by nodes %d and %d", term, other, i)
	}
	m.winner[term] = i
	who := m.who(n)
	for j, peer := range m.nodes {
		if j != i {
			m.send(func() {
				peer.voter.heard(who, term)
				if peer.leading && peer.term < term {
					peer.leading = false
					peer.round++
					m.release(j, peer.roundTerm)
				}
			})
		}
	}
}

// announce sends the leader's heartbeat.
func (m *model) announce(i int, term uint64) {
	who, sent := m.who(m.nodes[i]), time.Time{}.Add(m.clock(m.nodes[i]).mono)
	for j, peer := range m.nodes {
		if j != i {
			m.send(func() { m.hear(peer, who, term, sent) })
		}
	}
}

func (m *model) restart(i int) {
	n := m.nodes[i]
	*n = modelNode{id: n.id, rate: n.rate, skew: n.skew, life: n.life + 1, run: m.newRun(), out: n.out, sees: n.sees}
	m.after(m.upTo(modelLease), func() {
		wait := modelLease
		if m.forgetful {
			wait = 0
		}
		n.voter.start(m.clock(n).mono, wait)
		m.tick(i, n.life)
	})
}

func (m *model) run() string {
	for range m.steps {
		if m.fault != "" {
			return m.fault
		}
		e := heap.Pop(&m.events).(modelEvent)
		m.now = e.at
		e.fn()
		if !m.healed && m.chance(0.003) {
			m.restart(m.rng.IntN(len(m.nodes)))
		}
		if len(m.nodes) < m.modelOpts.nodes+m.spare+m.joins && m.chance(0.004) {
			m.joiner()
		}
		if m.flapping && len(m.nodes) > m.modelOpts.nodes && m.chance(0.02) {
			m.restart(m.modelOpts.nodes + m.rng.IntN(len(m.nodes)-m.modelOpts.nodes))
		}
		if !m.healed && m.spare > 0 && m.chance(0.003) {
			m.swap()
		}
		leaders := []int{}
		for i, n := range m.nodes {
			if n.leading && n.lease.valid(m.clock(n)) {
				leaders = append(leaders, i)
			}
		}
		if len(leaders) > 1 {
			return fmt.Sprintf("nodes %v lead at once", leaders)
		}
	}
	return m.fault
}

// settle heals the network and gives the nodes time to agree. Then all of them follow
// the one that leads, and go on doing so.
func (m *model) settle() string {
	m.healed = true
	const bound = 12 * modelLease // two for what is still on its way
	m.steps = 1
	for end := m.now + bound; m.now < end; {
		if fault := m.run(); fault != "" {
			return fault
		}
	}
	for end := m.now + 2*modelLease; m.now < end; {
		if fault := m.run(); fault != "" {
			return fault
		}
		var leader *modelNode
		for _, n := range m.nodes {
			if n.leading && n.lease.valid(m.clock(n)) {
				leader = n
			}
		}
		if leader == nil {
			return fmt.Sprintf("nobody leads %v after the network healed", bound)
		}
		for i, n := range m.nodes {
			if n != leader && !n.out && (n.followed.leader != m.who(leader) || !n.hasLeader || m.clock(n).since(n.heardAt) > modelLease) {
				return fmt.Sprintf("node %d does not follow the leader at %d %v after the network healed: %+v", i, leader.term, bound, n.followed)
			}
			if n != leader && !n.out && n.voter.holder != m.who(leader) {
				return fmt.Sprintf("node %d does not vote for the leader at %d %v after the network healed: %+v", i, leader.term, bound, n.voter)
			}
		}
	}
	return ""
}

// modelSeeds is how often each case is run: MODEL_SEEDS, or else what is given.
func modelSeeds(normal uint64) uint64 {
	if n, err := strconv.ParseUint(os.Getenv("MODEL_SEEDS"), 10, 64); err == nil {
		return n
	}
	if testing.Short() {
		return normal / 10
	}
	return normal
}

func TestModelNeverTwoLeaders(t *testing.T) {
	seeds := modelSeeds(400)
	check := func(name string, o modelOpts) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o.steps, o.drift = 5000, 0.05
			wins := 0
			for seed := range seeds {
				m := newModel(o, seed)
				if fault := m.run(); fault != "" {
					t.Fatalf("seed %d at %v: %s", seed, m.now, fault)
				}
				wins += m.wins
			}
			// A model in which nobody is ever elected proves nothing.
			if wins < int(seeds) {
				t.Fatalf("only %d elections in %d runs", wins, seeds)
			}
			t.Logf("%d elections and term changes in %d runs", wins, seeds)
		})
	}
	for nodes := 1; nodes <= 5; nodes++ {
		check(fmt.Sprint(nodes), modelOpts{nodes: nodes})
		check(fmt.Sprintf("%d, changing", nodes), modelOpts{nodes: nodes, spare: 2})
	}
	// The quorum counts the twin as a node of its own. If it did not, two
	// processes voting in one node's name could each make up a majority.
	for nodes := 2; nodes <= 5; nodes++ {
		check(fmt.Sprintf("%d, two with one ID", nodes), modelOpts{nodes: nodes, twins: true})
	}
}

// The model has to be able to see the faults it is there to rule out.
func TestModelCatchesBrokenRules(t *testing.T) {
	for name, o := range map[string]modelOpts{
		"voting straight after a restart":         {forgetful: true, drift: 0.05},
		"counting the lease from the last answer": {leaseFromIn: true, drift: 0.05},
		"clocks further apart than the margin":    {drift: 0.4},
		"votes for an ID, not a process":          {oneID: true, twins: true, drift: 0.05},
		"voting straight after becoming eligible": {eager: true, spare: 2, drift: 0.05},
	} {
		t.Run(name, func(t *testing.T) {
			o.nodes, o.steps = 3, 5000
			for seed := range uint64(2000) {
				if fault := newModel(o, seed).run(); fault != "" {
					t.Logf("seed %d: %s", seed, fault)
					return
				}
			}
			t.Fatal("the model did not notice")
		})
	}
}

// Terms come from a clock with steps, so that candidates often ask for the same one.
// No two win it, and when the faults are over the group finds itself a leader that all
// of them follow and vote for.
func TestModelSettles(t *testing.T) {
	seeds := modelSeeds(2000)
	for nodes := 2; nodes <= 5; nodes++ {
		for _, step := range []time.Duration{0, modelLease / 2} {
			for _, spare := range []int{0, 2} {
				t.Run(fmt.Sprintf("%d nodes, %d spare, clock in steps of %v", nodes, spare, step), func(t *testing.T) {
					t.Parallel()
					shared, wins := 0, 0
					for seed := range seeds {
						m := newModel(modelOpts{nodes: nodes, spare: spare, steps: 1000 + int(seed%7)*300, drift: 0.05, follow: true, step: step, slow: seed%2 == 1}, seed)
						fault := m.run()
						if fault == "" {
							fault = m.settle()
						}
						if fault != "" {
							t.Fatalf("seed %d at %v: %s", seed, m.now, fault)
						}
						shared += m.shared
						wins += m.wins
					}
					t.Logf("%d terms won, %d asked for by several", wins, shared)
					if step > 0 && shared < int(seeds)/4 {
						t.Fatal("too few to show anything")
					}
				})
			}
		}
	}
}

func TestModelNoticesWhoIsLeftBehind(t *testing.T) {
	for name, o := range map[string]modelOpts{
		"a term given up is given up for all":               {anyones: true},
		"a leader is not told that a vote is not to be had": {keepsTerm: true},
		"what the last to answer says is not read":          {deaf: true, slow: true},
	} {
		t.Run(name, func(t *testing.T) {
			o.nodes, o.steps, o.drift, o.follow, o.step = 4, 2000, 0.05, true, modelLease/2
			for seed := range uint64(5000) {
				m := newModel(o, seed)
				fault := m.run()
				if fault == "" {
					fault = m.settle()
				}
				if fault != "" {
					t.Logf("seed %d: %s", seed, fault)
					return
				}
			}
			t.Fatal("the model did not notice")
		})
	}
}

// Nodes join a group whose leader renews its lease without waiting for them.
func TestModelNodesJoin(t *testing.T) {
	seeds := modelSeeds(400)
	check := func(name string, o modelOpts) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o.steps, o.drift = 5000, 0.05
			wins := 0
			for seed := range seeds {
				m := newModel(o, seed)
				if fault := m.run(); fault != "" {
					t.Fatalf("seed %d at %v: %s", seed, m.now, fault)
				}
				wins += m.wins
			}
			if wins < int(seeds) {
				t.Fatalf("only %d elections in %d runs", wins, seeds)
			}
		})
	}
	for nodes := 1; nodes <= 3; nodes++ {
		for joins := 1; joins <= 3; joins++ {
			for _, flapping := range []bool{false, true} {
				name := fmt.Sprintf("%d and %d, flapping %v", nodes, joins, flapping)
				// What the nodes see is all there is between them and a second leader.
				for min := 1; min <= nodes; min++ {
					check(fmt.Sprintf("%s, min %d", name, min), modelOpts{nodes: nodes, joins: joins, min: min, lag: modelLease / 3, flapping: flapping})
				}
				// With more than half of them as the minimum it does not matter what they see,
				// so this covers splits as well.
				floor := (nodes+joins)/2 + 1
				check(name+", seeing anything", modelOpts{nodes: nodes, joins: joins, min: floor, lag: 5 * modelLease, blinking: true, flapping: flapping})
				if nodes > 1 {
					check(name+", two with one ID", modelOpts{nodes: nodes, joins: joins, min: floor, lag: 5 * modelLease, blinking: true, flapping: flapping, twins: true})
				}
			}
		}
	}
}

func TestModelCatchesBrokenJoins(t *testing.T) {
	for name, o := range map[string]modelOpts{
		"a newcomer promises nothing": {unbound: true},
	} {
		t.Run(name, func(t *testing.T) {
			o.steps, o.drift, o.min, o.lag = 5000, 0.05, 1, modelLease/3
			for seed := range uint64(20000) {
				o.nodes, o.joins = 1+int(seed%3), 3
				if fault := newModel(o, seed).run(); fault != "" {
					t.Logf("seed %d, %d nodes: %s", seed, o.nodes, fault)
					return
				}
			}
			t.Fatal("the model did not notice")
		})
	}
}

// A leader that nothing is wrong with goes on leading whoever joins, and however often
// that one restarts before it can vote.
func TestModelJoiningTakesNoLead(t *testing.T) {
	for nodes := 1; nodes <= 3; nodes++ {
		for joins := 1; joins <= 3; joins++ {
			for _, restless := range []bool{false, true} {
				t.Run(fmt.Sprintf("%d and %d, restless %v", nodes, joins, restless), func(t *testing.T) {
					for seed := range modelSeeds(200) {
						o := modelOpts{nodes: nodes, min: 1, drift: 0.05, steps: 1, follow: true, lag: modelLease / 3}
						m := newModel(o, seed)
						m.healed = true
						run := func(d time.Duration) (leader int) {
							leader = -1
							for end := m.now + d; m.now < end; {
								if fault := m.run(); fault != "" {
									t.Fatalf("seed %d: %s", seed, fault)
								}
							}
							for i, n := range m.nodes {
								if n.leading && n.lease.valid(m.clock(n)) {
									leader = i
								}
							}
							return leader
						}
						before := run(5 * modelLease)
						if before < 0 {
							t.Fatalf("seed %d: nobody leads", seed)
						}
						term := m.nodes[before].term
						m.joins, m.restless = joins, restless
						for range 200 {
							if l := run(modelLease / 20); l != before {
								t.Fatalf("seed %d: node %d led at %d, then %d (%d nodes)", seed, before, term, l, len(m.nodes))
							}
						}
					}
				})
			}
		}
	}
}
