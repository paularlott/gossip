package lock

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/stretchr/testify/require"
)

// A model of the pool around the real table, pages, figures and recovery rules:
// virtual time, no network, every interleaving at the grain of one message. Commits
// stop halfway, nodes restart, go down, join, are forgotten and replaced, the
// network splits, leaders move to higher terms, one node may always answer last, and old
// pushes arrive late. A grant of a key that somebody still
// has is a failure, unless no node remembers the lock.
//
// MODEL_SEEDS sets how many runs there are of each case, MODEL_LOG=1 prints the end
// of those that fail.

const (
	modelTTL    = 60 * time.Second
	modelSettle = 30 * time.Second // the election's StabilityPeriod
)

type modelNode struct {
	i       int
	id      gossip.NodeID
	min     int // MinClusterSize
	down    bool
	gone    bool // forgotten, for good
	tbl     *table
	synced  bool
	life    int
	inc     uint64
	term    uint64 // highest known
	office  uint64 // the one it was elected at, while it leads
	figures *figures
	group   *groupSize
	members map[int]time.Duration // since when known
	unknown map[int]bool          // heard of, without learning whether they are members
	lost    bool                  // down for good, but not forgotten
	first   bool                  // first life of this ID
	roster  *roster
}

type modelPush struct {
	term uint64
	to   int
	life int
	fig  wireFigure
	e    []replicaEntry
}

type modelClaim struct {
	owner int
	inc   uint64
	tok   Token
	until time.Duration
	by    map[int]int // the nodes known to have it, and their lives; see credit
}

type modelAnswer struct {
	nodeState
	life int
}

type modelRecovery struct {
	start time.Duration
	pages map[int]*modelAsk
	done  map[int]modelAnswer
}

type modelAsk struct {
	cur    pageCursor
	life   int
	synced bool
}

type modelCase struct {
	n, min  int
	most    int  // nodes there may be; min has to be above half of it
	fixed   bool // ExpectedClusterSize is set to n
	mixed   bool // some nodes have a lower minimum
	unseen  bool // nodes also join while others are cut off
	replace bool // a node that is down is lost and replaced by a blank one without being forgotten
	two     bool // blank nodes join on both sides of a split
}

type model struct {
	modelCase
	r      *rand.Rand
	now    time.Duration
	base   time.Time
	ns     []*modelNode
	part   map[int]int // the side of the split each node is on
	leader int         // -1 for none
	slow   int         // the node that is always the last to answer, -1 for none
	term   uint64
	rec    *modelRecovery
	late   []modelPush
	claims map[string]*modelClaim
	newest map[string]Token // of the grants made, by key
	stats  map[string]int
	fail   string
	log    []string
}

func (m *model) logf(f string, a ...any) {
	m.log = append(m.log, fmt.Sprintf("%8.1fs ", m.now.Seconds())+fmt.Sprintf(f, a...))
}

func (m *model) clock() time.Time { return m.base.Add(m.now) }

func (m *model) up(a, b int) bool {
	return m.part[a] == m.part[b] && !m.ns[a].down && !m.ns[b].down
}

func (m *model) reach(a int) (out []int) {
	for i := range m.ns {
		if m.up(a, i) {
			out = append(out, i)
		}
	}
	return out
}

func (m *model) pick(ok func(*modelNode) bool) *modelNode {
	var out []*modelNode
	for _, n := range m.ns {
		if ok(n) {
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out[m.r.Intn(len(out))]
}

func running(n *modelNode) bool { return !n.down }

// baseline is what the election takes for the size of the group.
func (m *model) baseline(n *modelNode) (size int) {
	for _, since := range n.members {
		if m.now-since >= modelSettle {
			size++
		}
	}
	return max(size, 1, m.expected())
}

func (m *model) expected() int {
	if m.fixed {
		return m.n
	}
	return 0
}

func (m *model) quorum(n *modelNode) int {
	return max(n.min, m.baseline(n)/2+1, len(m.reach(n.i))/2+1)
}

// see has n take note of whom it knows of.
func (m *model) see(n *modelNode, extra ...int) {
	var members, unknown []gossip.NodeID
	for i := range n.members {
		members = append(members, m.ns[i].id)
	}
	for _, i := range extra {
		members = append(members, m.ns[i].id)
	}
	for i := range n.unknown {
		unknown = append(unknown, m.ns[i].id)
	}
	n.roster.look(members, unknown)
}

func nobody(gossip.NodeID) bool { return false }

func (m *model) note(n *modelNode, extra ...int) {
	m.see(n, extra...)
	size := len(n.members)
	for _, i := range extra {
		if _, ok := n.members[i]; !ok {
			size++
		}
	}
	n.figures.note(figure{size: max(size, n.group.effective(m.baseline(n))), floor: n.min, fixed: m.expected()})
}

const modelKeep = modelTTL + modelTTL/10

// know has two nodes that are in touch know of each other.
func (m *model) know(a, b int) {
	for _, x := range [][2]int{{a, b}, {b, a}} {
		n := m.ns[x[0]]
		if _, ok := n.members[x[1]]; !ok && !m.ns[x[1]].gone && !n.down && x[0] != x[1] {
			n.members[x[1]] = m.now
			delete(n.unknown, x[1])
			m.note(n)
		}
	}
}

func (m *model) meet(a, b int) {
	for _, x := range [][2]int{{a, b}, {b, a}} {
		n, o := m.ns[x[0]], m.ns[x[1]]
		for i := range o.members {
			if _, ok := n.members[i]; ok || m.ns[i].gone {
				continue
			}
			// Of one that is out of reach the news may come without its metadata.
			if m.up(n.i, i) || m.ns[i].down && m.r.Intn(2) == 0 {
				n.members[i] = m.now
				delete(n.unknown, i)
			} else {
				n.unknown[i] = true
			}
		}
		m.note(n)
	}
}

// start gives n a new process.
func (m *model) start(n *modelNode) {
	n.tbl = newTable(modelTTL)
	n.tbl.nowFn = m.clock
	n.figures, n.group = &figures{nowFn: m.clock}, &groupSize{}
	n.synced, n.down = false, false
	n.life++
	n.inc++
	n.term = 0
	n.members, n.unknown = map[int]time.Duration{n.i: -modelSettle}, map[int]bool{}
	n.roster, n.first = &roster{nowFn: m.clock}, n.life == 1
	for _, i := range m.reach(n.i) { // an election starts with those it sees
		n.members[i] = m.now - modelSettle*time.Duration(m.r.Intn(2))
	}
	for _, i := range m.reach(n.i) {
		m.meet(n.i, i)
	}
}

func (m *model) add(minimum int) *modelNode {
	n := &modelNode{i: len(m.ns), id: gossip.NodeID(uuid.New()), min: minimum}
	m.ns = append(m.ns, n)
	m.start(n)
	return n
}

// stop ends the process of n, and with it what it remembers and holds.
func (m *model) stop(n *modelNode) {
	if n.i == m.leader {
		m.depose()
	}
	n.down = true
	for k, c := range m.claims {
		switch {
		case c.owner == n.i:
			delete(m.claims, k)
		case !m.remembered(k, c): // nobody has it any more, see the README's loss 1
			delete(m.claims, k)
			m.stats["forgotten"]++
		}
	}
}

// remembered reports whether a process has the lock, with its last extension, that
// had it when that was acknowledged, when it was synced or by gossip since. See credit
// for the copies that do not count: the node had answered the leader before, and the
// last of the others restarted before it answered.
func (m *model) remembered(key string, c *modelClaim) bool {
	for i, life := range m.having(key, c) {
		if c.by[i] == life {
			return true
		}
	}
	return false
}

// having returns the running nodes with a copy of the lock, and their lives.
func (m *model) having(key string, c *modelClaim) map[int]int {
	out := map[int]int{}
	for _, n := range m.ns {
		if e := n.tbl.bucket(key)[key]; !n.down && e != nil && e.held && e.token == c.tok && !e.expiresAt.Before(m.base.Add(c.until)) {
			out[n.i] = n.life
		}
	}
	return out
}

func (m *model) depose() {
	if m.leader >= 0 {
		m.ns[m.leader].tbl.relinquishLeadership()
	}
	m.leader, m.rec = -1, nil
}

func (m *model) elect() {
	n := m.pick(running)
	if n == nil {
		return
	}
	voters := m.reach(n.i)
	need := m.quorum(n)
	for _, v := range voters {
		need = max(need, m.quorum(m.ns[v]))
	}
	if len(voters) < need {
		return
	}
	m.depose()
	m.term++
	n.term = m.term
	for _, v := range voters {
		m.know(n.i, v)
	}
	m.r.Shuffle(len(voters), func(a, b int) { voters[a], voters[b] = voters[b], voters[a] })
	for k, v := range voters { // those who voted know of it, the others may not yet
		if k < need || m.r.Intn(2) == 0 {
			m.ns[v].term = m.term
		}
	}
	m.leader, n.office = n.i, m.term
	m.logf("n%d elected at %d by %v", n.i, m.term, voters)
	n.tbl.assumeLeadership(m.term)
	m.rec = &modelRecovery{start: m.now, pages: map[int]*modelAsk{}, done: map[int]modelAnswer{}}
}

// raise has the leader move to a higher term while it goes on leading, for a voter
// that knows of one. The others hear of it sooner or later.
func (m *model) raise() {
	if m.leader < 0 {
		return
	}
	l := m.ns[m.leader]
	peers := m.reach(m.leader)
	if len(peers) < m.quorum(l) {
		return
	}
	m.term++
	l.term = m.term
	for _, i := range peers {
		if m.r.Intn(2) == 0 {
			m.ns[i].term = m.term
		}
	}
	m.stats["raises"]++
	m.logf("n%d moves up to %d, elected at %d", l.i, l.term, l.office)
}

func (m *model) state(n *modelNode) modelAnswer {
	size := n.group.effective(m.baseline(n))
	m.see(n)
	st := modelAnswer{life: n.life, nodeState: nodeState{first: n.first, tracks: true, seen: n.roster.list(modelKeep, nobody), synced: n.synced, size: size, quorum: max(m.quorum(n), size/2+1), settled: true}}
	for i, since := range n.members {
		st.members = append(st.members, m.ns[i].id)
		st.settled = st.settled && m.now-since >= modelSettle
	}
	for i := range n.unknown {
		st.unknown = append(st.unknown, m.ns[i].id)
	}
	return st
}

// recover takes one page from one node, and opens when that is enough.
func (m *model) recover() {
	if m.leader < 0 || m.rec == nil {
		return
	}
	l := m.ns[m.leader]
	peers := m.reach(m.leader)
	i := peers[m.r.Intn(len(peers))]
	m.know(l.i, i)
	for _, j := range peers { // the slow one's answer comes after all others
		if i == m.slow && j != i && j != m.leader && m.rec.done[j].life != m.ns[j].life {
			return
		}
	}
	if n := m.ns[i]; n != l && m.rec.done[i].life != n.life {
		a := m.rec.pages[i]
		if a == nil || a.life != n.life {
			a = &modelAsk{life: n.life, synced: true}
			m.rec.pages[i] = a
		}
		m.note(n, l.i)
		n.figures.learn(modelKeep, l.figures.current())
		es, next, done := n.tbl.page(a.cur, 100+m.r.Intn(800), false)
		a.synced = a.synced && n.synced
		l.tbl.applyAll(es)
		a.cur = next
		if done {
			st := m.state(n)
			st.synced = a.synced
			m.rec.done[i] = st
			l.figures.learn(modelKeep, n.figures.list(modelKeep)...)
		}
	}
	m.rec.done[m.leader] = m.state(l)
	r := recovery{answered: len(m.rec.done), ownFigure: m.quorum(l), timedOut: m.now-m.rec.start >= modelKeep}
	known, missing, unknown := map[gossip.NodeID]bool{}, map[gossip.NodeID]bool{}, map[gossip.NodeID]bool{}
	for i := range m.rec.done {
		known[m.ns[i].id] = true
	}
	for _, st := range m.rec.done {
		if st.synced {
			r.synced++
			r.settled = r.settled || st.settled
		}
		for _, id := range st.members {
			if !known[id] {
				missing[id] = true
			}
		}
		for _, id := range st.unknown {
			if !known[id] {
				unknown[id] = true
			}
		}
		r.size, r.majority = max(r.size, st.size), max(r.majority, st.quorum)
	}
	for _, i := range peers {
		if !known[m.ns[i].id] {
			r.unanswered++
			missing[m.ns[i].id] = true
		}
	}
	r.missing, r.unknown = len(missing), len(unknown)
	m.note(l)
	r.bound(l.figures.list(modelKeep))
	answered := map[gossip.NodeID]nodeState{}
	for i, st := range m.rec.done {
		answered[m.ns[i].id] = st.nodeState
		l.roster.learn(modelKeep, st.seen)
	}
	r.count(answered, l.roster.list(modelKeep, nobody))
	if !r.complete() {
		return
	}
	switch {
	case r.synced >= r.majority:
		m.stats["majority"]++
	case r.replaced() && r.synced < r.enough():
		m.stats["replaced alone"]++
	case r.synced == 0 && r.known():
		m.stats["cold"]++
		m.claims = map[string]*modelClaim{} // loss 1 again
	case r.known() && (r.unanswered > 0 || r.missing > 0 || !r.settled || r.answered < r.size):
		m.stats["counted"]++
	case r.known():
		m.stats["all"]++
	default:
		m.stats["waited"]++
	}
	m.logf("n%d opens term %d: %+v", l.i, l.term, r)
	m.rec = nil
	l.group.learn(r.size, m.baseline(l))
	l.synced = true
	l.tbl.open(l.office)
}

// commit pushes to random peers, any of which may fail, and reports whether enough
// have acknowledged.
func (m *model) commit(e ...replicaEntry) bool {
	l := m.ns[m.leader]
	m.note(l)
	need, acks := m.quorum(l), 1
	order := m.r.Perm(len(m.ns))
	if at := slices.Index(order, m.slow); at >= 0 {
		order = append(slices.Delete(order, at, at+1), m.slow)
	}
	for _, i := range order {
		if i == l.i || m.ns[i].gone {
			continue
		}
		p := modelPush{l.term, i, m.ns[i].life, l.figures.current(), e}
		if m.up(l.i, i) && m.r.Intn(5) > 0 {
			if m.apply(p) && m.r.Intn(10) > 0 {
				acks++
			}
		} else if m.r.Intn(2) == 0 {
			m.late = append(m.late, p)
		}
		if acks >= need && m.r.Intn(3) > 0 {
			break
		}
	}
	return acks >= need
}

func (m *model) apply(p modelPush) bool {
	n := m.ns[p.to]
	if n.down || p.life != n.life || p.term < n.term {
		return false
	}
	if m.leader >= 0 {
		m.know(m.leader, n.i)
	}
	n.figures.learn(modelKeep, p.fig)
	n.tbl.applyAll(p.e)
	return true
}

// operate has the leader do one thing with one key.
func (m *model) operate() {
	l := m.ns[m.leader]
	key := fmt.Sprint("k", m.r.Intn(6))
	c := m.claims[key]
	ttl := time.Duration(1+m.r.Intn(59)) * time.Second
	switch y := m.r.Intn(10); {
	case y < 5 || c == nil:
		o := m.pick(running)
		id := m.r.Uint64()
		tok, changed, reason := l.tbl.acquire(l.office, key, claim{o.id, o.inc, id}, ttl)
		if reason != "" {
			return
		}
		if !m.commit(changed...) {
			m.stats["not durable"]++
			if m.r.Intn(2) == 0 {
				if e, ok := l.tbl.cancel(key, id); ok {
					m.commit(e)
				}
			}
			return
		}
		l.tbl.confirm(key, tok)
		if c != nil && c.until > m.now && !(c.owner == o.i && c.inc < o.inc) {
			m.fail = fmt.Sprintf("%s granted to n%d (%s) at %v while n%d has it until %v (%s)", key, o.i, tok, m.now, c.owner, c.until, c.tok)
			return
		}
		if last := m.newest[key]; !tok.After(last) {
			m.fail = fmt.Sprintf("%s granted as %s after %s", key, tok, last)
			return
		}
		m.newest[key] = tok
		m.stats["grants"]++
		c = &modelClaim{owner: o.i, inc: o.inc, tok: tok, until: m.now + ttl}
		c.by = m.having(key, c)
		m.claims[key] = c
		m.logf("%s granted to n%d as %s for %v by n%d, held by %v", key, o.i, tok, ttl, m.leader, c.by)
	case y < 8:
		delete(m.claims, key)
		if e, ok, _ := l.tbl.release(key, c.tok); ok && !e.Token.IsZero() {
			m.commit(e)
		}
	default:
		if e, ok, _ := l.tbl.extend(key, c.tok, ttl); ok && m.commit(e) {
			c.until = max(c.until, m.now+ttl)
			c.by = m.having(key, c)
		}
	}
}

// catchUp has a node take the leader's state, while other things go on.
func (m *model) catchUp() {
	n := m.pick(func(n *modelNode) bool { return !n.down && !n.synced })
	if n == nil || m.leader < 0 || m.rec != nil || !m.up(m.leader, n.i) {
		return
	}
	l := m.ns[m.leader]
	office, life := l.office, n.life
	for cur := (pageCursor{}); ; {
		m.note(l, n.i)
		es, next, done := l.tbl.page(cur, 100+m.r.Intn(500), true)
		n.tbl.applyAll(es)
		if done {
			n.figures.learn(modelKeep, l.figures.list(modelKeep)...)
			n.group.learn(l.group.effective(m.baseline(l)), m.baseline(n))
			n.roster.learn(modelKeep, l.roster.list(modelKeep, nobody))
			n.synced, n.term = true, max(n.term, office)
			m.logf("n%d is synced", n.i)
			return
		}
		cur = next
		if m.r.Intn(3) == 0 {
			m.step()
		}
		if m.leader != l.i || m.rec != nil || l.office != office || n.life != life || n.down || n.synced || m.fail != "" || !m.up(l.i, n.i) {
			return
		}
	}
}

// change has nodes restart, go, come back, join or be replaced.
func (m *model) change() {
	n := m.pick(func(n *modelNode) bool { return !n.gone })
	split := false
	for i := range m.ns {
		split = split || (!m.ns[i].down && m.part[i] != 0)
	}
	members := 0
	for _, x := range m.ns {
		if !x.gone && !x.lost {
			members++
		}
	}
	switch x := m.r.Intn(10); {
	case n.lost && x < 9:
	case x < 5 || n.down && x < 7:
		if !n.down {
			m.stop(n)
		}
		m.start(n)
		m.stats["restarts"]++
		m.logf("n%d restarts", n.i)
	case x < 7:
		m.stop(n)
		m.logf("n%d goes down", n.i)
	case split && m.two && x < 9:
		// a blank node on each side of the split, each in place of one on the other side
		for side := range 2 {
			var here []int
			for i, o := range m.ns {
				if !o.down && !o.gone && m.part[i] == side {
					here = append(here, i)
				}
			}
			if len(here) == 0 {
				continue
			}
			nn := &modelNode{i: len(m.ns), id: gossip.NodeID(uuid.New()), min: m.minimum()}
			m.ns = append(m.ns, nn)
			m.part[nn.i] = side
			m.start(nn)
			m.stats["joins"]++
			m.logf("n%d joins side %d", nn.i, side)
		}
	case split && !m.unseen: // see the README's loss 3
	case m.replace && n.down && !n.lost && x < 9:
		n.lost = true
		nn := m.add(m.minimum())
		m.stats["replaced"]++
		m.logf("n%d is lost, n%d takes its place", n.i, nn.i)
	case x < 9 && members < m.most:
		n := m.add(m.minimum())
		m.stats["joins"]++
		m.logf("n%d joins", n.i)
	case n.lost || members > m.min && (n.down || (x == 9 && members > m.n)):
		if !n.down {
			m.stop(n)
		}
		wasLost := n.lost
		n.gone = true
		for _, o := range m.ns {
			if !o.down {
				m.see(o)
			}
			delete(o.members, n.i)
			delete(o.unknown, n.i)
			if !o.down {
				m.note(o)
			}
		}
		m.stats["forgets"]++
		m.logf("n%d is forgotten", n.i)
		if m.r.Intn(2) == 0 && !wasLost {
			n := m.add(m.minimum())
			m.stats["joins"]++
			m.logf("n%d replaces it", n.i)
		}
	}
}

func (m *model) minimum() int {
	if m.mixed && m.r.Intn(2) == 0 {
		return m.min - 1
	}
	return m.min
}

func (m *model) step() {
	switch x := m.r.Intn(100); {
	case x < 40 && m.leader >= 0 && m.rec == nil:
		m.operate()
	case x < 65:
		m.recover()
	case x < 72: // gossip
		a, b := m.pick(running), m.pick(running)
		if a != nil && m.up(a.i, b.i) {
			b.tbl.applyAll(a.tbl.sample(1 + m.r.Intn(8)))
			m.meet(a.i, b.i)
			if m.leader >= 0 && m.up(m.leader, b.i) {
				b.term = max(b.term, m.ns[m.leader].term)
			}
		}
	case x < 78 && len(m.late) > 0:
		i := m.r.Intn(len(m.late))
		m.apply(m.late[i])
		m.late = slices.Delete(m.late, i, i+1)
	case x < 84:
		m.catchUp()
	case x < 87:
		m.change()
	case x < 90:
		m.depose()
		m.elect()
	case x < 92:
		sides := 1 + m.r.Intn(2)
		for i := range m.ns {
			m.part[i] = m.r.Intn(sides)
		}
		m.logf("split %v", m.part)
		if m.leader >= 0 && len(m.reach(m.leader)) < m.quorum(m.ns[m.leader]) {
			m.depose()
		}
	case x < 95:
		clear(m.part)
	case x < 99:
		m.now += time.Duration(m.r.Intn(3000)) * time.Millisecond
	default:
		if m.r.Intn(4) == 0 {
			m.now += time.Duration(m.r.Intn(70)) * time.Second
		}
		for _, n := range m.ns {
			n.tbl.reap()
			if !n.down {
				m.note(n)
			}
		}
	}
	if m.leader < 0 && m.r.Intn(4) == 0 {
		m.elect()
	}
	if m.r.Intn(50) == 0 {
		m.raise()
	}
	m.credit()
}

// credit counts a copy that came by gossip too, unless it came to a node which had
// begun to answer the recovery under way: the leader may not get to see it there.
func (m *model) credit() {
	for k, c := range m.claims {
		for i, life := range m.having(k, c) {
			if m.rec != nil {
				if a := m.rec.pages[i]; a != nil && a.life == life {
					continue
				}
			}
			c.by[i] = life
		}
	}
}

func runModel(tc modelCase, seed int64, steps int, stats map[string]int) string {
	m := &model{modelCase: tc, r: rand.New(rand.NewSource(seed)), base: time.Now(), now: time.Hour, leader: -1, slow: -1,
		claims: map[string]*modelClaim{}, newest: map[string]Token{}, stats: stats, part: map[int]int{}}
	for range tc.n {
		m.add(m.minimum())
	}
	if seed%3 == 0 {
		m.slow = 0
	}
	for _, n := range m.ns {
		for i := range n.members {
			n.members[i] = 0
		}
	}
	for range steps {
		m.step()
		if m.fail != "" {
			if os.Getenv("MODEL_LOG") != "" {
				for _, x := range m.log[max(0, len(m.log)-60):] {
					fmt.Println(x)
				}
			}
			return m.fail
		}
	}
	return ""
}

// modelRuns runs the case with many seeds and returns those that failed.
func modelRuns(t *testing.T, tc modelCase) (bad []string) {
	t.Helper()
	seeds, _ := strconv.Atoi(os.Getenv("MODEL_SEEDS"))
	if seeds == 0 {
		seeds = 150
	}
	stats := map[string]int{}
	for s := range seeds {
		if f := runModel(tc, int64(s), 3000, stats); f != "" {
			bad = append(bad, fmt.Sprintf("seed %d: %s", s, f))
		}
	}
	what := ""
	for _, k := range slices.Sorted(maps.Keys(stats)) {
		what += fmt.Sprintf(" %s %d,", k, stats[k])
	}
	t.Logf("%d runs, %d failed:%s", seeds, len(bad), what)
	return bad
}

func TestModel(t *testing.T) {
	for _, tc := range []modelCase{
		{n: 3, min: 2, most: 3},
		{n: 3, min: 3, most: 5},
		{n: 4, min: 3, most: 5},
		{n: 5, min: 3, most: 5},
		{n: 5, min: 4, most: 7},
	} {
		// The promise of a fixed group is kept in the second case, and in the third
		// broken in ways that the nodes can see.
		kept, broken := tc, tc
		kept.fixed, broken.fixed = true, true
		kept.most = tc.n
		cases := []modelCase{tc, kept}
		if broken != kept {
			cases = append(cases, broken)
		}
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%d of at most %d nodes, minimum %d, fixed=%v", tc.n, tc.most, tc.min, tc.fixed), func(t *testing.T) {
				t.Parallel()
				bad := modelRuns(t, tc)
				require.Empty(t, bad[:min(len(bad), 3)])
			})
		}
	}
}

// How much is lost in the cases that the README excludes: nodes that join unseen by
// others, or minimums that differ. Not a test; run it to compare rules.
func TestModelOutsideTheContract(t *testing.T) {
	if os.Getenv("MODEL_OUTSIDE") == "" {
		t.Skip("set MODEL_OUTSIDE")
	}
	for _, tc := range []modelCase{
		{n: 4, min: 3, most: 5, unseen: true},
		{n: 5, min: 3, most: 5, unseen: true},
		{n: 5, min: 4, most: 7, unseen: true},
		{n: 4, min: 3, most: 5, unseen: true, fixed: true},
		{n: 5, min: 4, most: 7, unseen: true, fixed: true},
		{n: 3, min: 3, most: 3, mixed: true, fixed: true},
		{n: 5, min: 4, most: 5, mixed: true, fixed: true},
		{n: 2, min: 2, most: 3, fixed: true, replace: true, unseen: true},
		{n: 4, min: 3, most: 5, fixed: true, replace: true, unseen: true},
		{n: 2, min: 2, most: 2, fixed: true, two: true},
		{n: 4, min: 3, most: 4, fixed: true, two: true},
	} {
		t.Run(fmt.Sprintf("%+v", tc), func(t *testing.T) {
			t.Parallel()
			for _, f := range modelRuns(t, tc) {
				t.Log(f)
			}
		})
	}
}

// Nodes are lost and blank ones take their place, without the lost ones being forgotten,
// which come back in some cases, restart in others, and are replaced again.
func TestModelReplacedNodes(t *testing.T) {
	for _, tc := range []modelCase{
		{n: 2, min: 2, most: 2},
		{n: 3, min: 2, most: 3},
		{n: 3, min: 3, most: 3},
		{n: 4, min: 3, most: 4},
		{n: 5, min: 3, most: 5},
		{n: 5, min: 4, most: 5},
		{n: 4, min: 3, most: 5}, // the promise is broken where all can see
		{n: 5, min: 4, most: 7},
		{n: 3, min: 3, most: 3, mixed: true},
	} {
		tc.fixed, tc.replace = true, true
		t.Run(fmt.Sprintf("%d of at most %d nodes, minimum %d, mixed=%v", tc.n, tc.most, tc.min, tc.mixed), func(t *testing.T) {
			t.Parallel()
			bad := modelRuns(t, tc)
			require.Empty(t, bad[:min(len(bad), 3)])
		})
	}
}
