package leader

import (
	"slices"
	"sync"
	"time"

	"github.com/paularlott/gossip"
)

// members remembers which nodes make up the group. Unlike the baseline, which is
// a number and follows what is alive, it only loses a node that has said that it
// leaves, or that an operator has declared gone.
type members struct {
	mu     sync.Mutex
	byID   map[gossip.NodeID]bool // false once it has left
	newest time.Time              // when the last one never seen before turned up
}

func (m *members) see(id gossip.NodeID, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, known := m.byID[id]; !known {
		if m.byID == nil {
			m.byID = make(map[gossip.NodeID]bool)
		}
		m.newest = now
	}
	m.byID[id] = true // perhaps back
}

// leave takes a node out. It returns how many are left, and whether the node was in.
func (m *members) leave(id gossip.NodeID) (left int, was bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if was = m.byID[id]; was {
		m.byID[id] = false
	}
	for _, in := range m.byID {
		if in {
			left++
		}
	}
	return left, was
}

func (m *members) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byID = nil
}

func (m *members) list() (ids []gossip.NodeID, newest time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, in := range m.byID {
		if in {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b gossip.NodeID) int { return slices.Compare(a[:], b[:]) })
	return ids, m.newest
}

// observe takes note of who is there, for the baseline and for Members.
func (le *LeaderElection) observe() {
	le.observing.Lock()
	defer le.observing.Unlock()
	now := time.Now()
	eligible := le.getEligibleNodes()
	le.lock.Lock()
	le.newcomers.observe(nodeIDs(eligible), le.leadingLocked(), le.clock().mono, le.config.LeaderTimeout,
		func(id gossip.NodeID) bool { return le.cluster.GetNode(id) != nil })
	waiting := le.newcomers.list()
	le.lock.Unlock()
	le.baseline.Observe(slices.DeleteFunc(slices.Clone(eligible), func(n *gossip.Node) bool {
		return slices.Contains(waiting, n.ID)
	}), now)
	for _, n := range eligible {
		le.members.see(n.ID, now)
	}
	// Those that this node has only heard of, and never met, belong to it too. When
	// not even their metadata has come with the news, Members reports them as unknown.
	for _, n := range le.cluster.Nodes() {
		switch s := n.GetObservedState(); {
		case n.HasLeft():
			le.members.leave(n.ID)
		case (s == gossip.NodeSuspect || s == gossip.NodeDead) && le.eligible(n):
			le.members.see(n.ID, now)
		}
	}
}

// Members returns the eligible nodes that this one has known since it started,
// alive or not, without those that left or were forgotten (ForgetNode).
//
// unknown are those that may belong to the group as well: this node has heard of them,
// but was never in touch and does not know their metadata.
//
// settled reports whether they can be taken for the whole group: no node that was
// not known before has turned up for StabilityPeriod, or there are no more than
// Config.ExpectedClusterSize. This node can still be wrong about it, when it has
// been cut off from the others while they took in a new one.
func (le *LeaderElection) Members() (ids, unknown []gossip.NodeID, settled bool) {
	ids, newest := le.members.list()
	if len(ids) == 0 {
		return nil, nil, false
	}
	for _, id := range le.cluster.UnknownNodes() {
		if !slices.Contains(ids, id) {
			unknown = append(unknown, id)
		}
	}
	return ids, unknown, len(ids) <= le.baseline.Floor() || time.Since(newest) >= le.stability
}

// Outsider reports whether the node is known not to be eligible: it is in the node list
// with its metadata, which does not match Config.MetadataCriteria.
func (le *LeaderElection) Outsider(id gossip.NodeID) bool {
	n := le.cluster.GetNode(id)
	return n != nil && !le.eligible(n) && !slices.Contains(le.cluster.UnknownNodes(), id)
}
