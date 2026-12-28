package lock

import (
	"sync"
	"time"

	"github.com/paularlott/gossip"
)

// roster remembers by ID who may have been given a lock that can still be held: the
// nodes that were members of the group, or may have been, within the time that a figure
// counts. One that has left or was forgotten since is still among them.
type roster struct {
	mu     sync.Mutex
	member map[gossip.NodeID]time.Time // when last known as a member
	heard  map[gossip.NodeID]time.Time // when last heard of, without learning whether it is one

	// Those of this node's last look. One that is missing at the next was there until then.
	lastMembers, lastHeard []gossip.NodeID

	nowFn func() time.Time // time.Now unless a test has its own
}

// wireSeen is an entry of a roster as told to another node.
type wireSeen struct {
	ID    gossip.NodeID `msgpack:"i" json:"i"`
	Heard bool          `msgpack:"h,omitempty" json:"h,omitempty"` // perhaps not a member
	AgeMs int64         `msgpack:"a" json:"a"`                     // rounded down
}

func (r *roster) time() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

func (r *roster) at(id gossip.NodeID, heard bool, at time.Time) {
	m := &r.member
	if heard {
		m = &r.heard
	}
	if *m == nil {
		*m = make(map[gossip.NodeID]time.Time)
	}
	if at.After((*m)[id]) {
		(*m)[id] = at
	}
}

// look takes note of all that this node takes for members, or for possible ones, and of
// those that it did until now. Looks may be far apart, so when a node goes the last one
// that it was in does not do: it may have been given a lock since.
func (r *roster) look(members, heard []gossip.NodeID) {
	r.mu.Lock()
	was, wasHeard := r.lastMembers, r.lastHeard
	r.lastMembers, r.lastHeard = members, heard
	r.mu.Unlock()
	r.see(was, wasHeard)
	r.see(members, heard)
}

// see takes note of some that are members, or may be, now.
func (r *roster) see(members, heard []gossip.NodeID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.time()
	for _, id := range members {
		r.at(id, false, now)
	}
	for _, id := range heard {
		r.at(id, true, now)
	}
}

// learn takes over what another node knows.
func (r *roster) learn(keep time.Duration, told []wireSeen) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.time()
	for _, w := range told {
		age := time.Duration(min(max(w.AgeMs, 0), keep.Milliseconds()+1)) * time.Millisecond
		r.at(w.ID, w.Heard, now.Add(-age))
	}
}

// list returns those of the time keep, up to now. One that was only heard of and has
// turned out not to belong to the group, by outside, is left out: in a cluster of several
// groups a node that joins hears of all the others before it knows what they are.
func (r *roster) list(keep time.Duration, outside func(gossip.NodeID) bool) (out []wireSeen) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.time()
	for id, at := range r.member {
		if age := now.Sub(at); age > keep {
			delete(r.member, id)
		} else {
			out = append(out, wireSeen{ID: id, AgeMs: age.Milliseconds()})
		}
	}
	for id, at := range r.heard {
		_, member := r.member[id]
		switch age := now.Sub(at); {
		case age > keep:
			delete(r.heard, id)
		case !member && !outside(id):
			out = append(out, wireSeen{ID: id, Heard: true, AgeMs: age.Milliseconds()})
		}
	}
	return out
}

// Outsiders is implemented by a Leadership that can tell that a node does not belong to
// the group, as *leader.LeaderElection does. Without it any node heard of may.
type Outsiders interface {
	// Outsider reports whether the node is known not to be eligible. One of which
	// that is not known is not an outsider.
	Outsider(id gossip.NodeID) bool
}

func (p *Pool) outsider(id gossip.NodeID) bool {
	o, ok := p.leadership.(Outsiders)
	return ok && o.Outsider(id)
}

// opened has the pools that nodes with a new ID have had in this process. It outlives
// them, and their clusters: a pool that is closed and made again has forgotten what the
// one before acknowledged, so it is not the first.
var opened = struct {
	sync.Mutex
	names map[openedPool]bool
}{names: make(map[openedPool]bool)}

type openedPool struct {
	node gossip.NodeID
	name string
}

// isFirst reports whether no pool of this name can ever have run under this node's ID
// before, in this process or an earlier one. Such a pool has forgotten nothing.
func isFirst(cluster *gossip.Cluster, name string) bool {
	if !cluster.NodeIDIsNew() {
		return false
	}
	key := openedPool{cluster.LocalNode().ID, name}
	opened.Lock()
	defer opened.Unlock()
	if opened.names[key] {
		return false
	}
	opened.names[key] = true
	return true
}
