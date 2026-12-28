package gossip

import (
	"sync"
	"sync/atomic"

	"github.com/paularlott/gossip/hlc"
)

type NodeState uint8

const (
	NodeUnknown NodeState = iota
	NodeAlive
	NodeSuspect
	NodeDead
	NodeLeaving
	NodeRemoved
)

func (ns NodeState) String() string {
	switch ns {
	case NodeUnknown:
		return "Unknown"
	case NodeAlive:
		return "Alive"
	case NodeSuspect:
		return "Suspect"
	case NodeDead:
		return "Dead"
	case NodeLeaving:
		return "Leaving"
	case NodeRemoved:
		return "Removed"
	default:
		return "Unknown"
	}
}

// Struct to hold our view of the state of a node within the cluster
type Node struct {
	ID                 NodeID
	advertiseAddr      string        // Raw advertise address (may contain SRV records, URLs, etc.)
	address            Address       // Resolved address (IP/Port or URL) - resolved locally when needed
	observedState      NodeState     // The local view of the node's state
	observedStateTime  hlc.Timestamp // Local timestamp for the node's state (updated by the node)
	lastMessageTime    hlc.Timestamp // When we last received any message from this node (passive liveness check)
	tags               []string      // Tags for tag-based message routing (immutable after creation)
	Metadata           MetadataReader
	metadata           *Metadata
	ProtocolVersion    uint16
	ApplicationVersion string
	keyWindow          atomic.Uint32 // the encryption key window the node advertises (0: it reads only the original format)
	caps               atomic.Uint32 // the capabilities the node advertises (capKeepsConnections, capOneWayOnPooled)
	left               bool          // it has announced that it is leaving, and has not been alive since
	leaveSent          hlc.Timestamp // when it sent the newest message saying so, by its own clock
	checking           atomic.Bool   // a health check of the node is queued or under way
	mu                 sync.RWMutex  // Protects observedState, lastMessageTime, address, left and leaveSent
}

// newNode creates a new node with optional tags
// Use newNode(id, addr) for no tags, or newNode(id, addr, tags...) for tags
func newNode(id NodeID, advertiseAddr string, tags ...string) *Node {
	metadata := NewMetadata()

	now := hlc.Now()
	n := &Node{
		ID:                id,
		advertiseAddr:     advertiseAddr,
		address:           Address{}, // Empty until resolved
		observedState:     NodeAlive,
		observedStateTime: now,
		lastMessageTime:   now,
		tags:              tags,
		Metadata:          metadata,
		metadata:          metadata,
	}

	return n
}

// newNodeWithTags is deprecated, use newNode with variadic tags instead
// Kept for backward compatibility during transition
func newNodeWithTags(id NodeID, advertiseAddr string, tags []string) *Node {
	return newNode(id, advertiseAddr, tags...)
}

func (n *Node) updateLastActivity() {
	n.mu.Lock()
	n.lastMessageTime = hlc.Now()
	n.mu.Unlock()
}

func (n *Node) getLastActivity() hlc.Timestamp {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.lastMessageTime
}

func (node *Node) GetObservedState() NodeState {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.observedState
}

func (node *Node) DeadOrLeft() bool {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.observedState == NodeDead || node.observedState == NodeLeaving
}

// HasLeft reports whether the node has announced that it is leaving and has not been
// alive since. It stays so when the node goes from leaving to dead.
func (node *Node) HasLeft() bool {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.left
}

// metadataKnown reports whether the node's metadata was ever received. Every node has
// some timestamp on it, also with nothing in it.
func (node *Node) metadataKnown() bool { return node.metadata.GetTimestamp() != 0 }

// exchangeState is what is told to others about the node.
func (node *Node) exchangeState() exchangeNodeState {
	node.mu.RLock()
	s := exchangeNodeState{ID: node.ID, AdvertiseAddr: node.advertiseAddr, State: node.observedState, StateTimestamp: node.observedStateTime, Left: node.left}
	node.mu.RUnlock()
	if ts := node.metadata.GetTimestamp(); ts != 0 {
		s.Metadata, s.MetadataTimestamp = node.metadata.GetAll(), ts
	}
	return s
}

func (node *Node) Alive() bool {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.observedState == NodeAlive
}

func (node *Node) Suspect() bool {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.observedState == NodeSuspect
}

// Routable reports whether the node is worth sending to: alive, or suspect
// (a suspect node is usually just slow and is still being probed). Leaving,
// dead and removed nodes are not routable. This is the state set node groups
// and tag lookups draw from.
func (node *Node) Routable() bool {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.observedState == NodeAlive || node.observedState == NodeSuspect
}

func (node *Node) Removed() bool {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.observedState == NodeRemoved
}

// GetAddress returns a copy of the node's resolved address (thread-safe)
func (node *Node) GetAddress() Address {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.address
}

// SetAddress sets the node's resolved address (thread-safe)
func (node *Node) SetAddress(addr Address) {
	node.mu.Lock()
	defer node.mu.Unlock()
	node.address = addr
}

// ClearAddress clears the node's resolved address (thread-safe)
func (node *Node) ClearAddress() {
	node.mu.Lock()
	defer node.mu.Unlock()
	node.address.Clear()
}

// IsAddressEmpty checks if the node's address is empty (thread-safe)
func (node *Node) IsAddressEmpty() bool {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.address.IsEmpty()
}

// AdvertiseAddr returns the node's advertise address string
func (node *Node) AdvertisedAddr() string {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.advertiseAddr
}

// SetAdvertisedAddr updates the node's advertised address.
func (node *Node) SetAdvertisedAddr(addr string) {
	node.mu.Lock()
	defer node.mu.Unlock()
	node.advertiseAddr = addr
}

// updateAdvertisedAddr takes the address a node gave for itself and reports whether it differs from the one held; the
// address resolved from the old one is then dropped, so the next send resolves the new one. An empty address (a
// message from a node that sends none) changes nothing.
func (node *Node) updateAdvertisedAddr(addr string) bool {
	node.mu.Lock()
	defer node.mu.Unlock()
	if addr == "" || addr == node.advertiseAddr {
		return false
	}
	node.advertiseAddr = addr
	node.address.Clear()
	return true
}

// noteLeavingLocked keeps track of an announced departure through a change to newState, and reports whether to make
// that change at all: a node that left and has been moved to dead since does not go back to leaving, however often it
// says so (it left the cluster but still runs), or it would never be retired. Caller holds mu.
func (node *Node) noteLeavingLocked(newState NodeState) bool {
	switch newState {
	case NodeLeaving:
		if node.left && node.observedState == NodeDead {
			return false
		}
		node.left = true
	case NodeAlive:
		node.left, node.leaveSent = false, 0
	}
	return true
}

// saidLeaving records a message in which the node says that it is leaving.
func (node *Node) saidLeaving(sent hlc.Timestamp) {
	node.mu.Lock()
	defer node.mu.Unlock()
	if sent.After(node.leaveSent) {
		node.leaveSent = sent
	}
}

// saidBeforeLeaving reports whether a message sent then is older than the node's announcement that it is leaving.
// Messages take different ways through the cluster, so one from before can arrive after it.
func (node *Node) saidBeforeLeaving(sent hlc.Timestamp) bool {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return sent.Before(node.leaveSent)
}

// GetObservedStateTime returns the timestamp associated with the current observed state.
func (node *Node) GetObservedStateTime() hlc.Timestamp {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.observedStateTime
}

// GetStateSnapshot returns the node state and its timestamp atomically.
func (node *Node) GetStateSnapshot() (NodeState, hlc.Timestamp) {
	node.mu.RLock()
	defer node.mu.RUnlock()
	return node.observedState, node.observedStateTime
}

// GetTags returns a copy of the node's tags.
// Tags are immutable (set at node creation), but we return a defensive copy
// to prevent accidental modification by callers.
// Note: For performance-critical paths, consider using HasTag() instead of GetTags()
func (node *Node) GetTags() []string {
	if node.tags == nil {
		return []string{}
	}
	// Return a copy to prevent external modification
	tagsCopy := make([]string, len(node.tags))
	copy(tagsCopy, node.tags)
	return tagsCopy
}

// HasTag returns true if the node has the specified tag
func (node *Node) HasTag(tag string) bool {
	for _, t := range node.tags {
		if t == tag {
			return true
		}
	}
	return false
}
