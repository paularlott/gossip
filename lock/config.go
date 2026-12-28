package lock

import (
	"time"

	"github.com/paularlott/gossip"
)

// Message types for the lock protocol, allocated from the library's central
// reserved registry in packet.go (lock block: ReservedMsgsStart+10..+17).
const (
	lockAcquireMsg     = gossip.LockAcquireMsg
	lockReleaseMsg     = gossip.LockReleaseMsg
	lockExtendMsg      = gossip.LockExtendMsg
	lockQueryMsg       = gossip.LockQueryMsg
	lockReplicaPushMsg = gossip.LockReplicaPushMsg
	lockReplicaGossip  = gossip.LockReplicaGossipMsg
	lockStateQueryMsg  = gossip.LockStateQueryMsg
	lockCancelMsg      = gossip.LockCancelMsg
)

// Config holds configuration for a lock pool.
type Config struct {
	// Name identifies this pool. All nodes participating in the same logical
	// pool must use the same name. Multiple pools with different names can
	// coexist on one cluster. Default: "default".
	Name string

	// MinTTL is the shortest lock duration accepted. Default: 1s.
	MinTTL time.Duration

	// MaxTTL is the longest lock duration accepted. It bounds how long a lock
	// orphaned by a crash can stay wedged, and how long release tombstones
	// must be retained before garbage collection, and how long a leader may have
	// to wait that cannot tell what was locked before (see RecoveryTimeout), so
	// keep it no longer than the locks need. It must be the same on every node:
	// lower it only with all of them stopped. Default: 30s.
	MaxTTL time.Duration

	// RetryInterval is the delay between attempts in the blocking Acquire.
	// Default: 50ms.
	RetryInterval time.Duration

	// WriteReplicas is W: the number of nodes — the leader included — that
	// must hold a lock mutation before it is acknowledged to the caller.
	// Default: 0, a majority of the group.
	//
	// Every mutation (acquire, release, extend) is pushed to peers in
	// parallel and the operation fails closed if the required acks do not
	// arrive within ReplicationTimeout.
	//
	//   0 = a majority of the group (default): the election's WriteQuorum. A
	//       new leader hears from a majority before it serves, and two
	//       majorities share a node, so it always learns of the grant.
	//   1 = leader only. No extra round trip; every acked grant dies with
	//       the leader. Only sensible when locks are advisory hints.
	//   n = that many. Below a majority, the nodes holding a grant can all be
	//       among those a new leader did not hear from, until gossip has
	//       spread it further. Above, it tolerates more crashes at the instant
	//       of the ack and is more sensitive to slow or missing peers.
	//
	// A value above the size of the group (the election's BaselineSize) is
	// capped to it. It is never lowered because peers cannot be reached: with
	// fewer of them than needed the operation fails with ErrWriteQuorum.
	WriteReplicas int

	// ReplicationTimeout bounds one round of replica acks. An operation that
	// cannot collect its acks within this budget is retried once against
	// replacement peers and then refused. A leader that is told of a lock holder's
	// death asks that twice as well, for as long each time. Default: 500ms.
	ReplicationTimeout time.Duration

	// RecoveryTimeout trades safety for availability after more nodes have
	// restarted, or are out of reach, than the design tolerates.
	//
	// A newly elected leader normally serves at once, with the answers of enough
	// nodes that have forgotten nothing. If it cannot get those, there may be
	// locks that it does not know of. At zero, the default, it then waits until
	// the missing nodes are back or every lock from before must have expired,
	// which is MaxTTL and a tenth after it was elected. No lock is given twice,
	// but none can be taken meanwhile (ErrWarmingUp).
	//
	// A positive value is how long to wait at most. After that the leader serves
	// with what it has heard from a majority of any nodes, and a lock it does not
	// know of CAN BE GRANTED AGAIN while its holder still has it.
	RecoveryTimeout time.Duration
}

// DefaultConfig returns a Config with sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		Name:               "default",
		MinTTL:             1 * time.Second,
		MaxTTL:             30 * time.Second,
		RetryInterval:      50 * time.Millisecond,
		WriteReplicas:      0, // a majority
		ReplicationTimeout: 500 * time.Millisecond,
	}
}

// validate returns a normalised copy, applying defaults for zero-value fields.
func (c *Config) validate() *Config {
	defaults := DefaultConfig()
	if c == nil {
		return defaults
	}

	out := *c

	if out.Name == "" {
		out.Name = defaults.Name
	}
	if out.MinTTL <= 0 {
		out.MinTTL = defaults.MinTTL
	}
	if out.MaxTTL <= 0 {
		out.MaxTTL = defaults.MaxTTL
	}
	if out.MaxTTL < out.MinTTL {
		out.MaxTTL = out.MinTTL
	}
	if out.RetryInterval <= 0 {
		out.RetryInterval = defaults.RetryInterval
	}
	if out.WriteReplicas < 0 {
		out.WriteReplicas = defaults.WriteReplicas
	}
	if out.ReplicationTimeout <= 0 {
		out.ReplicationTimeout = defaults.ReplicationTimeout
	}
	out.RecoveryTimeout = max(out.RecoveryTimeout, 0)

	return &out
}
