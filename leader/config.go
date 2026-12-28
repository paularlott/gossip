package leader

import (
	"time"

	"github.com/paularlott/gossip"
)

type Config struct {
	// LeaderCheckInterval is how often a leader renews its votes and the others
	// check on it. A leader renews at least three times per LeaderTimeout,
	// whatever this says. Default: 1s.
	LeaderCheckInterval time.Duration

	// LeaderTimeout is how long a vote lasts, and with it how long a leader
	// leads without renewing. A leader cut off from the majority stops within
	// this time, and no other is elected before it has; so it is also how long a
	// crashed leader takes to be replaced, and how long a node waits before it
	// votes, after Start and after it has become eligible. Default: 3s.
	//
	// Use the same value on every node. A node waits out the value it is
	// started with, so lowering it across a rolling restart is unsafe: a vote
	// given for the old, longer time could be forgotten and given again. Stop
	// every node for the old LeaderTimeout instead, or restart each with the
	// new value only after it has been down that long. Raising it is safe.
	LeaderTimeout time.Duration

	HeartbeatMessageType gossip.MessageType // Message type for heartbeat messages

	MetadataCriteria map[string]string // Optional, if given only nodes matching all criteria can be candidates

	// MinClusterSize is the minimum number of eligible nodes that must vote for
	// a leader before it can be elected or kept. It is a hard floor on
	// quorum and, unlike a percentage, does not vary with what each node happens
	// to see — which is precisely what stops a minority partition electing its
	// own leader.
	//
	// # Choosing a value
	//
	// Set it above half of the LARGEST number of eligible nodes you will ever
	// run, N_max/2+1:
	//
	//	up to 3 nodes -> 2
	//	up to 4 or 5  -> 3
	//	up to 6 or 7  -> 4
	//
	// There can only be two leaders if both sides of a split reach the floor,
	// which takes N >= 2*MinClusterSize. Above half of N that cannot be, whatever
	// the nodes know about each other. The price is that the cluster has no leader
	// while fewer nodes than that are up: with 3 of 4, one may be down.
	//
	// A lower value is not guaranteed to keep to one leader. The rest is then up
	// to the adaptive baseline (see below), which follows what nodes observe, and
	// so is behind for a while when the cluster has grown: three nodes that become
	// four and split two and two within StabilityPeriod can have a leader on each
	// side with a MinClusterSize of 2. Raise this before adding nodes that take
	// the cluster past twice its value.
	//
	// # Leaving it unset
	//
	// At 0 there is no floor and quorum comes purely from observation. That
	// cannot tell "I am the only node" apart from "I am cut off from the others",
	// so an isolated node will elect itself. Acceptable when leadership is only
	// an optimisation; set the floor whenever leadership backs correctness, such
	// as distributed locks.
	MinClusterSize int

	// StabilityPeriod is how long the observed eligible count must hold steady
	// before it is trusted as the cluster's real size and used to raise quorum.
	//
	// It must comfortably exceed failure detection, or a count sampled
	// mid-transition gets latched. It also stops a transient spike — a node
	// appearing for a couple of seconds — from ratcheting quorum permanently.
	//
	// Zero means derive it as 2 x Cluster.DeadNodeTimeout(), which is the right
	// answer for default health timings and self-tunes if those are changed.
	StabilityPeriod time.Duration

	// ShrinkDwell is how long the cluster must sit at exactly one node below the
	// recorded baseline before the baseline follows it down.
	//
	// This lets a cluster shrink without operator involvement. The step only ever
	// applies when exactly one node is missing, so the two sides of one partition
	// cannot both take it: each would have to see its own baseline minus one, which
	// requires A = B = N-1 with A+B = N, solvable only at N=2. It does not cover a
	// node that was not gone, but cut off, and is on the other side of a different
	// partition later; MinClusterSize above half of the cluster does.
	//
	// Any larger loss is left alone: a drop of three cannot be told apart from a
	// three-node partition, so the baseline holds and quorum stays conservative.
	// Shrinking past that point needs either graceful leaves or ForgetNode.
	//
	// The dwell must be long enough that a transient partition heals first, so it
	// is deliberately much longer than StabilityPeriod. Zero derives it as
	// 4 x Cluster.DeadNodeTimeout(). Set AutoShrinkDisabled to turn it off.
	ShrinkDwell time.Duration

	// AutoShrinkDisabled stops the baseline from ever following the observed
	// count downward on its own. With this set, shrinking requires a graceful
	// leave or an explicit ForgetNode.
	AutoShrinkDisabled bool

	// ExpectedClusterSize pins the quorum baseline to the cluster's intended
	// size. When positive:
	//
	//   - BaselineSize() never reports less than ExpectedClusterSize, from the
	//     moment the election is created — including on a node that has just
	//     restarted and can see only itself.
	//   - The baseline never drops below it: graceful leaves (and Stop, which
	//     leaves), ForgetNode, ResetQuorumBaseline and auto-shrink all stop at
	//     the pinned size.
	//   - QuorumSize() and WriteQuorum() are therefore at least
	//     ExpectedClusterSize/2+1.
	//
	// The baseline still grows above it if more eligible nodes are observed
	// stably, and can shrink back down to (but not below) it by the usual
	// rules. Resizing the cluster below the pinned size requires changing this
	// value and restarting.
	//
	// Use it when the cluster size is known up front and correctness depends
	// on quorum (replicated writes, locks): an adaptive baseline that has been
	// lowered by graceful leaves during a rolling restart or scale-down can let
	// a later minority reach "quorum". Zero (the default) keeps the purely
	// adaptive behaviour.
	//
	// # A fixed group
	//
	// Together with MinClusterSize it also lets a lock.Pool serve sooner after a
	// restart while another node is down: with 4 nodes and a MinClusterSize of 3,
	// a second after the leader has restarted rather than lock.Config.MaxTTL and a
	// tenth. The pool then relies on what the value says, that these are all the
	// nodes there are, and an operator who sets it promises that:
	//
	//   - It is the same on every node, and so is MinClusterSize.
	//   - No other node with another ID joins. To grow, change the value on all nodes
	//     first (SetClusterSize, or a restart).
	//   - A node with a new ID takes the place only of one that is lost for good. Declare
	//     that one gone with ForgetNode; see also gossip.Config.NodeIDIsNew.
	//
	// Nodes that find more members than this, or different values, do without. But
	// a node with a new ID that joins one side of a split is not known on the
	// other, and a lock can then be granted twice. Leave this at zero where nodes
	// get new IDs when they restart, or are added automatically.
	ExpectedClusterSize int

	// ForgetMessageType carries ForgetNode broadcasts so a single call
	// propagates to the whole cluster.
	ForgetMessageType gossip.MessageType

	// VoteMessageType carries vote requests and releases, sent directly from
	// node to node. Zero picks gossip.LeaderVoteMsg or, when ForgetMessageType
	// is not the default (as for a second election on one cluster), the type
	// after it.
	VoteMessageType gossip.MessageType
}

func DefaultConfig() *Config {
	return &Config{
		LeaderCheckInterval:  1 * time.Second,
		LeaderTimeout:        3 * time.Second,
		HeartbeatMessageType: gossip.LeaderHeartbeatMsg,
		ForgetMessageType:    gossip.LeaderForgetMessage,
		MetadataCriteria:     nil,
	}
}
