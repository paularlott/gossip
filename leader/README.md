# Leader Election

Leader election by vote over gossip membership. A leader holds a lease backed by
the votes of a majority, and an adaptive baseline works out what a majority is
as the cluster grows. Everything is kept in memory; nothing is written to disk.

## Usage

```go
import "github.com/paularlott/gossip/leader"

ec := leader.DefaultConfig()
ec.MinClusterSize = 2 // a majority of three nodes
election := leader.NewLeaderElection(cluster, ec)
election.Start()
defer election.Stop()

election.HandleEventFunc(leader.BecameLeaderEvent, func(leader.EventType, gossip.NodeID) { ... })
election.HandleEventFunc(leader.LeaderLostEvent, func(leader.EventType, gossip.NodeID) { ... })
```

When a leader is lost, the eligible node with the lowest node ID normally wins the
election. When a whole group starts together it can be any of them, since they all have
to wait before they vote and the first to ask after that wins. A leader
is never replaced while it holds its lease: a node that joins, or comes back,
waits for its turn whatever its ID. A node that has not known a leader since it started
stands after the others, who are likely to know more. When `MetadataCriteria` is set, only nodes
matching all criteria vote and can be elected — useful for a leader within a
role-scoped group. Nodes outside the group still learn who leads it.

## How a leader is elected

The rules are those of PaxosLease: Paxos for a lease that expires, which is what
lets it do without a log and without disk writes. `L` is `LeaderTimeout`.

1. A node that knows of no leader waits its turn — by rank among the alive
   nodes, lowest ID first, plus some jitter — and asks everybody whether they
   would vote for it. This pre-vote changes nothing, so a node that cannot win
   does not disturb the others.
2. With enough yeses it asks for votes at a new **term**, higher than any it has
   heard of.
3. A voter says yes if it has no unexpired vote out to another node, does not
   itself still hear a leader, and has not already voted or heard a leader at
   that term or a later one. The vote is a promise to vote for nobody else for
   `L`.
4. With votes from a quorum the candidate leads. Its lease lasts `L` less 10%,
   counted from *before* it asked, so it ends before the votes do.
5. The leader asks for the votes again every `LeaderCheckInterval` (or `L/3`,
   if that is shorter), and after each success sends a heartbeat by gossip to
   tell everybody else.
6. A node that joins cannot vote for its first `L` (see [Timing](#timing)), and until
   it can the leader renews without it: the node does not count towards the votes
   needed, and promises to vote for nobody else meanwhile. So a leader does not lose
   its lease because a node has joined, also when it leads alone. This is for nodes that
   have not been able to vote since the leader was elected. One that was there before and
   restarts goes on counting, as its last vote may still be in use. The votes are never
   fewer than `MinClusterSize`.

If it cannot renew, its lease runs out and it stops being leader **before**
anybody else can be elected. `IsLeader()` checks the lease at the moment it is
called, against both the monotonic and the wall clock, so a process that was
paused or a machine that was suspended does not go on believing that it leads.
Having lost its lease a node has to win a new election at a new term.

`Stop()` first gives up leadership and then hands the votes back, so another
node takes over at once rather than after `L`. So does a leader that stops
matching the criteria, or whose cluster leaves with `Leave()`.

### Timing

| Event | Time without a leader |
|-------|-----------------------|
| `Stop()` of the leader, `Leave()` | A few hundred milliseconds with the defaults |
| Crash or isolation of the leader | About `L`, until its votes have expired |
| Whole cluster started or restarted | At least `L` |
| A node joins | None |
| A leader that leads alone, and a node that joined it dies before it could vote | Until it is suspected, less what is left of the lease |
| Partition heals that left no side with a majority | Within 10 seconds of healing with the defaults |

The last is mostly the time it takes the nodes to find each other again, which is
up to the cluster's `DeadNodeRetryInterval` (5s). It becomes
`PeerRecoveryInterval` (30s) after a partition of more than
`MaxDeadNodeRetryTime` (10 minutes).

A node that has just started votes for nobody, itself included, for the first
`L`: it may have voted just before it was restarted, and has no record of it.
So a single node also takes `L` to elect itself. Create the election before the node
joins the cluster, so that it can answer the leader from the first moment. A node that comes to match
`MetadataCriteria` while it runs waits as long: it may have taken the place of
another whose vote still counts. In a rolling restart wait for
at least `L` between nodes, or there may be too few voters to keep a leader.

**Lowering `LeaderTimeout` needs care.** The wait at start is as long as the new
value, but votes given under the old one last longer. Stop all the nodes, wait
for the old value, and start them again. All nodes should have the same value.

### Node IDs

A vote is given to one process, not to a node ID. Each process has an incarnation
number (`Cluster.Incarnation()`), which goes with every vote, heartbeat and
release, so a node that restarts neither inherits nor disturbs what its earlier
process was given, and can be elected once those votes have expired. If two
processes run with one ID at the same time they do not both lead; while they
hear of each other neither of them votes, and an error is logged.

Node IDs must be unique all the same. Two processes with one ID that are kept
apart by a partition each vote in its name without knowing of the other, which
makes one voter too many.

### Terms

A term belongs to one leader. Two candidates may ask for the same one, since it
comes from the clock, but a voter gives it to one of them only. Followers never
make one up: `Term()` changes only when this node hears of a leader, becomes one, or
as the leader has to move up: a voter that knows of a higher term, such as one asked
for in vain by another, would refuse it. The leader then has a majority vote for a
higher one while its lease runs. It has not ceased to lead, and `Tenure()` tells since
which term it has led without a break.
A new term is the time by the candidate's clock (Unix milliseconds) or one above the
highest known, whichever is more. As long as one of the voters remembers the
last term, the next is higher whatever the clocks say. When so many nodes are
restarted together that none does, it is higher if their clocks agree to within
`L`.

## How quorum is computed

```
quorum = max(MinClusterSize, baseline/2 + 1, majority(observed))
```

This is how many votes a candidate needs. Three terms, each covering what the
others cannot:

- **majority(observed)** — a strict majority of the nodes this node can see right
  now. Purely local: it only ever adds strictness, because on its own two sides
  of a partition each compute a majority of their own view and both pass.
- **baseline/2 + 1** — a majority of the cluster size this node has settled on.
  This is the adaptive term: it grows automatically as the cluster grows, which
  is what removes the need to re-tune `MinClusterSize` on scale-out.
- **MinClusterSize** — a constant floor. Because it does not depend on any node's
  view, it is a lower bound on every side's threshold: two sides of a split can
  only both qualify if `N >= 2*MinClusterSize`, so a floor above half the cluster
  makes two simultaneous leaders impossible.

Voters also report the quorum they work with themselves. A candidate that has
just restarted and believes in a smaller cluster than its voters do does not win
on its own low figure, while a single voter with an outdated high figure cannot
block an election.

**Set `MinClusterSize` above half of the largest number of eligible nodes you
will run** (`N/2+1`: 2 for up to three nodes, 3 for up to five). Then no split can
give two leaders, whatever the nodes know about each other. The price is that the
cluster needs that many nodes to have a leader. Raise it, on every node, before
growing past twice its value.

With a lower figure there is no guarantee. It then takes the baseline to keep the
sides of a split from both having enough, and the baseline is only what each node
has observed. See [what the baseline does not
cover](#what-the-baseline-does-not-cover). At 0 there is no floor and an isolated node that has
never seen another will elect itself — acceptable when leadership is only an
optimisation, never when it backs correctness such as distributed locks.

## The adaptive baseline

The baseline tracks the cluster's settled size:

- **Growth**: the observed eligible count must hold steady for
  `StabilityPeriod` (default `2× DeadNodeTimeout`) before it is adopted, so a
  count sampled mid-convergence — or a node that appears for two seconds —
  cannot ratchet quorum upward.
- **Graceful shrink**: a node that announces `Leave()` is a positive signal from
  outside the failure domain, so the baseline drops by one immediately. A
  partitioned node cannot fake this: a partitioned node cannot broadcast.
- **Silent loss**: a crash looks identical to a partition, so the baseline holds
  and quorum stays conservative. One missing node is absorbed automatically
  after `ShrinkDwell` (default `4× DeadNodeTimeout`); of the two sides of a
  partition at most one can be missing just one node. A larger shortfall is never
  absorbed on its own; use graceful drains or `ForgetNode`.
- **Rejoin**: a departing node that comes back is un-marked, so rolling
  restarts do not leak decrements.

### What the baseline does not cover

The baseline spares you from tuning, but on its own it does not guarantee one
leader. Each node has its own, and it can be too low:

- **After growth**, for `StabilityPeriod`. Three nodes that become four and split
  two and two before the first three have adopted the fourth can elect a leader on
  each side. So can a new cluster that splits while its nodes are still finding
  each other.
- **After it was lowered**, by `ShrinkDwell`, `ForgetNode`, `SetClusterSize` or
  `ResetQuorumBaseline`, for a node that was not gone but cut off, once that node
  is on the other side of a different partition.

`MinClusterSize` above half of the largest size covers all of this.
`ExpectedClusterSize` does as long as the cluster does not grow beyond it.

### Pinning the baseline to a known cluster size

When the intended cluster size is known up front, set `ExpectedClusterSize`:

```go
ec.ExpectedClusterSize = 3 // this cluster is three nodes
```

The baseline is then never below that value: graceful leaves (including the
`Leave()` that a clean shutdown performs), `ForgetNode`, `ResetQuorumBaseline`
and auto-shrink all stop at it, and a node that restarts while it can see only
itself still measures quorum against the pinned size rather than seeding a
baseline of one. `BaselineSize()` reports at least `ExpectedClusterSize`, and
`QuorumSize()` / `WriteQuorum()` at least `ExpectedClusterSize/2+1`. Growth
above the pinned size is still adopted under the usual stability rule.

This trades the adaptive scale-down for a fixed guarantee: with the cluster
pinned at 3, a lone survivor never leads and never reaches write quorum,
however the other two went away. Shrinking below the pinned size needs a
configuration change. Zero (the default) keeps the adaptive behaviour.

It is also a promise to the [lock package](../lock/#recovery-replaces-the-warm-up-gate)
that the group is fixed. With `MinClusterSize` set too, locks are then available
sooner when a node restarts while another is down: with four nodes and a minimum of
three, about a second after the leader restarted instead of `MaxTTL` and a tenth.
In return:

- both values must be the same on every node;
- no node with another ID may join. To grow, change the value on all nodes first;
- a node that comes back under a new ID needs `ForgetNode` for the old one, unless
  that has left gracefully.

If the nodes see more members than the value, or different values, they do without
this and wait as they would otherwise. They cannot see a new ID that joins on the
other side of a split, and then a lock can be granted twice. Do not set it where
nodes get a new ID with each restart or are added automatically.

### Reclaiming availability after crashes

A crashed node cannot be distinguished from a partitioned one, so the cluster
keeps counting it. When an operator knows better, `ForgetNode` is the escape
hatch:

```go
election.ForgetNode(deadNodeID)     // broadcasts; one call reaches the cluster
election.ForgetNodeLocal(deadNodeID) // this node only
```

It discounts the node from the baseline and drops it from the local node list.
Only nodes the cluster already knows can be forgotten — a forget naming an ID
that was never a member is rejected, locally and on every peer, as is a node of
another group: it lowers nothing. The baseline never goes below the number of
members that are left, so forgetting a node that has been replaced already does
not lower it either. Delivery of the broadcast is best-effort gossip;
a node that misses it keeps the higher baseline — the strict, safe direction.

## Diagnostics

- `BaselineSize()` — the cluster size quorum is currently measured against.
  When leadership cannot be established, look here first.
- `QuorumSize()` — how many eligible nodes are currently required.
- `WriteQuorum()` — `BaselineSize()/2+1` (raised to `MinClusterSize`): the
  number of nodes, the writer included, that make a majority of the cluster.
  Independent of what is visible right now, so it is the stable figure to
  replicate writes against.
- `Members()` — the nodes that belong to the group as far as this one knows,
  alive or not; those that it has only heard of, without learning their metadata,
  so that they may belong to it as well; and whether it can be sure that the former
  are all. The lock pool uses it to tell whether a node is missing that may know of a
  lock.
- `Term()` — the election term, which downstream consumers such as
  [distributed locks](../lock/) use for fencing tokens. A watcher (below) is
  given the term together with whether this node leads.
- `WatchLeadership(fn)` — a callback fired on every leadership change,
  including transitions the four public events do not cover (a term advancing
  while the same node stays leader). The callback is invoked once with the
  current state on registration, and must not block. This is how the lock pool
  reacts to failover without polling.

Event handlers, unlike watchers, may take their time: events are delivered one
after the other, in order, on a goroutine of their own. An event can therefore
be out of date by the time it is handled; ask `IsLeader()` before acting on it.

## Split-brain safety argument

1. Any two majorities of the same group share a node.
2. That node votes for one leader at a time, and its vote outlasts the lease of
   the leader it voted for: the lease is counted from an earlier moment, and is
   shorter by a margin that covers clocks running up to about 10% apart.
3. A node that restarted forgets its vote, and so gives none until it must have
   expired. Nor does one that has just become eligible, for the sake of whoever
   it replaces.

So a second leader cannot be elected until the lease of the first is over. This
holds whatever the network does — partitions, links that fail in one direction
or between two nodes only, lost, late, repeated or reordered messages.
`TestModelNeverTwoLeaders` runs the rules through random schedules of all of
these, with crashes, drifting clocks, processes that share an ID and nodes that
join and leave the voters, and `TestModelCatchesBrokenRules`
checks that it notices when a rule is taken away.

The first point needs every quorum to be more than half of the group as it really
is. `MinClusterSize` above half of the largest size sees to that
(`TestDisjointVotersNeverBothSuffice`); without it the argument holds only while
the [baseline](#what-the-baseline-does-not-cover) is not too low. The second needs
node IDs to be unique, see [above](#node-ids).

`IsLeader()` is about now, not about later. Work started under it can outlast
the lease, so whatever must not be done twice needs the term checked where the
work takes effect (a fencing token).

## Message types

The election communicates over three message types, drawn from the library's
reserved range: `HeartbeatMessageType` (default `ReservedMsgsStart+1`),
`ForgetMessageType` (default `ReservedMsgsStart+2`) and `VoteMessageType`
(default `ReservedMsgsStart+3`). Applications must define their own message
types from `UserMsg` upward, never from the reserved range — a registration
collision in the reserved range means a contract violation or a library bug and
fails fast at construction. Running several elections on one cluster
(cluster-wide plus group-scoped, say) requires distinct message types for each.
`VoteMessageType` may be left at zero: with a `ForgetMessageType` other than the
default it is the one after that.

Votes are requests sent directly to each voter, by TCP or the configured
transport, so every pair of voters should be able to connect to each other. A
link that is missing is tolerated as long as some node reaches a quorum.

## Small clusters

`MinClusterSize` interacts strongly with cluster size, and the choices are
genuinely different at the bottom end:

- **Single node (e.g. everything on one machine for testing):**
  `MinClusterSize = 1` is correct. The node elects itself after
  `LeaderTimeout`, and the leader's copy is the only one of any lock.
- **Two nodes:** a quorum system cannot be both crash-tolerant and
  partition-safe at N=2 — this is why etcd and Consul recommend three. Pick
  the failure you prefer:
  - `MinClusterSize = 2` (safe): a node crash leaves the survivor unable to
    elect — the floor dominates and auto-shrink cannot lower it — so
    leadership (and anything built on it) is unavailable until `ForgetNode`
    marks the dead node. Nothing is ever double-granted.
  - `MinClusterSize = 1` (available): a node crash is absorbed after
    `ShrinkDwell`; but a 1/1 **partition** is absorbed the same way on both
    sides, and both elect. Only choose this if partitions are considered less
    likely than crashes and the guarded work tolerates rare duplication.
- **Three nodes:** the sane production floor. `MinClusterSize = 2`, one crash
  is survived with full safety, and no partition of three can field two
  leaders. Raise it to 3 before adding a fourth node.
- **Four nodes:** `MinClusterSize = 3`. One crash is survived, as with three
  nodes: a split into two and two has no leader until it heals, since neither
  side has three votes. A fifth node is what buys a second crash.

## Scaling note

The leader exchanges a request and an answer with every eligible node each
`LeaderCheckInterval`. In a cluster of hundreds of nodes give the election a
`MetadataCriteria` that a handful of nodes match; the rest follow by the
heartbeats.

Heartbeats are disseminated by gossip, so they reach the far side of a large
cluster after several propagation hops. Keep `LeaderTimeout` comfortably above
gossip convergence time for your cluster size; at hundreds of nodes the 3s
default becomes tight and should be raised alongside the probe interval. A
follower that misses heartbeats for `LeaderTimeout` reports no leader until it
hears the next, without disturbing the leader.

## Upgrading from an unvoted election

Versions up to 0.31 elected the lowest ID among the nodes each node could see,
without a vote. **The two do not work together**: a node running the old version
does not vote, and takes itself for leader without being elected. Stop all the
nodes of a cluster and start them with the new version, rather than upgrading
one at a time.

- `IsLeader()` is false as soon as the lease is over. A leader cut off from the
  others used to go on leading until they were declared dead, by which time the
  others had elected another.
- A cold start takes at least `LeaderTimeout`, and so does taking over from a
  leader that crashed.
- A node with a lower ID that joins no longer takes over from the leader.
- Terms are large numbers (Unix milliseconds) instead of counting from 1.
- Events are delivered in order on their own goroutine, after the change rather
  than during it. `LeaderLostEvent` is also fired by a leader that stops
  matching its criteria.

## Example

See [examples/leader](../examples/leader) for an interactive demo, and
[examples/lock](../examples/lock) for locks built on top of the election.
