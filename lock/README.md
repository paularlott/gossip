# Distributed Locks

Advisory distributed locks backed by leader election. A single elected leader
serialises every grant, release, and extend; each mutation must be held by a
majority of the group before it is acknowledged, and is spread to the rest by
gossip. A newly elected leader recovers the table by merging the replica state
of a majority — in a few round trips, not by waiting out a TTL window — which is
what makes failover fast even when locks legitimately run for minutes. All state
is in memory; nothing is written to disk.

A lock excludes every other caller, on other nodes and on the same one.

## Design

```
Acquire / Release / Extend / Cancel / Query  →  current leader  (request/response)

leader applies mutation ──► pushes entry to peers, waits for W-1 acks
                        ──► checks that it still leads at the same term
                        └─► fire-and-forget fan-out to the group's candidates

anti-entropy rides the cluster's gossip event (the library's own
state exchange, always running); membership events trigger immediate sweeps
on top

node started ──► takes the full state from the leader: it is now "synced"

new leader elected ──► queries every live peer for its replica view, merges,
                       serves once a majority of synced nodes has answered
```

The leader holds the authoritative table and is the only node that grants. All
mutations are ordered by it, which is what makes the merge rules (below)
well-defined. Everything else — including the leader's own future self — is a
replica holding a merge-ordered view.

Before it reports success the leader checks that it still leads, and has done
without a break since it started the operation. A successor is elected only once that is no longer
so, and collects the replicas' state after that, so whatever was reported is
there for it to find. Pushes carry the leader's term too, and a replica that
knows of a later leader refuses them.

The election may move to a higher term while the same node goes on leading (see
[Terms](../leader/#terms)). For the locks nothing changes then: nobody else can have
granted any, so there is no recovery, and callers do not notice.

At most four pushes to one peer are under way at a time. Mutations made meanwhile
wait for the next and go together, so neither a slow peer nor a great many callers
use up connections, and requests that wait for replicas do not hold up the votes
that the leader's lease depends on.

### Why single-authority plus replication

A per-key coordinator determined by hashing against local membership views
double-grants during churn, because two nodes legitimately disagree about who
owns a key while views converge. A single elected authority removes that class
of bug structurally: there is exactly one grant authority, and joining confers
none. Replication then addresses the authority's weakness — losing it — without
reintroducing distributed granting.

### Fencing tokens

Tokens are `(term, counter)` pairs where the term is the one the leader was elected
at, which is higher for every new leader. That gives a strict total order — a new leader's
very first token outranks everything its predecessor issued, no matter how high
that got. Every acquisition gets a new token, also when the same node takes the
same key again, so a token names one acquisition for ever. Pass the token to whatever resource the lock protects and have it
reject anything carrying a lower token than the highest it has seen.

Only when so many nodes restart together that no voter remembers the last term
does the order depend on their clocks: see the [leader package](../leader/#terms).

Tokens are also the merge ordering for replicas (below), which is why they
matter even if you never fence a resource.

### Merge rules

Every node holds a replica store. Entries arrive via pushes, gossip, and
recovery, in any order, and merge by token:

1. **Higher token wins.** A write from a later term dominates everything from
   earlier terms — a zombie leader's late writes can never displace its
   successor's.
2. **Equal token: the tombstone wins.** A release carries exactly its grant's
   token, so it kills precisely that grant and nothing after it, regardless of
   arrival order.
3. **Equal token, both held: the later version wins**, and never shortens the
   lock. The leader stamps each extend with its term and counter, like a token.
   The same version heard again changes nothing, so an entry gains no time by being
   passed from node to node.

### Time

No wall clock is involved. Messages say how much time a lock has left, and each
node counts that down by its own monotonic clock. The time a message takes makes a
replica hold on to a lock for longer than its owner may rely on it, never shorter.
Clocks can be set differently, or be set anew, without effect.

The owner's own count starts before it asks for the lock or its extension, and
leaves out the last tenth of the TTL, for a clock that runs slower than the
leader's: `Lock.ValidUntil()`. A process on a machine that was suspended must not
trust it, since that clock may have stood still meanwhile; call `Extend` after
waking up.

### Recovery replaces the warm-up gate

When a node is elected leader it does not wait out a TTL window before serving.
It queries every live peer for its replica view (tombstones included), merges by
the rules above, and opens as soon as it knows enough. Locks held when the old
leader died survive with their original tokens.

What counts is who has answered, not how long it took. A node that restarted has
forgotten what it had acknowledged, so each answer says whether the node is
**synced**: it has taken the full state from a serving leader since it started,
or has served as leader itself. The leader opens at once when one of these holds:

1. A **majority of synced nodes** has answered (the leader counts, if it is
   synced). This is the usual case, and takes one round trip.
2. **More synced nodes have answered than can be without any one lock**, in a group
   that is [known to be fixed](#a-fixed-group), and a majority of any nodes.
3. **No node is synced**, and every node that is alive has answered, a majority
   at least. This is how a cluster started from nothing begins: what a majority
   has forgotten cannot be recovered.
4. **Every node of the group** has answered, synced or not. What none of them has
   is gone. Who belongs to the group is for the election to say, by node ID
   (`Members()`): one of the synced nodes must have met nobody new for the
   election's `StabilityPeriod`, or `ExpectedClusterSize` must be set, and none of
   those that answered may know of a member that has not, nor have heard of a node
   without having learnt whether it is one. This is what lets a
   group of two go on when its leader restarts.

Otherwise there may be locks that only a missing node knows of. The leader then
**waits** and refuses all operations, `Query` included, with `ErrWarmingUp`, until

- enough nodes are back, which it notices within a fraction of a second, or
- every lock from before it was elected must have expired: `MaxTTL` and a tenth.

It logs a warning after a second and every 30 seconds from then on, with the nodes
it has not heard from and those that have restarted. Bring back one of the
former, or declare it gone with `ForgetNode` if it is.

**A lost server that is replaced by a blank one** with a new ID costs no such wait as long
as the leader goes on: it keeps serving, and the new node has the full state a moment
after it has joined. If the leader changes after that, locks are back as after any other
change. If it changes in that moment, or the new node comes when there was no leader any
more, too few are left that know the locks, and the wait is due. In a group of two in
which both are needed the second is always the case; `ForgetNode` for the lost one ends
the wait once the new node has been there for the election's `StabilityPeriod`.
In a group that is [known to be fixed](#a-lost-node-of-a-fixed-group) there is no wait.

This is the price of never granting a lock twice, and it is paid when more nodes
are down or have restarted than the design tolerates: with three nodes, when one
restarts while another is out of reach; with four, the same unless the group is
[known to be fixed](#a-fixed-group). Keep `MaxTTL` no longer than the locks need,
since it bounds the wait. A change of leader starts it again, so while leaders change
more often than that and none can be sure, there are no locks at all.

**`RecoveryTimeout` chooses availability instead.** With a positive value the leader
waits no longer than that, then serves with what a majority of any nodes has told
it, and warns in the log. A lock that it has not heard of can then be granted to
somebody else while its holder still has it.

Whatever the wait, with less than a majority it never opens, and goes on asking
those who have not answered. Late responses keep merging after it has opened; token
ordering makes them harmless.

What makes a majority is taken from the largest group size that the leader or any
node that answers knows of: a node that has just started has seen only a few of
the others. A size that is out of date, because a node restarted just when the group
shrank, is passed on in the same way and can stay until all have restarted; a
recovery then needs more nodes than it would have to, or waits.

The state is transferred in pages, so its size is not limited by
`TCPMaxPacketSize`. A node's answer counts once all its pages have come from the
same process, which was synced from the first to the last.

### A fixed group

With four nodes and a `MinClusterSize` of three, no lock is held by fewer than three
nodes, so it is missing on one of them at most, and any two that are synced know of
every lock. That lets one of four restart while another is down: locks are back
about a second after the leader restarted, where they would otherwise be refused for
`MaxTTL` and a tenth.

It is true only if there are no other nodes, which a node cannot find out for itself,
since others may have joined where it does not reach. So it is off unless the
operator promises it, by setting the election's `ExpectedClusterSize` as well as
`MinClusterSize`:

```go
ec.MinClusterSize = 3
ec.ExpectedClusterSize = 4 // these four, and no others
```

The promise is that

- both values are the same on every node;
- no node with another ID joins. To grow, change the value on all nodes first;
- a node with a new ID joins only in place of one that is lost for good.

The leader does without the rule, and waits as described above, when any node that it
hears from has known of more members, another value or none within the last `MaxTTL`
and a tenth, and when `WriteReplicas` is set. What it cannot notice is a new ID that
joins on the other side of a split; see
[loss 3](#what-can-still-lose-a-lock).

#### A lost node of a fixed group

The node that takes the place of a lost one makes one member too many, and would turn the
rule off. It is left out of the count as long as it has forgotten nothing: when it is the
first process ever to run with its ID, and has not restarted since. So with two nodes that
are both needed, one is lost, a blank one joins, and locks are back as soon as there is a
leader.

The library knows that an ID is new when it made it up itself (`Config.NodeID` empty). An
application that makes up its own says so, in that one run only:

```go
config.NodeID = id
config.NodeIDIsNew = createdJustNow // never when the ID was read back from storage
```

Saying it of an ID that has been in use can have a lock granted twice.

The lost node goes on counting until it is declared gone with `ForgetNode`, and for
`MaxTTL` and a tenth after that. Until then the wait is still due when the new node
restarts, or another is replaced, in a group that has no node to spare. So forget the lost
one once the new one is there. All nodes have to run a version from 0.33 on.

### Anti-entropy: catch-up and re-gossip

Fire-and-forget gossip can lose a delivery, and a node that joins later never
sees the history at all. Two mechanisms close both gaps:

- **Catch-up.** From the moment it is created a pool asks the serving leader for
  its full state, until it has got it. From then on the node is synced and its
  answer counts at the next recovery.
- **Re-gossip.** Sweeps push entries to the pool's candidates: the whole table to
  every peer when it fits one payload, otherwise up to 1000 random entries, each
  payload to one random peer. They ride the cluster's gossip event
  (`HandleGossipFunc`), the same self-adjusting cadence the cluster uses for its
  own state exchange, and a membership event triggers a sweep to every peer.
  Lost gossip heals on later sweeps and steady-state replication rises towards
  the whole candidate set over time.

Re-gossip is not load-bearing for correctness — the write majority carries that.
Catch-up is: it decides how soon after a restart a node counts again.

### Tombstone garbage collection

Releases are retained for `MaxTTL` and 10 seconds more, then dropped. Any grant
the tombstone killed had at most `MaxTTL` to live from a moment no later than the
release. Each copy of it lasts longer than that by the time it was under way, which
is what the 10 seconds are for. Drop tombstones earlier and a lagging replica
could resurrect a released grant at the next merge: that keeps the key taken until
the copy expires, but gives it to nobody.

## Safety contract

A lock that was granted is known to every later leader, and nobody else is granted
it before it is released or expires, as long as none of the
cases listed below applies and **fewer nodes than a majority have
lost their memory of it**: crashed for good, or restarted and not yet synced. One
node of three or four, two of five, may be down or restarting at a time. Network
faults do not count against this, however many there are and whatever they do to
messages: they can stop locks from being granted, but not have one granted twice.

A rolling restart stays within this if each node is synced before the next one
is stopped. Give it the election's `LeaderTimeout` and a few seconds more.

### What can still lose a lock

A lock can be granted a second time while its holder has it when

1. **A majority forgets.** Every node that had the lock when it was granted restarts
   or is lost (a copy that has reached another since may come too late), or
   so many do that a leader is elected among nodes none of which is synced (rule 3
   of recovery). If all the nodes restart, all the locks are gone.
2. **The group is larger than the election is set up for.** `MinClusterSize` must
   be above half of the largest number of nodes the group will have, and the same on
   every node. The size that
   the election works out by itself is [not a
   guarantee](../leader/#what-the-baseline-does-not-cover). `ForgetNode`,
   `ResetQuorumBaseline` and `SetClusterSize` count here too, when they are used
   on nodes that are still running.
3. **A node joins that others do not know of.** It takes a copy of a lock; every
   other node that has met it restarts or is out of reach; and what is left are
   nodes that were cut off when it joined, and do not know that it is missing. When
   all they know of have answered they take that for the whole group, by rule 4 of
   recovery. With `ExpectedClusterSize` set, which promises that no such node joins,
   it takes fewer of them, by rule 2: of four nodes split two and two, two that go on
   with a fifth can grant a lock, and when one of them restarts on the other side of
   the split, those there grant it again. The same can happen without a split in the
   moment before all have heard of the new node. A node that comes to match
   `MetadataCriteria` later joins at that moment, so set its metadata before it joins the
   cluster. Do not add a node while others are cut off, and give the group time to settle
   after adding one. The same goes for replacing one in a fixed group: with two nodes that
   are cut off from each other but both running, and a blank one added to each side, each
   side has a leader and can grant the same lock. That makes four nodes with a
   `MinClusterSize` of two, which is loss 2 as well. Make sure that a node is off before
   you replace it.
4. **`RecoveryTimeout` is set**, to less than `MaxTTL`, and runs out.
5. **`WriteReplicas` is set below a majority**: the lock is lost with that many
   nodes, until gossip has spread it.
6. **The leader itself cannot reach the holder while it lives.** When a node is
   declared dead, by whomever, the leader asks it before it frees its locks. If it does
   not answer twice in a row, each time within `ReplicationTimeout`, they are freed then
   and not at the end of their TTL. That nodes other than the leader cannot reach the
   holder does no harm. Its locks are also freed when it has left the cluster
   (`Cluster.Leave`) though its process goes on, once it is held dead for that, and
   when another process is started with its node ID.
7. **The holder does not keep to its time.** One that is paused past its TTL still
   believes that it has the lock, as with any lock that expires, unless it looks at
   `ValidUntil()`. The same goes for a machine that is suspended, and for a clock that runs more than 10% slower than
   the others. How the clocks are set does not matter.
8. **`MaxTTL` differs between nodes**, and the leader that waits has a lower one
   than the leader that granted the lock had.

Such an overlap is always detectable by the order of the tokens. The holder finds
out when it next extends the lock.

An operation that fails with `ErrWriteQuorum` or `ErrNoLeader` may have taken
effect all the same. An acquire that failed for its caller, or was given up
because its context ended, is cancelled in the background until a leader confirms
that or the lock would have expired; a request for it that arrives after that is
refused. A copy of the grant that turns up later, from a node that was out of reach,
is released everywhere. One case is left: the grant reached a replica, but too few
to be durable; a leader that has not heard of it confirms the cancellation; and
before that replica is back the lead passes to yet another node, which knows nothing
of either. The key then stays taken, by nobody, for the rest of its TTL. Apart from
that, only when the caller's process ends as well does the lock stay until the
node is found dead or started again, or the TTL is over. A failed extend leaves the
lock as long as it was, or longer. A failed release is repeated in the background
like a cancellation.

Two practices make the rest tight:

- **Extend on an interval much shorter than the TTL.** A holder that cannot
  renew learns it lost the lock within one interval, not one TTL.
- **Fence the resource.** Record `Lock.Token()` where the lock is enforced and
  reject or preempt work carrying a lower token.

## Usage

```go
import (
    "github.com/paularlott/gossip/leader"
    "github.com/paularlott/gossip/lock"
)

// Set up the election (cluster-wide or NodeGroup-scoped)
ec := leader.DefaultConfig()
ec.MinClusterSize = 2 // a majority of three nodes
election := leader.NewLeaderElection(cluster, ec)
election.Start()
defer election.Stop()

// Create the pool
pool := lock.NewPool(cluster, election, &lock.Config{
    MinTTL: time.Second,
    MaxTTL: 30 * time.Second,
})
defer pool.Close()

// Non-blocking
lk, err := pool.TryAcquire("deploy-mutex", 30*time.Second)

// Blocking with context
lk, err = pool.Acquire(ctx, "deploy-mutex", 30*time.Second)

// Extend before expiry — do this on an interval much shorter than the TTL
err = lk.Extend(30 * time.Second)

// Release
err = lk.Release()

// Query from any node
held, owner, token, remaining, err := pool.Query("deploy-mutex")
```

`Query` answers from the leader's authoritative table. While a new leader is
still recovering the answer is genuinely unknown, so `Query` returns
`ErrWarmingUp` or `ErrNoLeader` rather than a misleading "not held". Both are
transient; retry or treat as "unknown".

`Extend` and `Release` can fail with `ErrNoLeader`, `ErrWarmingUp` or
`ErrWriteQuorum` as well, in which case they can be called again.

`Lock.ValidUntil()` says how long the lock can be relied on without another `Extend`. An
`Extend` never shortens a lock.

## TTL Requirement

Every lock must have a TTL. There is no "infinite" lock option. This ensures
the system self-heals if a holder crashes without releasing. `Config` enforces
`MinTTL` and `MaxTTL` bounds. Long-lived locks (a five-minute GPU job, say) are
supported: take the lock with the full expected duration, or take it short and
`Extend` on an interval — which the safety contract recommends anyway.

Failover does not normally take any longer for a long `MaxTTL`. But it bounds how
long an orphaned lock can stay wedged, how long tombstones are retained, and how
long a new leader refuses locks when too many nodes are missing (see
[recovery](#recovery-replaces-the-warm-up-gate)). For long work take a short lock
and `Extend` it.

## The W dial

`WriteReplicas` is the number of nodes — the leader included — that must hold a
mutation before it is acknowledged:

| W | Meaning |
|---|---------|
| 0 | A majority of the group (default), as given by the election's `WriteQuorum()`: 2 of 3, 3 of 4, 3 of 5. It follows the group as that grows. |
| 1 | Leader only. No extra round trip; every acked grant dies with the leader. Only for advisory hints. |
| below a majority | Tolerates W-1 simultaneous crashes at the instant of the ack, but not every combination of crash and partition; gossip raises replication to the whole group within seconds. |
| above a majority | One further parallel ack each, at the cost of sensitivity to slow or missing peers. |

W is capped to the size of the group (the election's `BaselineSize()`), so a
single node runs on its own copy alone. It is **not** lowered because peers are
out of reach: with fewer of them alive than needed, or too few acks within
`ReplicationTimeout`, the operation fails with `ErrWriteQuorum` (and a blocking
`Acquire` retries). A grant that cannot be made durable is withdrawn once its
caller has given up.

## NodeGroup Scoping

The pool follows whichever election you give it. A `MetadataCriteria`-scoped
election elects a group-specific leader, and the pool uses it:

```go
ec := leader.DefaultConfig()
ec.MinClusterSize = 2
ec.MetadataCriteria = map[string]string{"role": "worker"}

election := leader.NewLeaderElection(cluster, ec)
election.Start()

pool := lock.NewPool(cluster, election, &lock.Config{Name: "worker-locks"})
```

Replica targets and recovery queries are drawn from the election's candidate
list, so replication stays inside the group. Any node in the cluster can take
locks from the pool — it routes to the group's leader — but every node expected
to hold replicas should create the pool.

## Multiple Pools

Multiple pools with different names can coexist on one cluster, each with its
own scope and leader:

```go
globalPool := lock.NewPool(cluster, globalElection, &lock.Config{Name: "global"})
workerPool := lock.NewPool(cluster, workerElection, &lock.Config{Name: "workers"})
```

## Failure Modes

| Scenario | Behaviour |
|----------|-----------|
| Lock holder crashes | When the node is declared dead the leader asks it once more, and frees its locks if there is no answer (tombstoned and replicated). If it was declared dead while there was no leader, the next one does that when it opens |
| Lock holder restarts quickly | Its earlier process's locks are freed when the new one first asks for a lock |
| Leader crashes | New leader elected after about `LeaderTimeout`, recovers by merging replicas. Locks survive with their tokens; service resumes in seconds regardless of MaxTTL. |
| Leader retires gracefully | Same as a crash, minus the wait: it hands its votes back. No handover of locks needed — replicas already hold everything. |
| Node joins | Nothing. Joining confers no authority. |
| Node leaves gracefully | Baseline quorum lowers by 1; a non-leader departing has no effect on lock state |
| Node restarts | It holds nothing until it has the leader's state, and does not count at a recovery until then. |
| Network partition | The side with a majority continues. A leader on the other side loses its lease before a new one is elected, and grants nothing meanwhile, since its pushes do not reach a majority. |
| Link between two nodes fails | The leader keeps a majority through the other nodes, or loses its lease. |
| One node restarts while another is out of reach, of three | No locks until the other is back, or at most for `MaxTTL` and a tenth |
| The same of four, with `MinClusterSize` 3 | The same; with `ExpectedClusterSize` 4 too, locks as soon as there is a leader |
| Majority of nodes lost or restarted at once | Locks may be lost. See [what can still lose a lock](#what-can-still-lose-a-lock). |

## Ownership Model

A lock belongs to the call that acquired it. While it is held every other `Acquire`
of the key waits and every `TryAcquire` fails with `ErrLockNotAcquired`, whichever
node they are made on, the holder's included. No local mutex is needed, and a
goroutine that acquires a key it already holds waits for itself.

(Up to version 0.31 a node that held a key was given it again, with the same token.
Code that acquires a key again to refresh it has to call `Extend` instead.)

What the leader knows of the owner is its node ID and the incarnation of its
process, a number that starts from the time the process was started. It frees all of
a node's locks when the node is declared dead and does not answer the leader either,
and when it hears from a later incarnation, which shows that the earlier one is gone.
A request with an earlier number shows nothing, since the node's clock may have been set back in between: such a process
waits for the old locks to expire like anybody else.

Two live processes must not have the same node ID. If they do, the later one's first
request frees the locks of the earlier one, which does not know it until it next
calls `Extend`.

## Quorum and Split-Brain

Safety rests on the election never producing two simultaneous leaders, which it
ensures by vote. See the
[leader package](../leader/) for the quorum design (`MinClusterSize`, the
adaptive baseline, and `ForgetNode`). The lock pool inherits the election's
term as the first component of every fencing token, so the two packages share
one ordering domain.

## Configuration

```go
type Config struct {
    Name               string        // Pool name (default: "default")
    MinTTL             time.Duration // Minimum lock TTL (default: 1s)
    MaxTTL             time.Duration // Maximum lock TTL (default: 30s); also bounds tombstone retention
    RetryInterval      time.Duration // Retry delay for blocking Acquire (default: 50ms)
    WriteReplicas      int           // W (default: 0, a majority), see the dial
    ReplicationTimeout time.Duration // Deadline for one round of replica acks (default: 500ms)
    RecoveryTimeout    time.Duration // Serve after this time even if a lock could be granted twice (default: 0, never)
}
```

## Lifecycle

`Close` every pool you create: it cancels the leadership subscription (a closed
pool is otherwise retained by its election), stops background work, and — when
the last pool on a cluster goes — unregisters the protocol handlers. A cluster
whose pools are never closed retains its registry entry, pinning the cluster,
for the life of the process.

## Example

See [examples/lock](../examples/lock) for an interactive CLI demo.
