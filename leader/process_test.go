package leader

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/codec"
	"github.com/stretchr/testify/require"
)

// Tests of one election with no network: what it answers when asked, and what it
// tells those who watch it.

type noTransport struct{ ch chan *gossip.Packet }

func (t *noTransport) Name() string                                                  { return "none" }
func (t *noTransport) Start(context.Context, *sync.WaitGroup) error                  { return nil }
func (t *noTransport) PacketChannel() chan *gossip.Packet                            { return t.ch }
func (t *noTransport) Send(gossip.TransportType, *gossip.Node, *gossip.Packet) error { return nil }
func (t *noTransport) SendWithReply(*gossip.Node, *gossip.Packet) (*gossip.Packet, error) {
	return nil, nil
}

// loneElection is an election on a node without a network, on a clock that the
// test moves.
func loneElection(t *testing.T, ec *Config) (le *LeaderElection, advance func(time.Duration)) {
	t.Helper()
	cfg := gossip.DefaultConfig()
	cfg.NodeID = uuid.NewString()
	cfg.Transport = &noTransport{ch: make(chan *gossip.Packet)}
	cfg.MsgCodec = codec.NewJSONCodec()
	c, err := gossip.NewCluster(cfg)
	require.NoError(t, err)
	le = NewLeaderElection(c, ec)
	var now atomic.Int64
	le.clock = func() instant { return at(time.Duration(now.Load())) }
	t.Cleanup(le.Stop)
	return le, func(d time.Duration) { now.Add(int64(d)) }
}

func TestNewlyEligibleNodeWaitsBeforeVoting(t *testing.T) {
	const L = time.Second
	zone := map[string]string{"zone": "z"}
	le, advance := loneElection(t, &Config{LeaderTimeout: L, LeaderCheckInterval: L, MinClusterSize: 3, MetadataCriteria: zone})
	le.Start()
	candidate := gossip.NewTestNode(gossip.NodeID(uuid.New()), "", zone)
	ask := func() voteReply { return le.answer(candidate, voteRequest{Kind: voteReal, Term: 5, Incarnation: 1}) }

	advance(10 * L)
	require.False(t, ask().Granted, "voted without being eligible")
	le.cluster.LocalMetadata().SetString("zone", "z")
	r := ask()
	require.False(t, r.Granted, "voted straight after becoming eligible")
	require.Equal(t, L, r.Wait)
	advance(L)
	require.True(t, ask().Granted)

	// Out and in again: the same once more, and the promise is not forgotten.
	le.cluster.LocalMetadata().SetString("zone", "other")
	require.False(t, ask().Granted)
	le.cluster.LocalMetadata().SetString("zone", "z")
	require.False(t, ask().Granted)
}

func TestTwoProcessesWithOneID(t *testing.T) {
	const L = time.Second
	le, advance := loneElection(t, &Config{LeaderTimeout: L, LeaderCheckInterval: L, MinClusterSize: 3})
	le.Start()
	advance(10 * L)
	node := gossip.NewTestNode(gossip.NodeID(uuid.New()), "", nil)
	ask := func(incarnation, term uint64) voteReply {
		return le.answer(node, voteRequest{Kind: voteReal, Term: term, Incarnation: incarnation})
	}

	r := ask(1, 100)
	require.True(t, r.Granted && !r.Rival)
	r = ask(2, 101)
	require.False(t, r.Granted, "both processes were given the vote")
	require.True(t, r.Rival)
	require.True(t, ask(1, 100).Rival, "the first has to learn of the second as well")

	// The first is gone. The second is elected once its vote has expired.
	advance(L)
	r = ask(2, 101)
	require.True(t, r.Granted && !r.Rival)
	le.takeRelease(process{node.ID, 1}, 105)
	require.False(t, le.answer(gossip.NewTestNode(gossip.NodeID(uuid.New()), "", nil),
		voteRequest{Kind: voteReal, Term: 200, Incarnation: 9}).Granted, "the first one's release freed the vote of the second")
}

// The last call a watcher gets has the current state, also when that changes
// while the watcher is being registered.
func TestWatcherIsNotLeftWithAnOldState(t *testing.T) {
	le, _ := loneElection(t, nil)
	rounds := 20000
	if testing.Short() {
		rounds = 2000
	}
	for range rounds {
		var last atomic.Uint64
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			le.applyState(func() bool { le.currentTerm++; return true })
		}()
		cancel := le.WatchLeadership(func(_ bool, term uint64) { last.Store(term) })
		wg.Wait()
		require.Equal(t, le.Term(), last.Load())
		cancel()
	}
}

func TestWatcherMayRegisterAnother(t *testing.T) {
	le, _ := loneElection(t, nil)
	calls := 0
	le.WatchLeadership(func(_ bool, term uint64) {
		if term == 1 {
			le.WatchLeadership(func(bool, uint64) { calls++ })
		}
	})
	le.applyState(func() bool { le.currentTerm++; return true })
	require.NotZero(t, calls)
}

// Two nodes ask for one term, which they take from the clock. The leader so far asks
// in vain, stops leading and gives the term up; the other has won it. Followers of the
// first must stay with the second, not just take up its first message. Found by the
// soak test.
func TestTermGivenUpByOneAndWonByAnother(t *testing.T) {
	const L = time.Second
	le, advance := loneElection(t, &Config{LeaderTimeout: L, LeaderCheckInterval: L, MinClusterSize: 3})
	// Not started: its loop would drop leaders that are not in the list of nodes.
	le.voter.start(0, L)
	le.mayVote = true
	advance(10 * L)
	first := gossip.NewTestNode(gossip.NodeID(uuid.New()), "", nil)
	second := gossip.NewTestNode(gossip.NodeID(uuid.New()), "", nil)
	sent := time.Unix(1000, 0)
	hear := func(n *gossip.Node, term uint64) {
		sent = sent.Add(time.Millisecond)
		le.applyState(func() bool { return le.followLocked(n, 1, term, sent) })
	}
	follows := func(n *gossip.Node) bool {
		le.lock.RLock()
		defer le.lock.RUnlock()
		return le.hasLeader && le.leaderID == n.ID && le.clock().since(le.lastHeartbeat) == 0
	}
	const before, contested = 100, 200

	hear(first, before)
	require.True(t, follows(first))
	le.takeRelease(process{first.ID, 1}, contested)
	require.False(t, follows(first))
	hear(first, before)
	hear(first, contested)
	require.False(t, follows(first), "what was on its way when it gave up brought it back")

	hear(second, contested)
	require.True(t, follows(second))
	for range 3 {
		advance(L / 2)
		hear(second, contested)
		require.True(t, follows(second), "lost the leader because another gave its term up")
	}
	// This node learned of the release first and so holds the term for spent. The
	// leader has to find out, or it never has this vote.
	r := le.answer(second, voteRequest{Kind: voteReal, Term: contested, Elected: true, Incarnation: 1})
	require.False(t, r.Granted)
	require.Greater(t, r.Promised, uint64(contested))

	// A repeat of the release changes nothing, nor do messages of the first.
	le.takeRelease(process{first.ID, 1}, contested)
	hear(first, contested)
	require.True(t, follows(second))
	// The second can give it up too, and the first come back at a later one.
	le.takeRelease(process{second.ID, 1}, contested)
	advance(L / 2)
	hear(second, contested)
	require.False(t, follows(second))
	hear(first, contested+1)
	require.True(t, follows(first))
}
