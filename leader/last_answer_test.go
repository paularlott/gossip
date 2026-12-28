package leader

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
	"github.com/paularlott/gossip/internal/clustertest"
	"github.com/stretchr/testify/require"
)

// A round is decided without the voter that answers last. When that is always the same
// one, what only it knows has to reach the leader all the same.

type clockedNode struct {
	*clustertest.Node
	el *LeaderElection
}

// clockedElection starts a node whose clock is ahead by so much. Its lease is a second,
// and it takes two votes to lead.
func clockedElection(t *testing.T, id, addr string, ahead time.Duration, seeds ...*clockedNode) *clockedNode {
	t.Helper()
	opts := []clustertest.Option{clustertest.WithConfig(func(c *gossip.Config) { c.NodeID = id })}
	if addr != "" {
		opts = append(opts, clustertest.WithAddr(addr))
	}
	n := clustertest.NewNode(t, id[:4], opts...)
	cfg := DefaultConfig()
	cfg.LeaderCheckInterval = 100 * time.Millisecond
	cfg.LeaderTimeout = time.Second
	cfg.MinClusterSize = 2
	el := NewLeaderElection(n.Cluster, cfg)
	c := &skewedClock{}
	c.wall.Store(int64(ahead))
	el.clock = c.now
	el.Start()
	n.OnStop(el.Stop)
	for _, s := range seeds {
		n.Join(t, s.Node)
	}
	return &clockedNode{n, el}
}

func threeIDs() []string {
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}
	slices.Sort(ids)
	return ids
}

// answersLast slows the links of n to the others and back.
func answersLast(n *clockedNode, others ...*clockedNode) {
	for _, o := range others {
		n.Net.Delay(o.ID(), 5*time.Millisecond, 8*time.Millisecond)
		o.Net.Delay(n.ID(), 5*time.Millisecond, 8*time.Millisecond)
	}
}

// A node whose clock was ahead has led. It and another restart with the clock right
// while the third is cut off, so that the terms start anew far below what that knows.
func TestTermsBelowWhatTheLastToAnswerKnows(t *testing.T) {
	ids := threeIDs()
	a := clockedElection(t, ids[0], "", time.Hour)
	b := clockedElection(t, ids[1], "", time.Hour, a)
	c := clockedElection(t, ids[2], "", 0, a)
	require.Eventually(t, func() bool {
		return c.el.HasLeader() && !c.el.IsLeader() && c.el.Term() > uint64(time.Now().Add(30*time.Minute).UnixMilli())
	}, 20*time.Second, 5*time.Millisecond, "no leader from the clock that is ahead")

	c.Net.Cut()
	a.Crash()
	b.Crash()
	a = clockedElection(t, ids[0], a.Addr, 0)
	b = clockedElection(t, ids[1], b.Addr, 0, a)
	require.Eventually(t, func() bool { return a.el.HasLeader() && b.el.HasLeader() }, 20*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return !c.el.HasLeader() }, 20*time.Second, 5*time.Millisecond)

	answersLast(c, a, b)
	c.Net.Uncut()
	answersLast(c, a, b)
	c.Join(t, a.Node)
	c.Join(t, b.Node)
	require.Eventually(t, func() bool {
		return c.el.HasLeader() && (c.el.Term() == a.el.Term() || c.el.Term() == b.el.Term())
	}, 15*time.Second, 5*time.Millisecond, "the third node never follows the leader")
}

// The voter that answers last holds the leader's term for spent, as when it has heard
// first that another who asked for the same one gave it up.
func TestTermSpentAtTheLastToAnswer(t *testing.T) {
	ids := threeIDs()
	n := []*clockedNode{clockedElection(t, ids[0], "", 0)}
	n = append(n, clockedElection(t, ids[1], "", 0, n[0]))
	n = append(n, clockedElection(t, ids[2], "", 0, n[0]))
	for _, x := range n {
		clustertest.WaitAlive(t, x.Cluster, 3)
	}
	var els []*LeaderElection
	for _, x := range n {
		els = append(els, x.el)
	}
	l := n[waitLeading(t, els)]
	rest := slices.DeleteFunc(slices.Clone(n), func(x *clockedNode) bool { return x == l })
	slow := rest[1]
	answersLast(slow, l, rest[0])
	time.Sleep(300 * time.Millisecond)
	since, term, leading := l.el.Tenure()
	require.True(t, leading)

	slow.el.lock.Lock()
	slow.el.voter.promised, slow.el.voter.owner = term, process{}
	slow.el.voter.holder, slow.el.voter.expiry = process{}, 0
	slow.el.lock.Unlock()
	require.Eventually(t, func() bool {
		slow.el.lock.RLock()
		defer slow.el.lock.RUnlock()
		return slow.el.voter.holder == l.el.self
	}, 10*time.Second, 5*time.Millisecond, "the leader never has this vote again")
	now, higher, leading := l.el.Tenure()
	require.True(t, leading)
	require.Equal(t, since, now, "moving up counted as another tenure")
	require.Greater(t, higher, term)
}

// Another process with this node's ID may be known only to a voter that answers last.
func TestLastAnswerTellsOfARival(t *testing.T) {
	const L = time.Second
	le, advance := loneElection(t, &Config{LeaderTimeout: L, LeaderCheckInterval: L, MinClusterSize: 3})
	le.voter.start(0, L)
	le.learn(voteReply{Rival: true})
	require.Equal(t, L, le.voter.readyAt, "its own earlier life was taken for a rival")
	advance(3 * L)
	le.learn(voteReply{Granted: true, Promised: 7, Rival: true})
	require.Equal(t, 4*L, le.voter.readyAt, "it goes on voting")
	require.EqualValues(t, 7, le.highest)
}
