package leader

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip"
)

func at(d time.Duration) instant { return instant{mono: d, wall: time.Unix(1_000_000, 0).Add(d)} }

func TestVotesSuffice(t *testing.T) {
	cases := []struct {
		name             string
		own              int
		granted, refused []int
		want             bool
	}{
		{"alone", 1, []int{1}, nil, true},
		{"own quorum unset", 0, []int{0}, nil, true},
		{"nobody", 0, nil, nil, false},
		{"2 of 3", 2, []int{2, 2}, []int{2}, true},
		{"1 of 3", 2, []int{2}, []int{2, 2}, false},
		{"2 of 4", 3, []int{3, 3}, nil, false},
		{"3 of 4", 3, []int{3, 3, 3}, nil, true},
		{"one stale high voter granting is ignored", 3, []int{3, 3, 3, 5}, nil, true},
		{"one stale high voter does not count towards the majority", 3, []int{3, 3, 5}, nil, false},
		{"all with a stale high voter is a majority even for it", 3, []int{3, 3, 3, 5, 5}, nil, true},
		{"one stale high voter refusing is ignored", 2, []int{2, 2}, []int{3}, true},
		{"candidate thinks the cluster smaller, voters know better", 2, []int{2, 3}, nil, false},
		{"and has enough votes for them too", 2, []int{2, 3, 3}, nil, true},
		{"candidate that thinks it is alone, one voter knows better", 1, []int{1, 3}, nil, false},
		{"the same with the voter refusing", 1, []int{1}, []int{3}, false},
		{"two who are behind against three who are not", 2, []int{2, 2}, []int{3, 3, 3}, false},
		{"candidate thinks the cluster larger than its voters do", 3, []int{2, 2}, nil, false},
		{"order does not matter", 3, []int{5, 3, 1, 3}, nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := votesSuffice(tc.own, tc.granted, tc.refused); got != tc.want {
				t.Errorf("votesSuffice(%d, %v, %v) = %v", tc.own, tc.granted, tc.refused, got)
			}
		})
	}
}

// When every node agrees on the size of the cluster, no two disjoint sets of
// voters can both suffice, and any majority does.
func TestVotesSufficeIsAMajority(t *testing.T) {
	for n := 1; n <= 9; n++ {
		quorum := n/2 + 1
		votes := func(k int) []int {
			out := make([]int, k)
			for i := range out {
				out[i] = quorum
			}
			return out
		}
		for k := 0; k <= n; k++ {
			got := votesSuffice(quorum, votes(k), votes(n-k))
			if want := k >= quorum; got != want {
				t.Errorf("%d of %d: %v", k, n, got)
			}
			if got && votesSuffice(quorum, votes(n-k), votes(k)) {
				t.Errorf("both sides of %d/%d win", k, n-k)
			}
		}
	}
}

func TestVoter(t *testing.T) {
	const L = time.Second
	a, b := process{id: gossip.NodeID(uuid.New())}, process{id: gossip.NodeID(uuid.New())}
	ask := func(v *voter, now time.Duration, from process, term uint64) voteReply {
		t.Helper()
		before := *v
		r := v.consider(now, from, term, L, false)
		if !r.Granted && *v != before {
			t.Errorf("a refusal changed the voter: %+v became %+v", before, *v)
		}
		return r
	}
	ready := func() *voter { v := &voter{}; v.start(-L, L); return v }

	t.Run("no vote before Start or within a lease of it", func(t *testing.T) {
		v := &voter{}
		if ask(v, 0, a, 5).Granted {
			t.Error("voted before Start")
		}
		v.start(10*time.Second, L)
		if r := ask(v, 10*time.Second+L-1, a, 5); r.Granted || r.Wait != 1 {
			t.Errorf("within a lease of Start: %+v", r)
		}
		if !ask(v, 10*time.Second+L, a, 5).Granted {
			t.Error("refused after the wait")
		}
	})
	t.Run("one vote at a time", func(t *testing.T) {
		v := ready()
		if r := ask(v, 0, a, 5); !r.Granted || r.Promised != 5 || r.Lease != L {
			t.Fatalf("first vote: %+v", r)
		}
		if r := ask(v, L/4, b, 9); r.Granted || r.Promised != 5 || r.Wait != L-L/4 {
			t.Errorf("second candidate: %+v", r)
		}
		if !ask(v, L/2, a, 5).Granted {
			t.Error("renewal refused")
		}
		if ask(v, L, b, 9).Granted {
			t.Error("the renewal did not extend the vote")
		}
		if !ask(v, L/2+L, b, 9).Granted {
			t.Error("the vote did not lapse")
		}
	})
	t.Run("one node per term, never backwards", func(t *testing.T) {
		v := ready()
		ask(v, 0, a, 5)
		if ask(v, 2*L, b, 5).Granted {
			t.Error("the term went to a second node")
		}
		if ask(v, 2*L, b, 4).Granted {
			t.Error("a lower term was granted")
		}
		if !ask(v, 2*L, b, 6).Granted {
			t.Error("a higher term was refused")
		}
		if ask(v, 2*L, a, 5).Granted {
			t.Error("the old leader got its old term back")
		}
	})
	t.Run("the holder may raise its term", func(t *testing.T) {
		v := ready()
		ask(v, 0, a, 5)
		if !ask(v, L/2, a, 7).Granted || ask(v, L/2, a, 5).Granted {
			t.Error("a holder must be able to move to a higher term, and only that way")
		}
	})
	t.Run("a pre-vote changes nothing", func(t *testing.T) {
		v := ready()
		before := *v
		if !v.consider(0, a, 0, L, true).Granted || *v != before {
			t.Error("pre-vote")
		}
		ask(v, 0, a, 5)
		if v.consider(L/2, b, 0, L, true).Granted {
			t.Error("a pre-vote must be refused while the vote is taken")
		}
	})
	t.Run("a leader heard spends the term but keeps the promise", func(t *testing.T) {
		v := ready()
		ask(v, 0, a, 5)
		v.heard(b, 8)
		if ask(v, L/2, b, 8).Granted {
			t.Error("the promise to the first node was broken")
		}
		if ask(v, L/2, a, 5).Granted {
			t.Error("a renewal at a superseded term")
		}
		if !ask(v, L, b, 8).Granted {
			t.Error("the leader heard cannot get its own term")
		}
		v.heard(a, 3)
		if v.promised != 8 {
			t.Error("a lower term was taken")
		}
	})
	t.Run("release", func(t *testing.T) {
		v := ready()
		ask(v, 0, a, 5)
		if v.release(b, 5) || v.release(a, 4) {
			t.Error("released by the wrong node or term")
		}
		if ask(v, L/2, b, 6).Granted {
			t.Error("the vote was lost")
		}
		if !v.release(a, 5) || v.promised != 5 {
			t.Error("not released, or the term forgotten")
		}
		if ask(v, L/2, a, 5).Granted {
			t.Error("a request overtaken by its release was granted")
		}
		if !ask(v, L/2, b, 6).Granted {
			t.Error("the vote is not free")
		}
		if v.release(a, 5); ask(v, L/2, a, 7).Granted {
			t.Error("a repeated release freed somebody else's vote")
		}
	})
	t.Run("release before the request it undoes", func(t *testing.T) {
		v := ready()
		v.release(a, 5)
		if ask(v, 0, a, 5).Granted || !ask(v, 0, b, 6).Granted {
			t.Error("the late request must be refused and others served")
		}
	})
}

// Two processes with one node ID are two candidates.
func TestVoterTellsProcessesApart(t *testing.T) {
	const L = time.Second
	id := gossip.NodeID(uuid.New())
	first, second := process{id, 1}, process{id, 2}
	other := process{id: gossip.NodeID(uuid.New())}
	v := &voter{}
	v.start(-L, L)

	if !v.consider(0, first, 100, L, false).Granted {
		t.Fatal("setup")
	}
	if v.consider(L/2, second, 101, L, false).Granted || v.consider(L/2, second, 0, L, true).Granted {
		t.Error("the vote for the first was given to the second")
	}
	if !v.consider(L, second, 101, L, false).Granted {
		t.Error("a node that restarted cannot be elected after the old vote has expired")
	}
	if v.consider(L, first, 101, L, false).Granted {
		t.Error("one term for two processes")
	}
	// What the first has sent before it stopped arrives now.
	v.release(first, 105)
	if v.consider(L, other, 106, L, false).Granted {
		t.Error("a release by the first freed the vote for the second")
	}
}

func TestSightings(t *testing.T) {
	const L = time.Second
	s := sightings{}
	x, y := gossip.NodeID(uuid.New()), gossip.NodeID(uuid.New())
	for i, tc := range []struct {
		p    process
		now  time.Duration
		want bool
	}{
		{process{x, 1}, 0, false},
		{process{x, 1}, L / 4, false},
		{process{y, 2}, L / 4, false},
		{process{x, 2}, L / 2, true},
		{process{x, 1}, L, true},
		{process{x, 2}, 2 * L, false}, // the other has not been heard for a lease
	} {
		if got := s.add(tc.p, tc.now, L); got != tc.want {
			t.Errorf("%d: %v", i, got)
		}
	}
	for range 1000 {
		s.add(process{gossip.NodeID(uuid.New()), 1}, 10*L, L)
	}
	s.add(process{x, 1}, 12*L, L)
	if len(s) != 1 {
		t.Errorf("%d old ones are kept", len(s)-1)
	}
}

// With at least more than half of the nodes needed for every candidate, whatever
// each node takes for the size of the cluster, no two sets of voters without a
// node in common both suffice.
func TestDisjointVotersNeverBothSuffice(t *testing.T) {
	for n := 1; n <= 6; n++ {
		quorums := make([]int, n)
		for i := range quorums {
			quorums[i] = max(i+1, n/2+1) // MinClusterSize above half of n
		}
		if q, a, b := bothSuffice(n, quorums); q != nil {
			t.Errorf("%d nodes, quorums %v: %b and %b both suffice", n, q, a, b)
		}
	}
	// Without the floor nodes that disagree by one can be enough. This is why the
	// documentation asks for it.
	if q, _, _ := bothSuffice(4, []int{3/2 + 1, 4/2 + 1}); q == nil {
		t.Error("four nodes, some of which count three, were expected to be able to elect two leaders")
	}
}

// bothSuffice looks for an assignment of the given quorums to n nodes in which
// two disjoint sets of voters, each with a candidate among them, both win.
func bothSuffice(n int, quorums []int) (assigned []int, a, b int) {
	q := make([]int, n)
	wins := func(set int) bool {
		var granted []int
		least := 0
		for i := range n {
			if set&(1<<i) != 0 {
				granted = append(granted, q[i])
				if least == 0 || q[i] < least {
					least = q[i]
				}
			}
		}
		return votesSuffice(least, granted, nil)
	}
	total := 1
	for range n {
		total *= len(quorums)
	}
	for c := range total {
		for i := range q {
			q[i] = quorums[c%len(quorums)]
			c /= len(quorums)
		}
		for a := 1; a < 1<<n; a++ {
			if !wins(a) {
				continue
			}
			rest := (1<<n - 1) &^ a
			for b := rest; b > 0; b = (b - 1) & rest {
				if wins(b) {
					return slices.Clone(q), a, b
				}
			}
		}
	}
	return nil, 0, 0
}

func TestLease(t *testing.T) {
	l := newLease(at(0), time.Second)
	if !l.valid(at(0)) || !l.valid(at(899*time.Millisecond)) || l.valid(at(900*time.Millisecond)) {
		t.Error("a lease lasts nine tenths of the votes behind it")
	}
	if (lease{}).valid(at(0)) {
		t.Error("the zero lease is valid")
	}
	// The monotonic clock stopped while the machine slept.
	slept := at(100 * time.Millisecond)
	slept.wall = slept.wall.Add(time.Minute)
	if l.valid(slept) {
		t.Error("a suspended leader kept its lease")
	}
	// The wall clock was set back.
	back := at(950 * time.Millisecond)
	back.wall = back.wall.Add(-time.Hour)
	if l.valid(back) {
		t.Error("setting the wall clock back extended a lease")
	}
}

func TestNextTerm(t *testing.T) {
	now := time.UnixMilli(1000)
	for known, want := range map[uint64]uint64{0: 1000, 999: 1000, 1000: 1001, 5000: 5001} {
		if got := nextTerm(known, now); got != want {
			t.Errorf("nextTerm(%d) = %d, want %d", known, got, want)
		}
	}
	if got := nextTerm(3, time.UnixMilli(-5)); got != 4 {
		t.Errorf("a clock before 1970 gave term %d", got)
	}
}

func TestBallotWait(t *testing.T) {
	b := newBallot(3, 5)
	b.add(voteReply{Granted: true, Quorum: 3, Lease: time.Second})
	for _, w := range []time.Duration{900, 300, 500} {
		b.add(voteReply{Quorum: 3, Wait: w})
	}
	if got := b.wait(); got != 500 {
		t.Errorf("two more votes are free after 500, got %d", got)
	}
	if b.lost() == false { // one granted, one pending, three needed
		t.Error("the round cannot be won any more")
	}
}

func TestVoteMessageType(t *testing.T) {
	const r = gossip.ReservedMsgsStart
	for _, tc := range []struct{ heartbeat, forget, vote, want gossip.MessageType }{
		{0, 0, 0, gossip.LeaderVoteMsg},
		{r + 50, 0, 0, gossip.LeaderVoteMsg},
		{r + 50, r + 51, 0, r + 52},
		{r + 52, r + 51, 0, r + 53},
		{r + 50, r + 51, r + 60, r + 60},
		{r + 50, r + 51, r + 50, r + 52},
		{gossip.LeaderVoteMsg, 0, 0, gossip.LeaderVoteMsg + 1},
	} {
		got := normalizeConfig(&Config{HeartbeatMessageType: tc.heartbeat, ForgetMessageType: tc.forget, VoteMessageType: tc.vote})
		if got.VoteMessageType != tc.want {
			t.Errorf("%+v: got %d", tc, got.VoteMessageType)
		}
	}
	if got := normalizeConfig(nil).VoteMessageType; got != gossip.LeaderVoteMsg {
		t.Errorf("nil config: %d", got)
	}
}

// Once a majority of those asked has settled a round, no answer still to come settles
// it otherwise, whatever quorum that names. A leader need not wait for the last ones.
func TestLateAnswersChangeNothing(t *testing.T) {
	for asked := 1; asked <= 5; asked++ {
		own := asked/2 + 1
		quorums := asked + 3 // up to more than there are nodes
		var try func(granted, refused []int)
		try = func(granted, refused []int) {
			before := votesSuffice(own, granted, refused)
			if len(granted)+len(refused) == asked {
				return
			}
			for q := own; q <= quorums; q++ {
				for _, next := range [][2][]int{{append(slices.Clone(granted), q), refused}, {granted, append(slices.Clone(refused), q)}} {
					if before && !votesSuffice(own, next[0], next[1]) {
						t.Fatalf("%d asked: won with %v against %v, and no more with %v against %v", asked, granted, refused, next[0], next[1])
					}
					try(next[0], next[1])
				}
			}
		}
		try(nil, nil)
	}
}
