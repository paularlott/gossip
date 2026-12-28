package gossip

import (
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/paularlott/gossip/codec"
	"github.com/paularlott/gossip/codec/shamaton"
	"github.com/paularlott/gossip/hlc"
	"github.com/stretchr/testify/require"
)

const exchangeLimit = 64 << 10

// heavyNodes adds nodes with much metadata, more of them together than fits in a packet.
func heavyNodes(c *Cluster, count int, state NodeState) (ids []NodeID) {
	for range count {
		n := newNode(NodeID(uuid.New()), "127.0.0.1:1")
		n.observedState, n.observedStateTime = state, hlc.Now()
		n.metadata.update(map[string]interface{}{"big": strings.Repeat("x", 16<<10)}, hlc.Now(), false)
		c.nodes.addOrUpdate(n)
		ids = append(ids, n.ID)
	}
	return ids
}

// The peer refuses a packet above the limit, and this node takes the refusal of a request,
// or of the reply to it, for a sign that the peer is unwell.
func TestExchangeStaysWithinThePacketSize(t *testing.T) {
	for name, asks := range map[string]bool{"request": true, "reply": false} {
		t.Run(name, func(t *testing.T) {
			limit := func(cfg *Config) { cfg.TCPMaxPacketSize = exchangeLimit; cfg.Compressor = nil }
			a, b := startLiveCluster(t, limit), startLiveCluster(t, limit)
			require.NoError(t, a.Join([]string{b.localNode.AdvertisedAddr()}))
			from, to := a, b
			if !asks {
				from, to = b, a
			}
			ids := heavyNodes(from, 14, NodeDead)
			peer := a.GetNode(b.localNode.ID)
			require.NotNil(t, peer)

			told := func() bool {
				return !slices.ContainsFunc(ids, func(id NodeID) bool {
					n := to.GetNode(id)
					return n == nil || len(n.metadata.GetString("big")) != 16<<10
				})
			}
			for round := 0; !told(); round++ {
				require.Less(t, round, 500, "not all is told in time")
				a.exchangeState([]*Node{peer}, []NodeID{a.localNode.ID})
				require.Equal(t, NodeAlive, peer.GetObservedState(), "round %d", round)
			}
		})
	}
}

func TestMetadataTakesTurnsInTheExchange(t *testing.T) {
	for name, codec := range map[string]codec.Serializer{"json": codec.NewJSONCodec(), "msgpack": shamaton.New()} {
		t.Run(name, func(t *testing.T) {
			c := newUnitCluster(t, func(cfg *Config) { cfg.MsgCodec, cfg.TCPMaxPacketSize = codec, exchangeLimit })
			live, dead := heavyNodes(c, 10, NodeAlive), heavyNodes(c, 5, NodeDead)
			huge := heavyNodes(c, 1, NodeDead)[0]
			c.nodes.get(huge).metadata.update(map[string]interface{}{"big": strings.Repeat("x", 2*exchangeLimit)}, hlc.Now(), false)
			most := heavyNodes(c, 1, NodeAlive)[0] // fits only when it is the first
			c.nodes.get(most).metadata.update(map[string]interface{}{"big": strings.Repeat("x", 50<<10)}, hlc.Now(), false)

			var all []exchangeNodeState
			for _, id := range slices.Concat(live, dead, []NodeID{huge, most}) {
				s := c.nodes.get(id).exchangeState()
				s.Left = len(all)%2 == 0
				all = append(all, s)
			}
			told := map[NodeID]int{}
			for range 1200 {
				states := slices.Clone(all)
				c.fitStates(states)
				data, err := codec.Marshal(&states)
				require.NoError(t, err)
				require.LessOrEqual(t, len(data), exchangeLimit*7/8)
				some := false
				for i, s := range states {
					if s.MetadataTimestamp != 0 {
						require.Equal(t, all[i], s)
						told[s.ID]++
						some = true
						continue
					}
					want := all[i]
					want.Metadata, want.MetadataTimestamp = nil, 0
					require.Equal(t, want, s, "all but the metadata is always told")
				}
				require.True(t, some)
			}
			require.Zero(t, told[huge])
			for _, id := range append(live, most) {
				require.NotZero(t, told[id], "never had its turn")
				require.Less(t, told[id], told[dead[0]], "a live node can be asked itself")
			}
			for _, id := range dead {
				require.NotZero(t, told[id])
			}

			few := slices.Clone(all[:3])
			c.fitStates(few)
			require.Equal(t, all[:3], few, "all is told when it fits")
		})
	}
}

// A state without metadata leaves what is known of it alone.
func TestMetadataLeftOutIsNotEmpty(t *testing.T) {
	c := newUnitCluster(t)
	id := heavyNodes(c, 1, NodeAlive)[0]
	s := c.nodes.get(id).exchangeState()
	s.Metadata, s.MetadataTimestamp, s.State, s.StateTimestamp = nil, 0, NodeDead, hlc.Now()
	c.combineStates([]exchangeNodeState{s})
	require.Equal(t, NodeDead, c.nodes.get(id).GetObservedState())
	require.Len(t, c.nodes.get(id).metadata.GetString("big"), 16<<10)

	s.ID = NodeID(uuid.New())
	c.combineStates([]exchangeNodeState{s})
	require.Zero(t, c.nodes.get(s.ID).metadata.GetTimestamp())
	require.Contains(t, c.UnknownNodes(), s.ID)
}

func BenchmarkFitStates(b *testing.B) {
	c := newUnitCluster(b, func(cfg *Config) { cfg.MsgCodec = shamaton.New() })
	var states []exchangeNodeState
	for range 16 {
		n := newNode(NodeID(uuid.New()), "127.0.0.1:1")
		n.metadata.update(map[string]interface{}{"zone": "one", "runtimes": "docker,podman", "version": "1.0"}, hlc.Now(), false)
		states = append(states, n.exchangeState())
	}
	for b.Loop() {
		c.fitStates(states)
	}
}
