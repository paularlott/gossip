package gossip

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip/hlc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pongFrom makes the cluster's mock transport answer pings with a pong in the given state.
func pongFrom(c *Cluster, state NodeState, addr string, metadata map[string]interface{}) {
	unitTransport(c).replyWith(c.config.MsgCodec, &pongMessage{
		NodeID: NodeID(uuid.New()), AdvertiseAddr: addr, MetadataTimestamp: hlc.Now(), Metadata: metadata, NodeState: state,
	})
}

// takeTasks takes the health checks waiting in the monitor's queue, without their timestamps.
func takeTasks(c *Cluster) []HealthCheckTask {
	var tasks []HealthCheckTask
	for {
		var task HealthCheckTask
		select {
		case task = <-c.healthMonitor.taskQueue:
		case task = <-c.healthMonitor.deadQueue:
		default:
			return tasks
		}
		task.node.checking.Store(false)
		task.Timestamp, task.node = 0, nil
		tasks = append(tasks, task)
	}
}

func TestProcessHealthCheck(t *testing.T) {
	tests := []struct {
		name      string
		start     NodeState
		task      HealthCheckType
		answers   bool          // the node answers the ping
		deadAfter time.Duration // DeadNodeTimeout
		want      NodeState
	}{
		{"ping answered", NodeAlive, DirectPing, true, time.Hour, NodeAlive},
		{"ping unanswered", NodeAlive, DirectPing, false, time.Hour, NodeSuspect},
		{"suspect answers", NodeSuspect, SuspectRetry, true, time.Hour, NodeAlive},
		{"suspect silent, not yet dead", NodeSuspect, SuspectRetry, false, time.Hour, NodeSuspect},
		{"suspect silent past the timeout", NodeSuspect, SuspectRetry, false, -1, NodeDead},
		{"dead answers", NodeDead, DeadNodeRetry, true, time.Hour, NodeAlive},
		{"dead stays dead", NodeDead, DeadNodeRetry, false, time.Hour, NodeDead},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newUnitCluster(t, func(c *Config) { c.DeadNodeTimeout = tt.deadAfter })
			if tt.answers {
				pongFrom(c, NodeAlive, "127.0.0.1:8001", nil)
			}
			node := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
			c.nodes.addOrUpdate(node)
			c.nodes.updateState(node.ID, tt.start)
			node.lastMessageTime = hlc.FromTime(time.Now().Add(-time.Hour))

			c.healthMonitor.processHealthCheck(HealthCheckTask{NodeID: node.ID, TaskType: tt.task, Timestamp: hlc.Now()})

			assert.Equal(t, tt.want, node.GetObservedState())
			sends := unitTransport(c).sends()
			require.Len(t, sends, 1)
			assert.Equal(t, pingMsg, sends[0].msgType)
			if tt.answers {
				assert.True(t, time.Since(node.getLastActivity().Time()) < time.Minute, "an answer counts as activity")
			}
		})
	}

	t.Run("unknown node", func(t *testing.T) {
		c := newUnitCluster(t)
		c.healthMonitor.processHealthCheck(HealthCheckTask{NodeID: NodeID(uuid.New()), TaskType: DirectPing})
		assert.Empty(t, unitTransport(c).sends())
	})
}

// A pong brings the node's new address and metadata with it.
func TestPingNodeAddressUpdate(t *testing.T) {
	c := newUnitCluster(t)
	pongFrom(c, NodeAlive, "127.0.0.1:9999", map[string]interface{}{"key": "val"})
	node := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
	c.nodes.addOrUpdate(node)

	require.NotNil(t, c.healthMonitor.pingNode(context.Background(), node))

	assert.Equal(t, "127.0.0.1:9999", node.AdvertisedAddr())
	assert.Equal(t, "val", node.metadata.GetString("key"))
}

func TestHealthMonitorSchedulers(t *testing.T) {
	old := hlc.FromTime(time.Now().Add(-time.Hour))

	t.Run("scan pings alive nodes that have been silent", func(t *testing.T) {
		c := newUnitCluster(t)
		c.localNode.lastMessageTime = old
		silent := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
		silent.lastMessageTime = old
		chatty := newNode(NodeID(uuid.New()), "127.0.0.1:8002")
		suspect := newNode(NodeID(uuid.New()), "127.0.0.1:8003")
		suspect.observedState, suspect.lastMessageTime = NodeSuspect, old
		for _, n := range []*Node{silent, chatty, suspect} {
			c.nodes.addOrUpdate(n)
		}

		c.healthMonitor.scanNodes()

		assert.Equal(t, []HealthCheckTask{{NodeID: silent.ID, TaskType: DirectPing}}, takeTasks(c),
			"not the local node, a node that spoke recently, or a node already suspect")
	})

	t.Run("suspect nodes are retried", func(t *testing.T) {
		c := newUnitCluster(t)
		suspect := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
		suspect.observedState = NodeSuspect
		c.nodes.addOrUpdate(suspect)
		c.nodes.addOrUpdate(newNode(NodeID(uuid.New()), "127.0.0.1:8002"))

		c.healthMonitor.retrySuspectNodes()

		assert.Equal(t, []HealthCheckTask{{NodeID: suspect.ID, TaskType: SuspectRetry}}, takeTasks(c))
	})

	t.Run("dead nodes are retried within MaxDeadNodeRetryTime", func(t *testing.T) {
		c := newUnitCluster(t, func(c *Config) { c.MaxDeadNodeRetryTime = 10 * time.Minute })
		recent, ancient := agedNode(NodeDead, time.Minute), agedNode(NodeDead, time.Hour)
		c.nodes.addOrUpdate(recent)
		c.nodes.addOrUpdate(ancient)

		c.healthMonitor.retryDeadNodes()

		assert.Equal(t, []HealthCheckTask{{NodeID: recent.ID, TaskType: DeadNodeRetry}}, takeTasks(c))
	})

	t.Run("nodes dead for longer are left to the slow round", func(t *testing.T) {
		c := newUnitCluster(t, func(c *Config) { c.MaxDeadNodeRetryTime = 10 * time.Minute })
		recent, ancient := agedNode(NodeDead, time.Minute), agedNode(NodeDead, 50*time.Minute)
		c.nodes.addOrUpdate(recent)
		c.nodes.addOrUpdate(ancient)

		c.healthMonitor.retryLongDeadNodes()

		assert.Equal(t, []HealthCheckTask{{NodeID: ancient.ID, TaskType: DeadNodeRetry}}, takeTasks(c))
	})

	t.Run("a node is not queued twice", func(t *testing.T) {
		c := newUnitCluster(t)
		node := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
		c.nodes.addOrUpdate(node)
		c.healthMonitor.enqueueHealthCheck(node.ID, DirectPing)
		c.healthMonitor.enqueueHealthCheck(node.ID, DirectPing)
		assert.Len(t, takeTasks(c), 1)
	})

	t.Run("a full queue drops the task", func(t *testing.T) {
		c := newUnitCluster(t, func(c *Config) { c.HealthCheckQueueDepth = 1 })
		first, second := newNode(NodeID(uuid.New()), "127.0.0.1:8001"), newNode(NodeID(uuid.New()), "127.0.0.1:8002")
		c.nodes.addOrUpdate(first)
		c.nodes.addOrUpdate(second)
		c.healthMonitor.enqueueHealthCheck(first.ID, DirectPing)
		c.healthMonitor.enqueueHealthCheck(second.ID, SuspectRetry)

		assert.Equal(t, []HealthCheckTask{{NodeID: first.ID, TaskType: DirectPing}}, takeTasks(c))
		c.healthMonitor.enqueueHealthCheck(second.ID, SuspectRetry)
		assert.Len(t, takeTasks(c), 1, "a dropped check does not stand in the way of the next")
	})
}

// The running monitor takes a node that stops answering from alive through suspect to dead.
func TestHealthMonitorRuns(t *testing.T) {
	c := newUnitCluster(t, func(c *Config) {
		c.HealthCheckInterval = 10 * time.Millisecond
		c.SuspectTimeout = 10 * time.Millisecond
		c.SuspectRetryInterval = 10 * time.Millisecond
		c.DeadNodeTimeout = 50 * time.Millisecond
	})
	node := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
	c.nodes.addOrUpdate(node)

	c.Start()

	require.Eventually(t, func() bool { return node.GetObservedState() == NodeDead }, 5*time.Second, 10*time.Millisecond)
}

// A node changes state while a ping to it is out. What the ping finds is about the state from before, so it must
// not undo the change: above all, a node that said it is leaving and then stopped is not a suspect.
func TestHealthCheckOvertakenByNews(t *testing.T) {
	for _, tt := range []struct {
		name    string
		start   NodeState
		news    NodeState
		answers bool
	}{
		{"leaves and does not answer", NodeAlive, NodeLeaving, false},
		{"answers and then leaves", NodeSuspect, NodeLeaving, true},
		{"is heard from after all", NodeSuspect, NodeAlive, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newUnitCluster(t, func(c *Config) { c.DeadNodeTimeout = -1 })
			pongFrom(c, NodeAlive, "127.0.0.1:8001", nil)
			node := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
			c.nodes.addOrUpdate(node)
			c.nodes.updateState(node.ID, tt.start)
			tr := unitTransport(c)
			answer := tr.replyFn
			tr.replyFn = func(n *Node, p *Packet) (*Packet, error) {
				c.nodes.updateState(node.ID, tt.news)
				if !tt.answers {
					return nil, errors.New("no answer")
				}
				return answer(n, p)
			}

			c.healthMonitor.processHealthCheck(HealthCheckTask{NodeID: node.ID, TaskType: DirectPing})
			assert.Equal(t, tt.news, node.GetObservedState())
		})
	}
}

// Nothing but the node being alive again brings back one that left: not pings while it still runs, not its
// periodic metadata, and not a message from before it left that took the long way round.
func TestNodeThatLeftStaysGone(t *testing.T) {
	c := newUnitCluster(t)
	node := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
	c.nodes.addOrUpdate(node)
	var changes []NodeState
	c.HandleNodeStateChangeFunc(func(n *Node, _ NodeState) { changes = append(changes, n.GetObservedState()) })
	metadata := func(sent time.Time, state NodeState) {
		p := requestPacket(t, c, metadataUpdateMsg, node.ID, metadataUpdateMessage{NodeState: state})
		p.MessageID = MessageID(hlc.FromTime(sent))
		require.NoError(t, c.handleMetadataUpdate(node, p))
	}
	now := time.Now()

	leave := requestPacket(t, c, nodeLeaveMsg, node.ID, nil)
	leave.MessageID = MessageID(hlc.FromTime(now))
	require.NoError(t, c.handleNodeLeave(node, leave))
	metadata(now.Add(-time.Second), NodeAlive)
	require.Equal(t, NodeLeaving, node.GetObservedState(), "an older message brought it back")

	c.nodes.updateState(node.ID, NodeDead) // LeavingNodeTimeout
	died := node.GetObservedStateTime()
	pongFrom(c, NodeLeaving, "127.0.0.1:8001", nil)
	c.healthMonitor.processHealthCheck(HealthCheckTask{NodeID: node.ID, TaskType: DeadNodeRetry})
	metadata(now.Add(time.Second), NodeLeaving)
	require.Equal(t, NodeDead, node.GetObservedState())
	require.Equal(t, died, node.GetObservedStateTime(), "it would never be old enough to be dropped")
	require.Equal(t, []NodeState{NodeLeaving, NodeDead}, changes)

	// It joins again, and later leaves again.
	metadata(now.Add(2*time.Second), NodeAlive)
	require.Equal(t, NodeAlive, node.GetObservedState())
	metadata(now.Add(3*time.Second), NodeLeaving)
	require.Equal(t, NodeLeaving, node.GetObservedState())
}

// A request from a node held for dead has it pinged at once; what is only gossiped in its name does not.
func TestRequestFromDeadNode(t *testing.T) {
	c := newUnitCluster(t)
	dead, alive := agedNode(NodeDead, time.Minute), newNode(NodeID(uuid.New()), "127.0.0.1:8002")
	c.nodes.addOrUpdate(dead)
	c.nodes.addOrUpdate(alive)
	receive := func(from *Node, request bool) {
		p := requestPacket(t, c, UserMsg, from.ID, nil)
		p.MessageID = MessageID(hlc.Now())
		if request {
			p.SetReplyChan(make(chan *Packet, 1))
		}
		c.handleIncomingPacket(p)
	}

	receive(dead, false)
	receive(alive, true)
	assert.Empty(t, takeTasks(c))
	receive(dead, true)
	receive(dead, true)
	assert.Equal(t, []HealthCheckTask{{NodeID: dead.ID, TaskType: DeadNodeRetry}}, takeTasks(c), "once")

	c.ForgetNode(dead.ID)
	receive(dead, true)
	assert.Empty(t, takeTasks(c), "a forgotten node")
}

// Any number of dead nodes, each holding its worker until the ping times out, leaves the checks of the others alone.
func TestDeadNodesDoNotStarveOtherChecks(t *testing.T) {
	c := newUnitCluster(t, func(c *Config) {
		c.DeadNodeRetryInterval = 10 * time.Millisecond
		c.HealthCheckInterval = 10 * time.Millisecond
		c.SuspectRetryInterval = 10 * time.Millisecond
	})
	pongFrom(c, NodeAlive, "127.0.0.1:8001", nil)
	tr := unitTransport(c)
	answer := tr.replyFn
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) }) // before the cluster is stopped, which waits for the workers
	var pinging atomic.Int32
	tr.replyFn = func(n *Node, p *Packet) (*Packet, error) {
		if n.AdvertisedAddr() == "dead" {
			pinging.Add(1)
			<-hang
			return nil, errors.New("timed out")
		}
		return answer(n, p)
	}
	for range 1000 {
		n := agedNode(NodeDead, time.Minute)
		n.advertiseAddr = "dead"
		c.nodes.addOrUpdate(n)
	}
	c.Start()
	require.Eventually(t, func() bool { return int(pinging.Load()) == c.config.HealthWorkerPoolSize }, 5*time.Second, time.Millisecond)

	suspect := newNode(NodeID(uuid.New()), "127.0.0.1:8001")
	suspect.observedState = NodeSuspect
	c.nodes.addOrUpdate(suspect)
	require.Eventually(t, suspect.Alive, 2*time.Second, time.Millisecond)
}
