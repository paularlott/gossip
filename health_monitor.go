package gossip

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/paularlott/gossip/hlc"
)

type HealthCheckType int

const (
	DirectPing HealthCheckType = iota
	SuspectRetry
	DeadNodeRetry
)

type HealthCheckTask struct {
	NodeID    NodeID
	TaskType  HealthCheckType
	Timestamp hlc.Timestamp
	node      *Node // whose checking flag the task holds
}

type HealthMonitor struct {
	cluster   *Cluster
	taskQueue chan HealthCheckTask
	// deadQueue is for dead nodes only, with workers of its own. A ping to one
	// usually holds its worker until it times out, and there can be many of
	// them: they must not keep nodes that are up from being checked.
	deadQueue chan HealthCheckTask
	ctx       context.Context
	wg        *sync.WaitGroup
}

func newHealthMonitor(cluster *Cluster) *HealthMonitor {
	return &HealthMonitor{
		cluster:   cluster,
		taskQueue: make(chan HealthCheckTask, cluster.config.HealthCheckQueueDepth),
		deadQueue: make(chan HealthCheckTask, cluster.config.HealthCheckQueueDepth),
		ctx:       cluster.shutdownContext,
		wg:        &cluster.shutdownWg,
	}
}

func (hm *HealthMonitor) start() {
	// Start worker pools
	for i := 0; i < hm.cluster.config.HealthWorkerPoolSize; i++ {
		hm.wg.Add(2)
		go hm.worker(hm.taskQueue)
		go hm.worker(hm.deadQueue)
	}

	// Start health scanner
	hm.wg.Add(1)
	go hm.scanner()

	// Start suspect retry scheduler
	hm.wg.Add(1)
	go hm.suspectRetryScheduler()

	// Start dead node retry scheduler
	hm.wg.Add(1)
	go hm.deadNodeRetryScheduler()
}

func (hm *HealthMonitor) scanner() {
	defer hm.wg.Done()

	ticker := time.NewTicker(hm.cluster.config.HealthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			hm.scanNodes()
		case <-hm.ctx.Done():
			return
		}
	}
}

func (hm *HealthMonitor) scanNodes() {
	now := hlc.Now().Time()
	suspectThreshold := time.Duration(hm.cluster.config.SuspectTimeout)

	aliveNodes := hm.cluster.nodes.getAllInStates([]NodeState{NodeAlive})
	for _, node := range aliveNodes {
		if node.ID == hm.cluster.localNode.ID {
			continue
		}

		timeSinceLastMessage := now.Sub(node.getLastActivity().Time())
		if timeSinceLastMessage > suspectThreshold {
			hm.enqueueHealthCheck(node.ID, DirectPing)
		}
	}
}

func (hm *HealthMonitor) suspectRetryScheduler() {
	defer hm.wg.Done()

	ticker := time.NewTicker(hm.cluster.config.SuspectRetryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			hm.retrySuspectNodes()
		case <-hm.ctx.Done():
			return
		}
	}
}

func (hm *HealthMonitor) retrySuspectNodes() {
	suspectNodes := hm.cluster.nodes.getAllInStates([]NodeState{NodeSuspect})
	for _, node := range suspectNodes {
		hm.enqueueHealthCheck(node.ID, SuspectRetry)
	}
}

func (hm *HealthMonitor) deadNodeRetryScheduler() {
	defer hm.wg.Done()

	ticker := time.NewTicker(hm.cluster.config.DeadNodeRetryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			hm.retryDeadNodes()
		case <-hm.ctx.Done():
			return
		}
	}
}

// retryDeadNodes pings the nodes that died within MaxDeadNodeRetryTime.
//
// After a partition this is what brings the sides back together: each holds the
// other for dead, and sends nothing to a dead node otherwise.
func (hm *HealthMonitor) retryDeadNodes() {
	hm.pingDeadNodes(func(dead time.Duration) bool { return dead < hm.cluster.config.MaxDeadNodeRetryTime })
}

// retryLongDeadNodes pings the others, for as long as they are kept. It is called
// less often: they are probably gone for good, but a partition that lasted this
// long has to heal as well.
func (hm *HealthMonitor) retryLongDeadNodes() {
	hm.pingDeadNodes(func(dead time.Duration) bool { return dead >= hm.cluster.config.MaxDeadNodeRetryTime })
}

func (hm *HealthMonitor) pingDeadNodes(due func(dead time.Duration) bool) {
	deadNodes := hm.cluster.nodes.getAllInStates([]NodeState{NodeDead})
	// With more of them than the queue holds, it must not be the same ones that
	// miss out every time.
	rand.Shuffle(len(deadNodes), func(i, j int) { deadNodes[i], deadNodes[j] = deadNodes[j], deadNodes[i] })
	now := hlc.Now().Time()
	for _, node := range deadNodes {
		if due(now.Sub(node.GetObservedStateTime().Time())) {
			hm.enqueueHealthCheck(node.ID, DeadNodeRetry)
		}
	}
}

// heardFromDead has a dead node pinged at once: it has just sent us something
// itself. Hearing it is not enough to take it for alive, as the link may work in
// that direction only.
func (hm *HealthMonitor) heardFromDead(node *Node) {
	hm.enqueueHealthCheck(node.ID, DeadNodeRetry)
}

// enqueueHealthCheck queues a check of the node, unless one is waiting or under
// way: with slow checks they would pile up otherwise.
func (hm *HealthMonitor) enqueueHealthCheck(nodeID NodeID, taskType HealthCheckType) {
	node := hm.cluster.nodes.get(nodeID)
	if node == nil || !node.checking.CompareAndSwap(false, true) {
		return
	}
	task := HealthCheckTask{
		NodeID:    nodeID,
		TaskType:  taskType,
		Timestamp: hlc.Now(),
		node:      node,
	}

	queue := hm.taskQueue
	if taskType == DeadNodeRetry {
		queue = hm.deadQueue
	}
	select {
	case queue <- task:
	default:
		node.checking.Store(false)
		if taskType != DeadNodeRetry { // those just wait for the next round
			hm.cluster.logger.Warn("health check queue full, dropping task for node", "node_id", nodeID.String())
		}
	}
}

func (hm *HealthMonitor) worker(queue <-chan HealthCheckTask) {
	defer hm.wg.Done()

	for {
		select {
		case task := <-queue:
			hm.processHealthCheck(task)
			if task.node != nil {
				task.node.checking.Store(false)
			}
		case <-hm.ctx.Done():
			return
		}
	}
}

func (hm *HealthMonitor) processHealthCheck(task HealthCheckTask) {
	node := hm.cluster.nodes.get(task.NodeID)
	if node == nil {
		return
	}

	// What the check finds only counts for the state it was made in. The node
	// may be found alive or say that it is leaving in the meantime, and neither
	// must be undone by a ping that went unanswered because it has left since,
	// or by an answer from just before.
	state, since := node.GetStateSnapshot()

	pong := hm.pingNode(context.Background(), node)
	if pong != nil {
		hm.answered(node, pong, state, since)
		return
	}

	switch state {
	case NodeAlive:
		hm.cluster.nodes.updateStateIfUnchanged(node.ID, NodeSuspect, since)
		hm.cluster.logger.Debug("marked node as suspect", "node_id", node.ID.String())

	case NodeSuspect:
		if hlc.Now().Time().Sub(since.Time()) > hm.cluster.config.DeadNodeTimeout {
			hm.cluster.nodes.updateStateIfUnchanged(node.ID, NodeDead, since)
			hm.cluster.logger.Debug("marked suspect node as dead", "node_id", node.ID.String())
		}
	}
}

// answered takes over the state that a node gives in answer to a ping, unless it has
// changed from what it was when the ping was sent.
func (hm *HealthMonitor) answered(node *Node, pong *pongMessage, state NodeState, since hlc.Timestamp) {
	if hm.cluster.nodes.updateStateIfUnchanged(node.ID, pong.NodeState, since) && state != pong.NodeState {
		hm.cluster.logger.Debug("node answered a ping", "node_id", node.ID.String(),
			"old_state", state.String(), "new_state", pong.NodeState.String())
	}
	node.updateLastActivity()
}

// pingNode pings the node and takes in what it says about itself, except for its
// state. It returns nil when there is no answer.
func (hm *HealthMonitor) pingNode(ctx context.Context, node *Node) *pongMessage {
	// Don't clear the address preemptively - let the transport resolve on demand.
	// Clearing before every ping forces DNS re-resolution which can timeout and
	// cause false suspect/dead transitions, especially in Nomad/Consul environments.

	pingMessage := &pingMessage{
		SenderID:      hm.cluster.localNode.ID,
		AdvertiseAddr: hm.cluster.localNode.AdvertisedAddr(),
		KeyWindow:     hm.cluster.keyWindow(),
		Caps:          hm.cluster.capabilities(),
	}

	pongMessage := &pongMessage{}
	err := hm.cluster.sendToWithResponseContext(ctx, node, pingMsg, pingMessage, pongMessage)
	if err != nil {
		return nil
	}

	// If we got a response, update our view of the node's address if needed
	hm.cluster.learnAddress(node, pongMessage.AdvertiseAddr)

	node.learn(pongMessage.KeyWindow, pongMessage.Caps)

	// Update metadata
	if node.metadata.update(pongMessage.Metadata, pongMessage.MetadataTimestamp, false) {
		hm.cluster.nodes.notifyMetadataChanged(node)
	}

	return pongMessage
}
