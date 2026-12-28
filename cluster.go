package gossip

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip/hlc"
	"github.com/paularlott/logger"
)

var (
	ErrUnsupportedAddressFormat = fmt.Errorf("unsupported address format")
)

const (
	PROTOCOL_VERSION = 1
)

type Cluster struct {
	config              *Config
	logger              logger.Logger
	shutdownContext     context.Context
	cancelFunc          context.CancelFunc
	shutdownWg          sync.WaitGroup
	msgHistory          *messageHistory
	transport           Transport
	nodes               *nodeList
	localNode           *Node
	incarnation         uint64
	nodeIDIsNew         bool // see NodeIDIsNew
	handlers            *handlerRegistry
	broadcastQueue      chan *broadcastQItem
	gossipEventHandlers *EventHandlers[GossipHandler]
	gossipTicker        *time.Ticker
	gossipInterval      time.Duration
	broadcastQItemPool  sync.Pool
	seedPeers           []string
	lastPeerRecovery    time.Time
	peerRecoveryTicker  *time.Ticker
	healthMonitor       *HealthMonitor
	joinQueue           chan *joinRequest
	peerRecoveryMu      sync.RWMutex

	// forgotten holds the nodes ForgetNode dropped, with when, so that second-hand reports of them (state
	// exchange, join replies) do not bring them back while other nodes still remember them; the node itself
	// contacting us again (a join either way) clears it.
	forgottenMu sync.Mutex
	forgotten   map[NodeID]time.Time

	// unmet holds the nodes that others report alive and that have not been joined yet, with when that was last
	// said. They are not in the node list. Guarded by forgottenMu.
	unmet map[NodeID]time.Time
}

type broadcastQItem struct {
	packet        *Packet
	transportType TransportType
	excludePeers  []NodeID
	peers         []*Node
}

type joinRequest struct {
	nodeAddr string
}

func NewCluster(config *Config) (*Cluster, error) {

	// Merge the config with the default so all fields are set
	if config == nil {
		config = DefaultConfig()
	}

	if config.AdvertiseAddr == "" {
		config.AdvertiseAddr = config.BindAddr
	}

	if config.Logger == nil {
		config.Logger = logger.NewNullLogger()
	}

	// Check we have a codec for encoding and decoding messages
	if config.MsgCodec == nil {
		return nil, fmt.Errorf("missing MsgCodec")
	}

	// Check we have a transport
	if config.Transport == nil {
		return nil, fmt.Errorf("missing Transport")
	}

	if config.MsgHistoryShardCount <= 0 || config.MsgHistoryShardCount&(config.MsgHistoryShardCount-1) != 0 {
		return nil, fmt.Errorf("MsgHistoryShardCount must be a positive power of two")
	}

	if config.NodeShardCount <= 0 || config.NodeShardCount&(config.NodeShardCount-1) != 0 {
		return nil, fmt.Errorf("NodeShardCount must be a positive power of two")
	}

	// Check the encrypt key, it must be either 16, 24, or 32 bytes to select AES-128, AES-192, or AES-256.
	if len(config.EncryptionKey) != 0 && len(config.EncryptionKey) != 16 && len(config.EncryptionKey) != 24 && len(config.EncryptionKey) != 32 {
		return nil, fmt.Errorf("invalid encrypt key length: must be 0, 16, 24, or 32 bytes")
	}

	var u uuid.UUID
	var err error
	nodeIDIsNew := config.NodeID == "" || config.NodeIDIsNew

	// If Node ID is given in the config, use it
	if config.NodeID != "" {
		u, err = uuid.Parse(config.NodeID)
		if err != nil {
			return nil, fmt.Errorf("invalid Node ID: %v", err)
		}
	} else {
		// Generate a new UUID for the node ID
		u, err = uuid.NewV7()
		if err != nil {
			u = uuid.New()
		}
	}

	ctx, baseCancel := context.WithCancel(context.Background())
	cluster := &Cluster{
		config:              config,
		logger:              config.Logger.WithGroup("gossip"),
		shutdownContext:     ctx,
		msgHistory:          newMessageHistory(config),
		localNode:           newNodeWithTags(NodeID(u), config.AdvertiseAddr, config.Tags),
		nodeIDIsNew:         nodeIDIsNew,
		incarnation:         newIncarnation(time.Now()),
		handlers:            newHandlerRegistry(),
		broadcastQueue:      make(chan *broadcastQItem, config.SendQueueSize),
		gossipEventHandlers: NewEventHandlers[GossipHandler](),
		broadcastQItemPool:  sync.Pool{New: func() interface{} { return new(broadcastQItem) }},
		transport:           config.Transport,
		seedPeers:           make([]string, 0),
		joinQueue:           make(chan *joinRequest, config.JoinQueueSize),
	}
	cluster.cancelFunc = func() {
		baseCancel()
		cluster.shutdownWg.Wait()
	}

	cluster.nodes = newNodeList(cluster)
	cluster.healthMonitor = newHealthMonitor(cluster)

	cluster.localNode.ProtocolVersion = PROTOCOL_VERSION
	cluster.localNode.ApplicationVersion = config.ApplicationVersion
	cluster.localNode.metadata.update(make(map[string]interface{}, 0), hlc.Now(), true)

	if len(cluster.config.EncryptionKey) == 0 && cluster.config.Cipher != nil {
		return nil, fmt.Errorf("crypter is set but no encryption key is provided")
	}
	if st := cluster.socketTransport(); st != nil && cluster.config.Cipher != nil {
		if err := st.setEncryptionKeys(cluster.config.EncryptionKey, cluster.config.PreviousEncryptionKeys); err != nil {
			return nil, err
		}
	}

	// Add the local node to the node list and setup handlers
	cluster.nodes.addOrUpdate(cluster.localNode)
	cluster.localNode.metadata.SetOnLocalChange(func(ts hlc.Timestamp, data map[string]interface{}) {
		// Handle the meta data change locally
		cluster.nodes.notifyMetadataChanged(cluster.localNode)

		// Send to the cluster
		cluster.sendMessage(nil, TransportBestEffort, cluster.getMaxTTL(), metadataUpdateMsg, metadataUpdateMessage{
			MetadataTimestamp: ts,
			Metadata:          data,
			NodeState:         cluster.localNode.GetObservedState(),
			KeyWindow:         cluster.keyWindow(),
			Caps:              cluster.capabilities(),
			AdvertiseAddr:     cluster.localNode.AdvertisedAddr(),
		})
	})

	if st, ok := cluster.transport.(streamTransport); ok {
		st.SetStreamHandler(cluster.serveStream)
	}

	cluster.logger.Info("cluster selected transport", "transport", cluster.transport.Name())

	return cluster, nil
}

func (c *Cluster) Start() {
	// Start the transport
	if err := c.transport.Start(c.shutdownContext, &c.shutdownWg); err != nil {
		c.logger.WithError(err).Error("failed to start transport")
		panic(fmt.Errorf("failed to start cluster: %w", err))
	}

	// Start the send workers
	for range c.config.NumSendWorkers {
		c.shutdownWg.Add(1)
		go c.broadcastWorker()
	}

	// Start the incoming workers
	for range c.config.NumIncomingWorkers {
		c.shutdownWg.Add(1)
		go c.acceptPackets()
	}

	// Start join workers
	for range c.config.NumJoinWorkers {
		c.shutdownWg.Add(1)
		go c.joinWorker()
	}

	// Register the system message handlers
	c.registerSystemHandlers()

	// Start the gossip runners
	c.metadataGossipManager()
	c.stateGossipManager()
	c.gossipManager()
	c.nodeCleanupManager()
	c.peerRecoveryManager()
	c.healthMonitor.start()

	c.logger.Info("cluster started", "node_id", c.localNode.ID.String())
}

func (c *Cluster) Stop() {
	c.logger.Info("starting cluster shutdown")

	if c.localNode.GetObservedState() != NodeLeaving {
		c.Leave()
	}

	if c.msgHistory != nil {
		c.msgHistory.stop()
	}

	if c.cancelFunc != nil {
		c.cancelFunc()
	}

	// Wait for all goroutines to finish
	c.shutdownWg.Wait()

	c.logger.Info("cluster stopped")
}

func (c *Cluster) waitForJitter(delay time.Duration) bool {
	if delay <= 0 {
		return true
	}

	select {
	case <-time.After(delay):
		return true
	case <-c.shutdownContext.Done():
		return false
	}
}

// learnAddress takes the address a node gave for itself, in a message of its own (a join, a join reply, a ping, a
// pong or a metadata update), when it differs from the one held: the node restarted somewhere else under the same ID
// (a rescheduled container that kept its data). Left as it was, this node would keep dialling the old address for as
// long as it runs, while the node's own traffic keeps it counted alive. Addresses other nodes report (state exchange,
// the list of a join reply) are never taken for a known node: see combineStates.
func (c *Cluster) learnAddress(node *Node, addr string) {
	if node == nil || node.ID == c.localNode.ID {
		return
	}
	old := node.AdvertisedAddr()
	if node.updateAdvertisedAddr(addr) {
		c.logger.Info("node address changed", "node_id", node.ID.String(), "old_address", old, "new_address", addr)
	}
}

func (c *Cluster) joinWorker() {
	defer c.shutdownWg.Done()

	for {
		select {
		case req := <-c.joinQueue:
			c.joinPeer(req.nodeAddr)
		case <-c.shutdownContext.Done():
			return
		}
	}
}

func (c *Cluster) Join(peers []string) error {
	joinList := make([]string, 0, len(peers))

	// If http then we have to compare at the domain / port level
	localAdvertiseAddr := c.localNode.AdvertisedAddr()
	if strings.HasPrefix(localAdvertiseAddr, "http://") || strings.HasPrefix(localAdvertiseAddr, "https://") {
		self, err := url.Parse(localAdvertiseAddr)
		if err != nil {
			return fmt.Errorf("invalid advertise address: %v", err)
		}

		for _, peerAddr := range peers {
			peer, err := url.Parse(peerAddr)
			if err != nil {
				return fmt.Errorf("invalid peer address: %v", err)
			}

			if self.Host == peer.Host && self.Port() == peer.Port() {
				continue
			}

			joinList = append(joinList, peerAddr)
		}
	} else {
		// Look through the list of peers and skip our own address
		for _, peerAddr := range peers {
			if peerAddr == c.config.AdvertiseAddr {
				continue
			}
			joinList = append(joinList, peerAddr)
		}
	}

	if len(joinList) == 0 {
		return fmt.Errorf("no peers provided")
	}

	// Shuffle the peers, many nodes may be using the same peer list so shuffling helps to spread the load
	rand.Shuffle(len(joinList), func(i, j int) {
		joinList[i], joinList[j] = joinList[j], joinList[i]
	})

	wg := sync.WaitGroup{}
	wg.Add(len(joinList))

	// Join the cluster by attempting to connect to as many peers as possible
	for _, peerAddr := range joinList {
		go func(peerAddr string) {
			defer wg.Done()

			c.logger.Trace("attempting to join peer", "address", peerAddr)
			c.joinPeer(peerAddr)
		}(peerAddr)
	}

	wg.Wait()

	// Remember the peers so we can use them for recovery
	c.peerRecoveryMu.Lock()
	c.seedPeers = append(c.seedPeers, joinList...)
	c.peerRecoveryMu.Unlock()

	return nil
}

func (c *Cluster) joinPeer(peerAddr string) {
	joinMsg := &joinMessage{
		ID:                 c.localNode.ID,
		AdvertiseAddr:      c.localNode.AdvertisedAddr(),
		State:              c.localNode.GetObservedState(),
		Tags:               c.localNode.GetTags(),
		MetadataTimestamp:  c.localNode.metadata.GetTimestamp(),
		Metadata:           c.localNode.metadata.GetAll(),
		ProtocolVersion:    PROTOCOL_VERSION,
		ApplicationVersion: c.config.ApplicationVersion,
		KeyWindow:          c.keyWindow(),
		Caps:               c.capabilities(),
	}

	// Create a node for the peer
	node := newNode(EmptyNodeID, peerAddr)

	// Attempt to join the peer
	joinReply := &joinReplyMessage{}
	err := c.sendToWithResponse(node, nodeJoinMsg, &joinMsg, &joinReply)
	if err != nil {
		c.logger.Warn("failed to join peer", "error", err, "address", peerAddr)
		return
	}

	if !joinReply.Accepted {
		c.logger.Warn("peer rejected join request", "address", peerAddr, "reason", joinReply.RejectReason)
		return
	}

	c.logger.Debug("received join reply", "peer_id", joinReply.NodeID.String(), "peer_tags", joinReply.Tags)

	// Create node with tags from join reply: the node answered us itself, so it is not forgotten
	node = newNodeWithTags(joinReply.NodeID, joinReply.AdvertiseAddr, joinReply.Tags)
	node = c.nodes.addIfNotExists(node)
	c.remembered(joinReply.NodeID)
	// A node already known (from before it moved, or from the list of another node's join reply, which may be out of
	// date) has just told us its address itself.
	c.learnAddress(node, joinReply.AdvertiseAddr)
	// A peer held dead has just answered us itself: it is alive, as a dead-node retry that got an answer finds. Left
	// dead, every join reply listing it queues another join to it, and two such peers listing each other keep the join
	// worker dialling them without pause (a connection each) until the next dead-node retry.
	if node.GetObservedState() == NodeDead {
		c.nodes.updateState(node.ID, NodeAlive)
	}
	node.learn(joinReply.KeyWindow, joinReply.Caps)

	// Update the copy of the nodes metadata and notify so that NodeGroups
	// (which filter by metadata criteria) can evaluate the node.
	// addIfNotExists fires state change notification before metadata is set,
	// so without this explicit notification, metadata-filtered groups would
	// never see the node.
	if node.metadata.update(joinReply.Metadata, joinReply.MetadataTimestamp, false) {
		c.nodes.notifyMetadataChanged(node)
	}

	// Run the list of nodes that we've been given and attempt to join with any we don't know
	// or any we have marked as dead/leaving (they may have recovered)
	for _, peer := range joinReply.Nodes {
		if c.isForgotten(peer.ID) {
			continue
		}
		existing := c.nodes.get(peer.ID)
		if existing == nil || existing.DeadOrLeft() {
			if existing == nil {
				c.logger.Trace("joining unknown peer", "peer_id", peer.ID.String(), "address", peer.AdvertiseAddr)

				// Create a preliminary node with tags from the join reply
				prelimNode := newNodeWithTags(peer.ID, peer.AdvertiseAddr, peer.Tags)
				c.nodes.addIfNotExists(prelimNode)
			} else {
				c.logger.Trace("re-joining dead/leaving peer", "peer_id", peer.ID.String(), "address", peer.AdvertiseAddr)
			}

			req := &joinRequest{
				nodeAddr: peer.AdvertiseAddr,
			}

			select {
			case c.joinQueue <- req:
			default:
				c.logger.Warn("join queue full, dropping join request for node", "peer_id", peer.ID.String(), "address", peer.AdvertiseAddr)
			}
		}
	}
}

func (c *Cluster) peerRecoveryManager() {
	c.shutdownWg.Add(1)
	go func() {
		defer c.shutdownWg.Done()
		// Do a fast initial seed peer recovery shortly after startup.
		// This handles simultaneous restarts where initial Join() calls fail
		// because peers haven't started yet. We retry seed peers after a short
		// delay instead of waiting for the full PeerRecoveryInterval (30s).
		initialDelay := 3*time.Second + time.Duration(rand.Int63n(int64(2*time.Second)))
		if !c.waitForJitter(initialDelay) {
			return
		}
		c.retrySeedPeers()

		// Then do another fast retry to catch any stragglers
		if !c.waitForJitter(5*time.Second + time.Duration(rand.Int63n(int64(2*time.Second)))) {
			return
		}
		c.retrySeedPeers()

		c.peerRecoveryTicker = time.NewTicker(c.config.PeerRecoveryInterval)
		defer c.peerRecoveryTicker.Stop()

		for {
			select {
			case <-c.peerRecoveryTicker.C:
				c.checkPeerConnectivity()
				c.healthMonitor.retryLongDeadNodes()
			case <-c.shutdownContext.Done():
				return
			}
		}
	}()
}

func (c *Cluster) checkPeerConnectivity() {
	c.peerRecoveryMu.RLock()
	seedPeers := append([]string(nil), c.seedPeers...)
	lastPeerRecovery := c.lastPeerRecovery
	c.peerRecoveryMu.RUnlock()

	// Skip if no seed peers configured
	if len(seedPeers) == 0 {
		return
	}

	// Skip if we recently attempted recovery (prevent spam)
	if time.Since(lastPeerRecovery) < c.config.PeerRecoveryInterval/2 {
		return
	}

	aliveCount := c.nodes.getAliveCount()
	seedPeerCount := len(seedPeers)

	// Calculate the threshold (50% of seed peers)
	threshold := seedPeerCount / 2
	if seedPeerCount%2 == 1 {
		threshold++ // Round up for odd numbers
	}

	// Trigger recovery if alive nodes <= 50% of seed peers
	if aliveCount <= threshold {
		reason := fmt.Sprintf("alive nodes (%d) <= 50%% of seed peers (%d/%d)", aliveCount, threshold, seedPeerCount)
		c.logger.Warn("triggering peer recovery", "reason", reason)
		c.peerRecoveryMu.Lock()
		c.lastPeerRecovery = time.Now()
		c.peerRecoveryMu.Unlock()

		for _, peer := range seedPeers {
			req := &joinRequest{
				nodeAddr: peer,
			}

			select {
			case c.joinQueue <- req:
			default:
				c.logger.Warn("join queue full, dropping join request for node", "address", peer)
			}
		}
	} else {
		c.logger.Trace("cluster health good", "alive_nodes", aliveCount, "threshold", threshold, "seed_peers", seedPeerCount)
	}
}

// retrySeedPeers attempts to re-join all seed peers that aren't currently alive.
// Used during initial startup to handle simultaneous cluster restarts.
func (c *Cluster) retrySeedPeers() {
	c.peerRecoveryMu.RLock()
	seedPeers := append([]string(nil), c.seedPeers...)
	c.peerRecoveryMu.RUnlock()

	if len(seedPeers) == 0 {
		return
	}

	for _, peer := range seedPeers {
		req := &joinRequest{
			nodeAddr: peer,
		}

		select {
		case c.joinQueue <- req:
		default:
			c.logger.Warn("join queue full, dropping seed peer retry", "address", peer)
		}
	}

	// Also do an early state exchange with any known alive peers
	// to speed up cluster convergence after simultaneous restarts
	candidates := c.GetCandidates()
	if len(candidates) > 0 {
		c.exchangeState(candidates, []NodeID{c.localNode.ID})
	}
}

// Marks the local node as leaving and broadcasts this state to the cluster
func (c *Cluster) Leave() {
	c.logger.Debug("local node is leaving the cluster")

	// Update our local node state to leaving
	c.nodes.updateState(c.localNode.ID, NodeLeaving)

	// Broadcast the leaving message
	c.sendMessage(nil, TransportBestEffort, c.getMaxTTL(), nodeLeaveMsg, nil)

	// Give some time for the leave messages to be sent before shutting down
	time.Sleep(100 * time.Millisecond)

	c.logger.Debug("leave message broadcast completed")
}

func (c *Cluster) acceptPackets() {
	defer c.shutdownWg.Done()

	for {
		select {
		case incomingPacket := <-c.transport.PacketChannel():
			if incomingPacket != nil {
				c.handleIncomingPacket(incomingPacket)
			}

		case <-c.shutdownContext.Done():
			return
		}
	}
}

func (c *Cluster) handleIncomingPacket(packet *Packet) {
	// If the sender is us or already seen then ignore the message
	if packet.SenderID == c.localNode.ID || c.msgHistory.contains(packet.SenderID, packet.MessageID) {
		packet.Release()
		return
	}

	// With MaxPacketAge, a packet from too far in the past or future is refused: the history keeps every message
	// until it would be refused here, so no captured packet can be replayed once it has left the history.
	if c.config.MaxPacketAge > 0 && !withinAge(packet.MessageID, c.config.MaxPacketAge, time.Now()) {
		c.logger.Debug("refusing packet outside MaxPacketAge", "sender_id", packet.SenderID.String(),
			"message_time", hlc.Timestamp(packet.MessageID).Time())
		packet.Release()
		return
	}

	// If message has a target node ID and it's not us, ignore it
	if packet.MessageType != nodeJoinMsg && packet.TargetNodeID != nil && *packet.TargetNodeID != c.localNode.ID {
		packet.Release()
		return
	}

	// If message has a tag and we don't have that tag, ignore it (but still forward)
	hasTag := packet.Tag == nil || c.localNode.HasTag(*packet.Tag)

	// Record the message in the message history
	c.msgHistory.recordMessage(packet.SenderID, packet.MessageID)

	// Record activity from the sender
	senderNode := c.nodes.get(packet.SenderID)
	if senderNode != nil {
		senderNode.updateLastActivity()

		// A request comes straight from its sender, unlike what is gossiped.
		if packet.awaitingReply() && senderNode.GetObservedState() == NodeDead {
			c.healthMonitor.heardFromDead(senderNode)
		}
	}

	// Forward packets to nodes with matching tags. Requests awaiting a reply
	// are point-to-point and never forwarded; everything else is, however it
	// arrived. (This used to test CanReply, which is also true for
	// fire-and-forget packets delivered over TCP, so nothing received over TCP
	// was ever re-gossiped: in TCP-only clusters, and for any packet too large
	// for UDP, broadcasts stopped at the sender's first fan-out.)
	if !packet.awaitingReply() {
		var transportType TransportType
		if packet.arrivedReliably() {
			transportType = TransportReliable
		} else {
			transportType = TransportBestEffort
		}
		c.enqueuePacketForBroadcast(packet.AddRef(), transportType, []NodeID{c.localNode.ID, packet.SenderID}, nil)
	}

	// If we don't have the tag, skip processing
	if !hasTag {
		packet.Release()
		return
	}

	// If we don't know the sender then unless it's a join message ignore it
	if senderNode == nil && packet.MessageType != nodeJoinMsg && packet.MessageType != pingMsg {
		packet.Release()
		return
	}

	// Run the message handler. dispatch takes ownership of the packet and
	// releases it before returning, so anything needed afterwards (here the
	// message type for the log line) must be captured first: once released the
	// packet may already have been reused from the pool by another goroutine.
	msgType := packet.MessageType
	h := c.handlers.getHandler(msgType)
	if h == nil {
		packet.Release()
		return
	}
	if err := h.dispatch(c, senderNode, packet); err != nil {
		c.logger.Warn("error dispatching packet", "error", err, "message_type", msgType)
	}
}

// CalcFanOut determines how many peers should receive a message
// when broadcasting information throughout the cluster. It implements a
// logarithmic scaling approach to balance network traffic and propagation speed.
func (c *Cluster) CalcFanOut() int {
	totalNodes := float64(c.nodes.getAliveCount() + c.nodes.getSuspectCount())
	if totalNodes <= 0 {
		return 0
	}

	basePeerCount := math.Ceil(math.Log2(totalNodes) * c.config.FanOutMultiplier)
	cap := 10.0

	return int(math.Min(totalNodes, math.Max(3, math.Min(basePeerCount, cap))))
}

// CalcPayloadSize determines how many items should be included
// in a gossip payload. This is used when exchanging state information to limit
// the size of individual gossip messages.
//
// This is meant for controlling the volume of data, not the number of nodes
// to contact.
func (c *Cluster) CalcPayloadSize(totalItems int) int {
	if totalItems <= 0 {
		return 0
	}

	basePayloadSize := math.Ceil(math.Log2(float64(totalItems))*c.config.StateExchangeMultiplier) + 2
	cap := 16.0

	return int(math.Min(float64(totalItems), math.Max(3, math.Min(basePayloadSize, cap))))
}

// getMaxTTL calculates the maximum Time-To-Live (hop count) for gossip messages
// based on the current cluster size. TTL determines how many times a message
// can be forwarded before being dropped, preventing infinite message loops
// while ensuring adequate propagation coverage.
//
// The TTL is calculated using logarithmic scaling to balance message reach
// with network overhead:
// - Small clusters (2-4 nodes): TTL of 3-4 hops
// - Medium clusters (16-32 nodes): TTL of 5-6 hops
// - Large clusters (100+ nodes): TTL of 7-8 hops (capped)
//
// Returns 0 if no alive nodes exist, ensuring messages don't propagate
// in empty clusters.
func (c *Cluster) getMaxTTL() uint8 {
	totalNodes := c.nodes.getAliveCount()
	if totalNodes <= 0 {
		return 0
	}

	basePeerCount := math.Ceil(math.Log2(float64(totalNodes))*c.config.TTLMultiplier) + 2
	cap := 8.0

	return uint8(math.Max(1, math.Min(basePeerCount, cap)))
}

// Exchange the state of a random subset of nodes with the given nodes
func (c *Cluster) exchangeState(nodes []*Node, exclude []NodeID) {

	// Get a random selection of nodes, excluding specified nodes
	// Include dead nodes in the gossip to prevent resurrection
	randomNodes := c.nodes.getRandomNodesInStates(
		c.CalcPayloadSize(c.nodes.getAliveCount()+c.nodes.getLeavingCount()+c.nodes.getSuspectCount()+c.nodes.getDeadCount()),
		[]NodeState{NodeAlive, NodeSuspect, NodeLeaving, NodeDead},
		exclude,
	)

	// No nodes to exchange, this is fine
	if len(randomNodes) == 0 {
		return
	}

	// Create the state exchange message
	var peerStates []exchangeNodeState
	for _, n := range randomNodes {
		peerStates = append(peerStates, n.exchangeState())
	}
	c.fitStates(peerStates)

	for _, node := range nodes {
		var peerResponseStates []exchangeNodeState

		// Exchange state with the peer
		asked, since := node.GetStateSnapshot()
		err := c.sendToWithResponse(
			node,
			pushPullStateMsg,
			&peerStates,
			&peerResponseStates,
		)
		if err != nil {
			c.logger.Warn("failed to exchange state with node", "node_id", node.ID.String())
			if asked == NodeAlive {
				c.nodes.updateStateIfUnchanged(node.ID, NodeSuspect, since) // it may have said that it is leaving
			}
		} else {
			if node.GetObservedState() == NodeSuspect {
				c.nodes.updateState(node.ID, NodeAlive)
				c.logger.Warn("node recovered from suspect", "node_id", node.ID.String())
			}
			node.updateLastActivity()

			c.combineStates(peerResponseStates)
		}
	}
}

// fitStates leaves metadata out of what is told to another node when it would not fit in
// a packet: one that is too large is refused, and the sender would take the other for
// unwell. A state without metadata, or its timestamp, says that nothing is told of it.
//
// Live nodes go without before the others, who cannot be asked any more. They come first
// in one round of four all the same, and the order is otherwise random each time, so that
// all are told in time however much the others have. What does not fit in even alone is
// left out always.
func (c *Cluster) fitStates(states []exchangeNodeState) {
	limit := c.config.TCPMaxPacketSize
	if limit <= 0 {
		limit = readBoundedBodyFallback
	}
	limit -= limit / 8 // for the header, encryption and what the codec puts between them
	size := func(v any) int {
		data, err := c.config.MsgCodec.Marshal(v)
		if err != nil {
			return 0 // sending it will say so
		}
		return len(data)
	}
	if size(&states) <= limit {
		return
	}

	full := slices.Clone(states)
	for i := range states {
		states[i].Metadata, states[i].MetadataTimestamp = nil, 0
	}
	left := limit - size(&states)
	order := rand.Perm(len(states))
	if rand.Intn(4) != 0 {
		slices.SortStableFunc(order, func(a, b int) int {
			live := func(i int) int {
				if states[i].State == NodeAlive {
					return 1
				}
				return 0
			}
			return live(a) - live(b)
		})
	}
	for _, i := range order {
		if full[i].MetadataTimestamp == 0 {
			continue
		}
		if more := size(&full[i]) - size(&states[i]); more <= left {
			states[i] = full[i]
			left -= more
		}
	}
}

// Combine the received states with our own to form a complete view of the cluster state
func (c *Cluster) combineStates(remoteStates []exchangeNodeState) {
	for _, state := range remoteStates {
		// Skip us, and nodes we were told to forget (second-hand news of them is stale)
		if state.ID == c.localNode.ID || c.isForgotten(state.ID) {
			continue
		}

		localNode := c.nodes.get(state.ID)
		if localNode == nil {
			// We don't know about this node yet
			// For dead/leaving nodes, we need to store them as tombstones to prevent resurrection
			// by other nodes that might gossip them as alive
			if state.State == NodeDead || state.State == NodeLeaving {
				c.logger.Trace("storing tombstone for unknown node", "node_id", state.ID.String(), "state", state.State.String())
				node := newNode(state.ID, state.AdvertiseAddr)
				node.mu.Lock()
				node.observedState = state.State
				node.observedStateTime = state.StateTimestamp
				node.left = state.Left || state.State == NodeLeaving
				node.mu.Unlock()
				if state.MetadataTimestamp != 0 {
					node.metadata.update(state.Metadata, state.MetadataTimestamp, false)
				}
				c.nodes.addOrUpdate(node)
				continue
			}

			// For alive nodes, attempt to join them
			c.noteUnmet(state.ID)
			req := &joinRequest{
				nodeAddr: state.AdvertiseAddr,
			}

			select {
			case c.joinQueue <- req:
			default:
				c.logger.Warn("join queue full, dropping join request for node", "peer_id", state.ID.String(), "address", state.AdvertiseAddr)
			}
		} else {
			// Node exists locally, need to merge states intelligently
			c.logger.Trace("merging state for existing node", "node_id", state.ID.String())

			// What others know of its metadata is taken if it is later than what it has told us itself:
			// the timestamp is its own, and this node may be out of its reach since.
			if state.MetadataTimestamp != 0 && localNode.metadata.update(state.Metadata, state.MetadataTimestamp, false) {
				c.nodes.notifyMetadataChanged(localNode)
			}

			// Don't update advertise addresses from state exchange gossip.
			// State exchange is secondhand information — node A tells us about
			// node B's address. The authoritative source for a node's address
			// is the node itself, communicated directly via join or ping/pong.
			// Accepting address changes from gossip causes stale addresses to
			// overwrite correct ones during rolling deploys or address changes.
			currentState, currentTS := localNode.GetStateSnapshot()
			currentAddr := localNode.AdvertisedAddr()

			if currentAddr != state.AdvertiseAddr {
				c.logger.Debug("ignoring address change from gossip (not authoritative)", "node_id", state.ID.String(), "current_address", currentAddr, "gossip_address", state.AdvertiseAddr)
			}

			// If the remote state timestamp is newer then we need to consider what's being reported
			// Of a dead node the later news is taken also when it was dead before: it may have left then, and
			// come back since and crashed, or the other way round.
			if state.StateTimestamp.After(currentTS) && (state.State != currentState || state.State == NodeDead) {
				// Accept state transitions when remote has newer information.
				// For Alive/Suspect transitions from Dead, also attempt a join to
				// re-establish a direct connection with the recovered node.
				if state.State == NodeAlive || state.State == NodeSuspect {
					if currentState == NodeDead || currentState == NodeLeaving {
						// Node recovered according to a peer with newer info - accept and re-join
						c.nodes.updateStateWithTimestamp(localNode.ID, state.State, state.StateTimestamp, state.Left)
						c.logger.Debug("node recovered via state exchange", "node_id", state.ID.String(), "new_state", state.State.String())

						req := &joinRequest{nodeAddr: state.AdvertiseAddr}
						select {
						case c.joinQueue <- req:
						default:
						}
					}
				} else {
					// Accept transitions to Leaving or Dead
					c.nodes.updateStateWithTimestamp(localNode.ID, state.State, state.StateTimestamp, state.Left)
				}
			}
		}
	}
}

// Enqueue a packet for broadcasting to peers.
// If useReliable is true, the packet will be sent reliably, if false it will be sent over UDP if it's small enough or TCP otherwise.
func (c *Cluster) enqueuePacketForBroadcast(packet *Packet, transportType TransportType, excludePeers []NodeID, peers []*Node) {

	// Once the packets TTL is 0 we don't forward it stops it bouncing around the cluster
	if packet.TTL == 0 {
		packet.Release()
		return
	}
	packet.TTL--

	item := c.broadcastQItemPool.Get().(*broadcastQItem)
	item.packet = packet
	item.transportType = transportType
	item.excludePeers = excludePeers
	item.peers = peers

	// Use non-blocking send to avoid getting stuck if queue is full
	select {
	case c.broadcastQueue <- item:
		// Successfully queued
	default:
		// Queue full, log and skip this message
		c.logger.Warn("broadcast queue is full, skipping message")

		item.packet.Release()
		item.packet = nil
		item.excludePeers = nil
		item.peers = nil
		c.broadcastQItemPool.Put(item)
	}
}

func (c *Cluster) broadcastWorker() {
	defer c.shutdownWg.Done()

	for {
		select {
		case item := <-c.broadcastQueue:

			// Get the peer subset to send the packet to
			if item.peers == nil {
				if item.packet.Tag != nil {
					// For tagged messages, only send to nodes with that tag
					item.peers = c.nodes.getRandomNodesWithTag(c.CalcFanOut(), *item.packet.Tag, item.excludePeers)
				} else {
					// For untagged messages, send to all nodes
					item.peers = c.nodes.getRandomNodes(c.CalcFanOut(), item.excludePeers)
				}
			}

			for _, node := range item.peers {
				if node.ID != c.localNode.ID { // Make sure to exclude the local node
					if err := c.transport.Send(item.transportType, node, item.packet); err != nil {
						c.logger.Debug("failed to send packet to peers", "error", err)
					}
				}
			}
			// Release the packet and return the item to the pool. Clear every
			// reference so a pooled item never pins (or leaks) a packet or a
			// peer slice from a previous broadcast.
			item.packet.Release()
			item.packet = nil
			item.excludePeers = nil
			item.peers = nil
			c.broadcastQItemPool.Put(item)

		case <-c.shutdownContext.Done():
			return
		}
	}
}

func (c *Cluster) LocalNode() *Node {
	return c.localNode
}

// Get the local nodes metadata for read and write access
func (c *Cluster) LocalMetadata() *Metadata {
	return c.localNode.metadata
}

func (c *Cluster) Nodes() []*Node {
	return c.nodes.getAll()
}

func (c *Cluster) AliveNodes() []*Node {
	return c.nodes.getAllInStates([]NodeState{NodeAlive})
}

// RoutableNodes returns the nodes that are alive or suspect (see
// Node.Routable), the local node included — the candidates worth sending
// to. Use AliveNodes when only fully healthy nodes should count, e.g. quorum.
func (c *Cluster) RoutableNodes() []*Node {
	return c.nodes.getAllInStates([]NodeState{NodeAlive, NodeSuspect})
}

func (c *Cluster) GetNodesByTag(tag string) []*Node {
	return c.nodes.getByTag(tag)
}

func (c *Cluster) GetNode(id NodeID) *Node {
	return c.nodes.get(id)
}

func (c *Cluster) GetNodeByIDString(id string) *Node {
	nodeID, err := uuid.Parse(id)
	if err != nil {
		return nil
	}
	return c.nodes.get(NodeID(nodeID))
}

func (c *Cluster) NumNodes() int {
	return c.nodes.getAliveCount() + c.nodes.getSuspectCount() + c.nodes.getLeavingCount() + c.nodes.getDeadCount()
}

// newIncarnation numbers a life of a node: the start time, in its upper bits so
// that a later life has a higher number, and random bits to keep two apart that
// started together.
func newIncarnation(now time.Time) uint64 {
	const random = 20
	return uint64(max(now.UnixMilli(), 1))<<random | uint64(rand.Int63n(1<<random))
}

// Incarnation identifies this run of the node: a process that is restarted, or
// a second one started with the same NodeID, has another. Protocols that have to
// tell those apart send it along. A later one is higher as long as the node's
// clock was not set back in between, so a higher number does mean a later start
// while a lower one proves nothing.
func (c *Cluster) Incarnation() uint64 { return c.incarnation }

// NodeIDIsNew reports whether this is the first run of any process with this node's ID:
// it was generated for this cluster, or Config.NodeIDIsNew says so.
func (c *Cluster) NodeIDIsNew() bool { return c.nodeIDIsNew }

// MaxPacketSize returns Config.TCPMaxPacketSize, the largest message that can be
// exchanged, for protocols that split what does not fit. Zero means that there
// is no limit.
func (c *Cluster) MaxPacketSize() int { return c.config.TCPMaxPacketSize }

// DeadNodeTimeout returns how long a suspect node is given before it is declared
// dead. Useful for deriving timings that must outlast failure detection, such as
// how long a membership count should be steady before it is trusted.
func (c *Cluster) DeadNodeTimeout() time.Duration {
	return c.config.DeadNodeTimeout
}

// NodeRetentionTime returns how long dead nodes are retained as tombstones
// before being dropped from the node list.
func (c *Cluster) NodeRetentionTime() time.Duration {
	return c.config.NodeRetentionTime
}

// AskNode asks a node directly whether it is alive, whatever this node takes it for,
// and within ctx. It is for those who are about to act on a node's death: that may be
// news from others, which cannot reach it though this one can. A node that answers is
// alive in this node's view from then on, so that its death, if it does die, is an event
// again. incarnation tells which process answered (see Incarnation), zero if it is of a
// version that does not say. A node that says it is leaving counts as not alive.
func (c *Cluster) AskNode(ctx context.Context, id NodeID) (incarnation uint64, alive bool) {
	node := c.nodes.get(id)
	if node == nil {
		return 0, false
	}
	state, since := node.GetStateSnapshot()
	pong := c.healthMonitor.pingNode(ctx, node)
	if pong == nil {
		return 0, false
	}
	c.healthMonitor.answered(node, pong, state, since)
	return pong.Incarnation, pong.NodeState == NodeAlive
}

// ForgetNode drops a node from the local node list entirely, discarding any
// tombstone for it.
//
// This is an operator action for permanently decommissioned nodes. Because a
// crashed node is indistinguishable from a partitioned one, the cluster keeps
// counting it so that quorum calculations stay conservative. Calling ForgetNode
// asserts, from outside the cluster, that the node is genuinely gone — which lets
// quorum shrink safely in a way the cluster cannot infer on its own.
//
// The local node cannot be forgotten. Returns true if a node was removed. One that this
// node has only heard of (UnknownNodes) is forgotten too, but was not there to remove.
//
// Note this only affects the local view. Other nodes retain their own tombstones
// until they are told, or until NodeRetentionTime elapses, so call it on each
// surviving node if you want the whole cluster to shrink its baseline.
func (c *Cluster) ForgetNode(id NodeID) bool {
	if id == c.localNode.ID {
		return false
	}
	known := c.nodes.get(id) != nil
	c.forgottenMu.Lock()
	if _, heard := c.unmet[id]; !known && !heard {
		c.forgottenMu.Unlock()
		return false
	}
	delete(c.unmet, id)
	if c.forgotten == nil {
		c.forgotten = map[NodeID]time.Time{}
	}
	c.forgotten[id] = time.Now()
	c.forgottenMu.Unlock()
	c.nodes.remove(id)
	return known
}

// noteUnmet records that others report a node alive that is not in the node list.
func (c *Cluster) noteUnmet(id NodeID) {
	c.forgottenMu.Lock()
	defer c.forgottenMu.Unlock()
	if c.unmet == nil {
		c.unmet = map[NodeID]time.Time{}
	}
	c.unmet[id] = time.Now()
}

// UnknownNodes returns the nodes that this one knows to exist without knowing what
// they are, that is their metadata: others report them, but they have not been in
// touch with this node, perhaps because it cannot reach them. Whoever has to know all
// the nodes of a kind cannot tell whether these are among them. It leaves out those
// that have left the cluster or were forgotten.
func (c *Cluster) UnknownNodes() []NodeID {
	// In this order: a node is in the node list before it is taken out of unmet.
	c.pruneUnmet()
	c.forgottenMu.Lock()
	ids := slices.Collect(maps.Keys(c.unmet))
	c.forgottenMu.Unlock()
	for _, n := range c.nodes.getAll() {
		if n.ID != c.localNode.ID && !n.HasLeft() && !n.metadataKnown() && !slices.Contains(ids, n.ID) {
			ids = append(ids, n.ID)
		}
	}
	return ids
}

// pruneUnmet drops the nodes that have been met by now, or not heard of for long.
func (c *Cluster) pruneUnmet() {
	c.forgottenMu.Lock()
	defer c.forgottenMu.Unlock()
	maps.DeleteFunc(c.unmet, func(id NodeID, at time.Time) bool {
		return c.nodes.get(id) != nil || time.Since(at) > c.config.NodeRetentionTime
	})
}

// isForgotten reports whether ForgetNode dropped id within NodeRetentionTime: until then other nodes may still
// gossip it (as a tombstone or from a stale view), and that must not bring it back.
func (c *Cluster) isForgotten(id NodeID) bool {
	c.forgottenMu.Lock()
	defer c.forgottenMu.Unlock()
	at, ok := c.forgotten[id]
	if ok && time.Since(at) > c.config.NodeRetentionTime {
		delete(c.forgotten, id)
		return false
	}
	return ok
}

// remembered is called when a node has contacted us itself, once it is in the node list:
// it is not forgotten any more, nor only heard of.
func (c *Cluster) remembered(id NodeID) {
	c.forgottenMu.Lock()
	delete(c.forgotten, id)
	delete(c.unmet, id)
	c.forgottenMu.Unlock()
}

// Get the number of nodes that are currently alive
func (c *Cluster) NumAliveNodes() int {
	return c.nodes.getAliveCount()
}

// Get the number of nodes that are currently suspect
func (c *Cluster) NumSuspectNodes() int {
	return c.nodes.getSuspectCount()
}

// Get the number of nodes that are currently dead
func (c *Cluster) NumDeadNodes() int {
	return c.nodes.getDeadCount()
}

// Registers a handler to accept a message and automatically forward it to other nodes
func (c *Cluster) HandleFunc(msgType MessageType, handler Handler) error {
	if msgType < ReservedMsgsStart {
		return fmt.Errorf("invalid message type")
	}
	c.handlers.registerHandler(msgType, handler)
	return nil
}

// Registers a handler to accept a message and reply to the sender, always uses the reliable transport
func (c *Cluster) HandleFuncWithReply(msgType MessageType, replyHandler ReplyHandler) error {
	if msgType < ReservedMsgsStart {
		return fmt.Errorf("invalid message type")
	}
	c.handlers.registerHandlerWithReply(msgType, replyHandler)
	return nil
}

// HandleFuncWithResponse is HandleFuncWithReply. The handler runs on one of the cluster's incoming workers
// (Config.NumIncomingWorkers) until it returns the reply, so a handler that waits for something slow (other nodes, a
// disk) occupies a worker for that time; HandleFuncWithDeferredReply answers later without doing so.
func (c *Cluster) HandleFuncWithResponse(msgType MessageType, replyHandler ReplyHandler) error {
	return c.HandleFuncWithReply(msgType, replyHandler)
}

// HandleFuncWithDeferredReply registers a handler for a request that answers it through a Replier, now or later from
// any goroutine, so that the handler does not hold an incoming worker while the answer is prepared: the handler
// decodes the request, starts the work (typically in a goroutine of its own) and returns, and the worker serves the
// next message. The requester (SendToWithResponse, SendToWithResponseContext) cannot tell the difference, on the
// socket and HTTP transports alike, and waits for the reply as long as its own deadline and the transport's
// (TCPDeadline) allow; a reply that comes later is dropped.
//
// The Replier holds the request packet until its Reply is called, so every request must be answered (with a nil
// payload or an error to send nothing) on every path. Reply sends nothing for an error or a nil payload, nothing for a
// request that is not waiting for a reply, and does nothing the second time. Decode the request before the handler
// returns; see Replier and DeferredReplyHandler. Like HandleFuncWithReply it always uses the reliable transport.
func (c *Cluster) HandleFuncWithDeferredReply(msgType MessageType, handler DeferredReplyHandler) error {
	if msgType < ReservedMsgsStart {
		return fmt.Errorf("invalid message type")
	}
	c.handlers.registerHandlerWithDeferredReply(msgType, handler)
	return nil
}

func (c *Cluster) UnregisterMessageType(msgType MessageType) bool {
	if msgType < ReservedMsgsStart {
		return false
	}
	return c.handlers.unregister(msgType)
}

func (c *Cluster) HandleNodeStateChangeFunc(handler NodeStateChangeHandler) HandlerID {
	return c.nodes.OnNodeStateChange(handler)
}

func (c *Cluster) RemoveNodeStateChangeHandler(id HandlerID) bool {
	return c.nodes.RemoveStateChangeHandler(id)
}

func (c *Cluster) HandleNodeMetadataChangeFunc(handler NodeMetadataChangeHandler) HandlerID {
	return c.nodes.OnNodeMetadataChange(handler)
}

func (c *Cluster) RemoveNodeMetadataChangeHandler(id HandlerID) bool {
	return c.nodes.RemoveMetadataChangeHandler(id)
}

func (c *Cluster) NodeIsLocal(node *Node) bool {
	return node.ID == c.localNode.ID
}

// Get a random subset of nodes to use for gossiping or exchanging states with, excluding ourselves
func (c *Cluster) GetCandidates() []*Node {
	return c.nodes.getRandomNodes(c.CalcFanOut(), []NodeID{c.localNode.ID})
}

func (c *Cluster) HandleGossipFunc(handler GossipHandler) HandlerID {
	return c.gossipEventHandlers.Add(handler)
}

func (c *Cluster) RemoveGossipHandler(id HandlerID) bool {
	return c.gossipEventHandlers.Remove(id)
}

func (c *Cluster) metadataGossipManager() {
	c.shutdownWg.Add(1)
	go func() {
		defer c.shutdownWg.Done()
		// Small jitter
		jitter := time.Duration(rand.Int63n(int64(c.config.MetadataGossipInterval / 4)))
		if !c.waitForJitter(jitter) {
			return
		}

		ticker := time.NewTicker(c.config.MetadataGossipInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				c.gossipMetadata()
			case <-c.shutdownContext.Done():
				return
			}
		}
	}()
}

func (c *Cluster) stateGossipManager() {
	c.shutdownWg.Add(1)
	go func() {
		defer c.shutdownWg.Done()
		// Larger jitter for state sync
		jitter := time.Duration(rand.Int63n(int64(c.config.StateGossipInterval / 2)))
		if !c.waitForJitter(jitter) {
			return
		}

		ticker := time.NewTicker(c.config.StateGossipInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				c.exchangeState(c.GetCandidates(), []NodeID{c.localNode.ID})
			case <-c.shutdownContext.Done():
				return
			}
		}
	}()
}

func (c *Cluster) gossipManager() {
	c.shutdownWg.Add(1)
	go func() {
		defer c.shutdownWg.Done()
		// Add jitter to prevent all nodes syncing at the same time
		jitter := time.Duration(rand.Int63n(int64(c.config.GossipInterval / 2)))
		if !c.waitForJitter(jitter) {
			return
		}

		c.gossipInterval = c.config.GossipInterval
		c.gossipTicker = time.NewTicker(c.config.GossipInterval)

		for {
			select {
			case <-c.gossipTicker.C:
				start := time.Now()
				c.gossipEventHandlers.ForEach(func(handler GossipHandler) {
					handler()
				})
				elapsed := time.Since(start)

				c.adjustGossipInterval(elapsed)

			case <-c.shutdownContext.Done():
				return
			}
		}
	}()
}

func (c *Cluster) adjustGossipInterval(duration time.Duration) {
	// If handlers take >80% of interval, increase the interval
	if duration > c.gossipInterval {
		// Set interval to slightly more than the duration (25% buffer)
		newInterval := duration * 5 / 4 // 25% more than duration

		// Apply a maximum bound
		if newInterval > c.config.GossipMaxInterval {
			newInterval = c.config.GossipMaxInterval
		}

		c.gossipInterval = newInterval
		c.gossipTicker.Reset(c.gossipInterval)

		c.logger.Debug("interval increased", "duration", duration.String(), "new_interval", c.gossipInterval.String())
	} else if c.gossipInterval > c.config.GossipInterval && duration < time.Duration(float64(c.gossipInterval)*0.8) {
		// If handlers are fast and we're above original interval, gradually return to base

		// Move halfway back toward original interval
		c.gossipInterval = (duration + c.gossipInterval) / 2

		// Never go below original interval
		if c.gossipInterval < c.config.GossipInterval {
			c.gossipInterval = c.config.GossipInterval
		}

		c.gossipTicker.Reset(c.gossipInterval)
		c.logger.Debug("interval decreased", "duration", duration.String(), "new_interval", c.gossipInterval.String())
	}
}

func (c *Cluster) gossipMetadata() {
	// Only send periodic metadata if we haven't sent any metadata updates recently
	// This avoids redundant traffic when metadata is actively changing
	lastUpdate := c.localNode.metadata.GetTimestamp().Time()
	if time.Since(lastUpdate) <= c.config.MetadataGossipInterval/2 {
		return
	}

	// Send lightweight metadata updates to a small subset of nodes
	candidates := c.nodes.getRandomNodes(3, []NodeID{c.localNode.ID})
	c.sendMessage(
		candidates,
		TransportBestEffort,
		c.getMaxTTL(),
		metadataUpdateMsg,
		metadataUpdateMessage{
			MetadataTimestamp: c.localNode.metadata.GetTimestamp(),
			Metadata:          c.localNode.metadata.GetAll(),
			NodeState:         c.localNode.GetObservedState(),
			KeyWindow:         c.keyWindow(),
			Caps:              c.capabilities(),
			AdvertiseAddr:     c.localNode.AdvertisedAddr(),
		},
	)
}

func (c *Cluster) Logger() logger.Logger {
	return c.logger
}

func (c *Cluster) NodesToIDs(nodes []*Node) []NodeID {
	ids := make([]NodeID, 0, len(nodes))
	for _, node := range nodes {
		ids = append(ids, node.ID)
	}
	return ids
}

func (c *Cluster) nodeCleanupManager() {
	c.shutdownWg.Add(1)
	go func() {
		defer c.shutdownWg.Done()
		// Add jitter to prevent all nodes cleaning up at the same time
		jitter := time.Duration(rand.Int63n(int64(c.config.NodeCleanupInterval / 4)))
		if !c.waitForJitter(jitter) {
			return
		}

		ticker := time.NewTicker(c.config.NodeCleanupInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				c.cleanupNodes()
			case <-c.shutdownContext.Done():
				return
			}
		}
	}()
}

func (c *Cluster) cleanupNodes() {
	now := time.Now()
	c.pruneUnmet()

	// Get all leaving and dead nodes
	leavingNodes := c.nodes.getAllInStates([]NodeState{NodeLeaving})
	deadNodes := c.nodes.getAllInStates([]NodeState{NodeDead})

	// Move old leaving nodes to dead
	for _, node := range leavingNodes {
		if state, left := node.GetStateSnapshot(); state == NodeLeaving && now.Sub(left.Time()) > c.config.LeavingNodeTimeout {
			// This is news from when it left. Dated now it would override what others have
			// learnt since, that it came back and crashed.
			c.nodes.updateStateWithTimestamp(node.ID, NodeDead, left+1, true)
			c.logger.Debug("moved leaving node to dead", "node_id", node.ID.String())
		}
	}

	// Remove old dead nodes
	for _, node := range deadNodes {
		if now.Sub(node.GetObservedStateTime().Time()) > c.config.NodeRetentionTime {
			c.nodes.remove(node.ID)
			c.logger.Debug("removed dead node", "node_id", node.ID.String())
		}
	}
}
