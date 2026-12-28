package gossip

import (
	"fmt"
	"math"

	"github.com/paularlott/gossip/hlc"
)

func (c *Cluster) registerSystemHandlers() {
	c.handlers.registerHandlerWithReply(nodeJoinMsg, c.handleJoin)
	c.handlers.registerHandler(nodeLeaveMsg, c.handleNodeLeave)
	c.handlers.registerHandlerWithReply(pushPullStateMsg, c.handlePushPullState)
	c.handlers.registerHandler(metadataUpdateMsg, c.handleMetadataUpdate)
	c.handlers.registerHandlerWithReply(pingMsg, c.handlePing)
}

func (c *Cluster) handleJoin(sender *Node, packet *Packet) (interface{}, error) {
	var node *Node
	var joinMsg joinMessage

	err := packet.Unmarshal(&joinMsg)
	if err != nil {
		return nil, err
	}

	c.logger.Trace("handleJoin", "sender_id", joinMsg.ID.String())

	// Check the protocol version and application version, reject if not compatible
	accepted := true
	rejectReason := ""
	if joinMsg.ID == c.localNode.ID {
		accepted = false
		rejectReason = "unable to join self"
	} else if joinMsg.ProtocolVersion != c.localNode.ProtocolVersion {
		accepted = false
		rejectReason = fmt.Sprintf("incompatible protocol version: %d != %d", joinMsg.ProtocolVersion, c.localNode.ProtocolVersion)
	} else if c.config.ApplicationVersionCheck != nil && !c.config.ApplicationVersionCheck(joinMsg.ApplicationVersion) {
		accepted = false
		rejectReason = fmt.Sprintf("incompatible application version: %s", joinMsg.ApplicationVersion)
	} else if sender == nil {
		// Check add the peer to our list of known peers unless it already exists
		node = newNodeWithTags(joinMsg.ID, joinMsg.AdvertiseAddr, joinMsg.Tags)
		node.ProtocolVersion = joinMsg.ProtocolVersion
		node.ApplicationVersion = joinMsg.ApplicationVersion
		node.mu.Lock()
		node.observedState = joinMsg.State
		node.mu.Unlock()

		// Known after all (added since the sender was looked up): its join says where it is.
		existing := c.nodes.addIfNotExists(node)
		c.remembered(joinMsg.ID) // it joined us itself: no longer forgotten
		if existing != node {
			c.learnAddress(existing, joinMsg.AdvertiseAddr)
		}
		node = existing
	} else {
		node = sender
		// A node we know that joins again has restarted, perhaps at another address: take the one it gives before
		// its state, so that whoever is told of the state change already has the new address.
		c.learnAddress(node, joinMsg.AdvertiseAddr)
		// Tags are immutable and set at node creation, cannot update existing node tags
		c.nodes.updateState(node.ID, joinMsg.State)
	}

	if node != nil {
		node.learn(joinMsg.KeyWindow, joinMsg.Caps)
		if node.metadata.update(joinMsg.Metadata, joinMsg.MetadataTimestamp, false) {
			c.nodes.notifyMetadataChanged(node)
		}
	}

	reply := &joinReplyMessage{
		Accepted:          accepted,
		RejectReason:      rejectReason,
		NodeID:            c.localNode.ID,
		AdvertiseAddr:     c.localNode.AdvertisedAddr(),
		Tags:              c.localNode.GetTags(),
		MetadataTimestamp: c.localNode.metadata.GetTimestamp(),
		Metadata:          c.localNode.metadata.GetAll(),
		Nodes:             []joinNode{},
		KeyWindow:         c.keyWindow(),
		Caps:              c.capabilities(),
	}

	if accepted {
		// Get a random selection of nodes
		nodes := c.nodes.getRandomNodesInStates(c.calculateJoinResponseSize(c.nodes.getAliveCount()), []NodeState{NodeAlive}, []NodeID{c.localNode.ID, joinMsg.ID})
		for _, n := range nodes {
			reply.Nodes = append(reply.Nodes, joinNode{
				ID:            n.ID,
				AdvertiseAddr: n.AdvertisedAddr(),
				Tags:          n.GetTags(),
			})
		}
	}

	return reply, nil
}

func (c *Cluster) calculateJoinResponseSize(totalAlive int) int {
	switch {
	case totalAlive <= 5:
		return totalAlive // Return all nodes in tiny clusters
	case totalAlive <= 20:
		return int(math.Ceil(float64(totalAlive) * 0.8)) // 80% of nodes
	case totalAlive <= 100:
		return 20 // Cap at 20 for medium clusters
	default:
		return 25 // Cap at 25 for large clusters
	}
}

func (c *Cluster) handleNodeLeave(sender *Node, packet *Packet) error {
	c.logger.Trace("handleNodeLeave", "sender_id", sender.ID.String())

	// Update the node's state to leaving
	sender.saidLeaving(hlc.Timestamp(packet.MessageID))
	if c.nodes.updateState(sender.ID, NodeLeaving) {
		c.logger.Debug("node is leaving the cluster", "nodeId", sender.ID.String())
	}

	return nil
}

func (c *Cluster) handlePushPullState(sender *Node, packet *Packet) (interface{}, error) {
	c.logger.Trace("handlePushPullState", "sender_id", sender.ID.String())

	var peerStates []exchangeNodeState
	err := packet.Unmarshal(&peerStates)
	if err != nil {
		return nil, err
	}

	c.combineStates(peerStates)

	// Get a random selection of nodes
	// Include dead nodes to propagate tombstones and prevent resurrection
	nodes := c.nodes.getRandomNodesInStates(
		c.CalcPayloadSize(c.nodes.getAliveCount()+c.nodes.getLeavingCount()+c.nodes.getSuspectCount()+c.nodes.getDeadCount()),
		[]NodeState{NodeAlive, NodeSuspect, NodeLeaving, NodeDead},
		[]NodeID{sender.ID},
	)

	var localStates []exchangeNodeState
	for _, n := range nodes {
		localStates = append(localStates, n.exchangeState())
	}
	c.fitStates(localStates)

	return &localStates, nil
}

func (c *Cluster) handleMetadataUpdate(sender *Node, packet *Packet) error {
	var metadataUpdate metadataUpdateMessage
	err := packet.Unmarshal(&metadataUpdate)
	if err != nil {
		return err
	}

	sender.learn(metadataUpdate.KeyWindow, metadataUpdate.Caps)
	// A metadata update is the sender's own and goes out every MetadataGossipInterval, so it repairs an address that a
	// join did not (a join that was lost, or answered before this node knew the sender). It is forwarded, so one from
	// before the node moved can come late: only an update no older than the metadata held is taken.
	if !metadataUpdate.MetadataTimestamp.Before(sender.metadata.GetTimestamp()) {
		c.learnAddress(sender, metadataUpdate.AdvertiseAddr)
	}
	if sender.metadata.update(metadataUpdate.Metadata, metadataUpdate.MetadataTimestamp, false) {
		c.nodes.notifyMetadataChanged(sender)
	}

	sent := hlc.Timestamp(packet.MessageID)
	if metadataUpdate.NodeState == NodeLeaving {
		sender.saidLeaving(sent)
	}
	senderState := sender.GetObservedState()
	if metadataUpdate.NodeState != senderState && !sender.saidBeforeLeaving(sent) {
		c.logger.Debug("updating node state via metadata", "node_id", sender.ID.String(), "old_state", senderState, "new_state", metadataUpdate.NodeState)
		c.nodes.updateState(sender.ID, metadataUpdate.NodeState)
	}

	return nil
}

func (c *Cluster) handlePing(sender *Node, packet *Packet) (interface{}, error) {
	var pingMsg pingMessage
	err := packet.Unmarshal(&pingMsg)
	if err != nil {
		return nil, err
	}

	c.logger.Trace("handlePing", "sender_id", pingMsg.SenderID.String())

	if sender != nil {
		sender.learn(pingMsg.KeyWindow, pingMsg.Caps)
		c.learnAddress(sender, pingMsg.AdvertiseAddr) // a ping comes straight from the node
	}

	// If we don't know the sender, add them to our cluster view
	if sender == nil {
		req := &joinRequest{
			nodeAddr: pingMsg.AdvertiseAddr,
		}

		select {
		case c.joinQueue <- req:
			c.logger.Trace("added unknown node from ping", "sender_id", pingMsg.SenderID.String())
		default:
			c.logger.Warn("join queue full, dropping join request for node", "peer_id", pingMsg.SenderID.String(), "address", pingMsg.AdvertiseAddr)
		}
	}

	return &pongMessage{
		NodeID:            c.localNode.ID,
		AdvertiseAddr:     c.localNode.AdvertisedAddr(),
		NodeState:         c.localNode.GetObservedState(),
		MetadataTimestamp: c.localNode.metadata.GetTimestamp(),
		Metadata:          c.localNode.metadata.GetAll(),
		KeyWindow:         c.keyWindow(),
		Caps:              c.capabilities(),
		Incarnation:       c.incarnation,
	}, nil
}
