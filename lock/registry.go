package lock

import (
	"fmt"
	"sync"

	"github.com/paularlott/gossip"
)

// registry is a per-cluster singleton. It registers the protocol handlers once
// and dispatches to the right pool by name, so several named pools can share one
// set of message types.
type registry struct {
	mu      sync.RWMutex
	pools   map[string]*Pool
	cluster *gossip.Cluster
}

var (
	registriesMu sync.Mutex
	registries   = make(map[*gossip.Cluster]*registry)
)

func getOrCreateRegistry(cluster *gossip.Cluster) *registry {
	registriesMu.Lock()
	defer registriesMu.Unlock()

	if r, ok := registries[cluster]; ok {
		return r
	}

	r := &registry{
		pools:   make(map[string]*Pool),
		cluster: cluster,
	}

	must := func(err error, what string) {
		if err != nil {
			panic(fmt.Sprintf("lock: failed to register %s handler: %v", what, err))
		}
	}
	// Those that wait for replicas answer from a goroutine of their own. On an
	// incoming worker they would hold up everything else this node is sent: with
	// all the workers waiting it could not vote, nor acknowledge what the leader
	// of another pool waits for in the same way.
	must(cluster.HandleFuncWithDeferredReply(lockAcquireMsg, r.handleAcquire), "acquire")
	must(cluster.HandleFuncWithDeferredReply(lockReleaseMsg, r.handleRelease), "release")
	must(cluster.HandleFuncWithDeferredReply(lockExtendMsg, r.handleExtend), "extend")
	must(cluster.HandleFuncWithDeferredReply(lockCancelMsg, r.handleCancel), "cancel")
	must(cluster.HandleFuncWithReply(lockQueryMsg, r.handleQuery), "query")
	must(cluster.HandleFuncWithReply(lockReplicaPushMsg, r.handleReplicaPush), "replica push")
	must(cluster.HandleFuncWithReply(lockStateQueryMsg, r.handleStateQuery), "state query")

	if err := cluster.HandleFunc(lockReplicaGossip, r.handleReplicaGossip); err != nil {
		panic(fmt.Sprintf("lock: failed to register replica gossip handler: %v", err))
	}

	registries[cluster] = r
	return r
}

func (r *registry) registerPool(name string, p *Pool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.pools[name]; exists {
		panic(fmt.Sprintf("lock: pool %q already registered on this cluster", name))
	}
	r.pools[name] = p
}

// unregisterPool removes a pool. When the last one goes, the shared handlers are
// torn down too.
//
// registriesMu is held throughout so a concurrent NewPool cannot pick up this
// registry and then have its handlers removed underneath it.
func (r *registry) unregisterPool(name string) {
	registriesMu.Lock()
	defer registriesMu.Unlock()

	r.mu.Lock()
	delete(r.pools, name)
	remaining := len(r.pools)
	r.mu.Unlock()

	if remaining > 0 {
		return
	}

	r.cluster.UnregisterMessageType(lockAcquireMsg)
	r.cluster.UnregisterMessageType(lockReleaseMsg)
	r.cluster.UnregisterMessageType(lockExtendMsg)
	r.cluster.UnregisterMessageType(lockCancelMsg)
	r.cluster.UnregisterMessageType(lockQueryMsg)
	r.cluster.UnregisterMessageType(lockReplicaPushMsg)
	r.cluster.UnregisterMessageType(lockReplicaGossip)
	r.cluster.UnregisterMessageType(lockStateQueryMsg)

	delete(registries, r.cluster)
}

func (r *registry) getPool(name string) *Pool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.pools[name]
}

// serveAside replies with what answer returns, from a goroutine of its own, or
// with refused when there is no pool to serve the request.
func serveAside(p *Pool, reply gossip.Replier, refused any, answer func() any) {
	if p == nil || !p.spawn(func() { reply.Reply(answer(), nil) }) {
		reply.Reply(refused, nil)
	}
}

func (r *registry) handleAcquire(sender *gossip.Node, packet *gossip.Packet, reply gossip.Replier) {
	var req acquireRequest
	if err := packet.Unmarshal(&req); err != nil {
		reply.Reply(nil, err)
		return
	}
	p := r.getPool(req.PoolName)
	serveAside(p, reply, &acquireResponse{Reason: reasonNotLeader}, func() any {
		if err := p.validateTTL(req.TTL); err != nil {
			return &acquireResponse{Reason: err.Error()}
		}
		c := claim{owner: req.RequesterID, incarnation: req.Incarnation, id: req.AcquireID}
		token, unsure, reason := p.leadAcquire(req.Key, c, req.TTL)
		return &acquireResponse{Granted: reason == "", Token: token, Reason: reason, Unsure: unsure}
	})
}

func (r *registry) handleRelease(sender *gossip.Node, packet *gossip.Packet, reply gossip.Replier) {
	var req releaseRequest
	if err := packet.Unmarshal(&req); err != nil {
		reply.Reply(nil, err)
		return
	}
	p := r.getPool(req.PoolName)
	serveAside(p, reply, &releaseResponse{Reason: reasonNotLeader}, func() any {
		reason := p.leadRelease(req.Key, req.Token)
		return &releaseResponse{Released: reason == "", Reason: reason}
	})
}

func (r *registry) handleExtend(sender *gossip.Node, packet *gossip.Packet, reply gossip.Replier) {
	var req extendRequest
	if err := packet.Unmarshal(&req); err != nil {
		reply.Reply(nil, err)
		return
	}
	p := r.getPool(req.PoolName)
	serveAside(p, reply, &extendResponse{Reason: reasonNotLeader}, func() any {
		if err := p.validateTTL(req.TTL); err != nil {
			return &extendResponse{Reason: err.Error()}
		}
		reason := p.leadExtend(req.Key, req.Token, req.TTL)
		return &extendResponse{Extended: reason == "", Reason: reason}
	})
}

func (r *registry) handleCancel(sender *gossip.Node, packet *gossip.Packet, reply gossip.Replier) {
	var req cancelRequest
	if err := packet.Unmarshal(&req); err != nil {
		reply.Reply(nil, err)
		return
	}
	p := r.getPool(req.PoolName)
	serveAside(p, reply, &cancelResponse{Reason: reasonNotLeader}, func() any {
		return &cancelResponse{Reason: p.leadCancel(req.Items)}
	})
}

func (r *registry) handleQuery(sender *gossip.Node, packet *gossip.Packet) (interface{}, error) {
	var req queryRequest
	if err := packet.Unmarshal(&req); err != nil {
		return nil, err
	}

	p := r.getPool(req.PoolName)
	if p == nil {
		return &queryResponse{Reason: reasonNotLeader}, nil
	}
	term, ok := p.leading()
	if !ok {
		return &queryResponse{Reason: reasonNotLeader}, nil
	}
	held, owner, tok, ms, ready := p.tbl.query(req.Key)
	if !p.stillLeading(term) {
		return &queryResponse{Reason: reasonNotLeader}, nil // the answer may be out of date
	}
	if !ready {
		return &queryResponse{Reason: reasonRecovering}, nil
	}
	return &queryResponse{Held: held, Owner: owner, Token: tok, TTLMs: ms}, nil
}

// handleReplicaPush applies durable writes from the leader. Replicas hold state
// at all times, whoever leads, but a leader known to have been replaced is
// refused.
func (r *registry) handleReplicaPush(sender *gossip.Node, packet *gossip.Packet) (interface{}, error) {
	var req replicaPush
	if err := packet.Unmarshal(&req); err != nil {
		return nil, err
	}

	p := r.getPool(req.PoolName)
	if p == nil || req.Term < p.leadership.Term() {
		return &replicaAck{Applied: false}, nil
	}

	p.figures.learn(p.figuresKept(), req.Figure)
	if sender != nil {
		p.roster.see([]gossip.NodeID{sender.ID}, nil)
	}
	p.merge(req.Entries)
	p.hurryCatchUp()
	return &replicaAck{Applied: true}, nil
}

// handleReplicaGossip applies a fire-and-forget entry broadcast. Same merge
// rules as a push; no reply is expected.
func (r *registry) handleReplicaGossip(sender *gossip.Node, packet *gossip.Packet) error {
	var msg replicaGossipBroadcast
	if err := packet.Unmarshal(&msg); err != nil {
		return err
	}

	if p := r.getPool(msg.PoolName); p != nil {
		p.merge(msg.Entries)
	}
	return nil
}

// handleStateQuery answers a recovering leader, or a node catching up, with this
// node's current replica view, a page at a time.
func (r *registry) handleStateQuery(sender *gossip.Node, packet *gossip.Packet) (interface{}, error) {
	var req stateQueryRequest
	if err := packet.Unmarshal(&req); err != nil {
		return nil, err
	}

	p := r.getPool(req.PoolName)
	if p == nil {
		return &stateQueryResponse{}, nil
	}

	p.figures.learn(p.figuresKept(), req.Figure)
	if sender != nil {
		p.noteFigures(sender.ID)
	} else {
		p.noteFigures()
	}
	return p.answerState(req.From), nil
}
