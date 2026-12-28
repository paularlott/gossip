package clustertest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paularlott/gossip"
)

// inMemory has the nodes exchange packets within the process, without sockets,
// when CLUSTERTEST_MEMORY is set. It is for running tests of the protocols on a
// machine that is short of ports; the transports themselves are then not tested.
var inMemory = os.Getenv("CLUSTERTEST_MEMORY") != ""

var (
	memoryNodes sync.Map // address -> *memoryTransport, while running
	memoryPort  atomic.Int64
)

func memoryAddr() string {
	return fmt.Sprintf("127.0.0.1:%d", 1024+memoryPort.Add(1)%64000)
}

type memoryTransport struct {
	addr string
	ch   chan *gossip.Packet
	done <-chan struct{}
}

func (t *memoryTransport) Name() string { return "memory" }

func (t *memoryTransport) Start(ctx context.Context, wg *sync.WaitGroup) error {
	t.done = ctx.Done()
	memoryNodes.Store(t.addr, t)
	context.AfterFunc(ctx, func() { memoryNodes.CompareAndDelete(t.addr, t) })
	return nil
}

func (t *memoryTransport) PacketChannel() chan *gossip.Packet { return t.ch }

// deliver hands a copy of the packet to the node at its address, as if that had
// decoded it from the wire.
func (t *memoryTransport) deliver(ctx context.Context, node *gossip.Node, packet *gossip.Packet, reply chan<- *gossip.Packet) error {
	v, ok := memoryNodes.Load(node.AdvertisedAddr())
	if !ok {
		return &net.OpError{Op: "dial", Net: "memory", Err: errors.New("connection refused")}
	}
	to := v.(*memoryTransport)
	p := gossip.NewPacket()
	p.MessageType, p.SenderID, p.MessageID = packet.MessageType, packet.SenderID, packet.MessageID
	p.TargetNodeID, p.Tag, p.TTL = packet.TargetNodeID, packet.Tag, packet.TTL
	p.SetCodec(packet.Codec())
	p.SetPayload(packet.Payload())
	if reply != nil {
		p.SetReplyChan(reply)
	}
	select {
	case to.ch <- p:
		return nil
	case <-to.done:
		p.Release()
		return &net.OpError{Op: "dial", Net: "memory", Err: errors.New("connection refused")}
	case <-ctx.Done():
		p.Release()
		return ctx.Err()
	}
}

func (t *memoryTransport) Send(_ gossip.TransportType, node *gossip.Node, packet *gossip.Packet) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return t.deliver(ctx, node, packet, nil)
}

func (t *memoryTransport) SendWithReply(node *gossip.Node, packet *gossip.Packet) (*gossip.Packet, error) {
	return t.SendWithReplyContext(context.Background(), node, packet)
}

func (t *memoryTransport) SendWithReplyContext(ctx context.Context, node *gossip.Node, packet *gossip.Packet) (*gossip.Packet, error) {
	ctx, cancel := context.WithTimeout(ctx, gossip.DefaultConfig().TCPDeadline)
	defer cancel()
	reply := make(chan *gossip.Packet, 1)
	if err := t.deliver(ctx, node, packet, reply); err != nil {
		return nil, err
	}
	select {
	case r := <-reply:
		return r, nil
	case <-t.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
