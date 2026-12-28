package gossip

import (
	"context"
	"fmt"
	"sync"
)

type TransportType int

const (
	TransportBestEffort = iota
	TransportReliable
)

var (
	ErrNoTransportAvailable = fmt.Errorf("no transport available") // When there's no available transport between two nodes
)

// Transport defines the interface for packet-based communication
type Transport interface {
	// Get the transport's name
	Name() string

	// Start the transport server
	Start(ctx context.Context, wg *sync.WaitGroup) error

	// PacketChannel returns the channel for incoming packets
	PacketChannel() chan *Packet

	// Send sends a packet to specific node using the specified transport type
	Send(transportType TransportType, node *Node, packet *Packet) error

	// SendWithReply sends a packet and waits for a reply
	SendWithReply(node *Node, packet *Packet) (*Packet, error)
}

type dedicatedKey struct{}

// WithDedicatedConnection marks the requests made with the returned context
// (Cluster.SendToWithResponseContext) as ones that must not depend on how busy
// other requests keep the connections to a node: the built-in transports keep
// separate connections for them. It is meant for the few small messages that
// something else hangs on, such as a leader's renewal of its lease.
func WithDedicatedConnection(ctx context.Context) context.Context {
	return context.WithValue(ctx, dedicatedKey{}, true)
}

func dedicatedConnection(ctx context.Context) bool {
	return ctx.Value(dedicatedKey{}) != nil
}

// ContextTransport is implemented by a transport that can bound a request/response exchange by a context: its dial,
// its write and the wait for the reply end at the context's deadline or cancellation (as well as at the transport's
// own timeouts). The built-in socket and HTTP transports implement it. A transport that does not still works with
// Cluster.SendToWithResponseContext, which then stops waiting when the context ends while the exchange runs on to
// the transport's own timeouts.
type ContextTransport interface {
	SendWithReplyContext(ctx context.Context, node *Node, packet *Packet) (*Packet, error)
}
