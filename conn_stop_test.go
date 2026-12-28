package gossip

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// A node that has stopped must not leave connections open that its peers still
// have in their pools: the next request would go to it and get no answer, which
// says nothing about whether it was carried out, though there is nobody to do so
// or another node has that address by now.
func TestStoppedTransportClosesAcceptedConnections(t *testing.T) {
	for range 20 {
		cfg := reuseConfig()
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		server := NewSocketTransport(cfg)
		if err := server.Start(ctx, &wg); err != nil {
			t.Fatal(err)
		}
		go func() {
			for {
				select {
				case p := <-server.PacketChannel():
					p.AddRef()
					if p.SendReply() != nil {
						p.Release()
					}
					p.Release()
				case <-ctx.Done():
					return
				}
			}
		}()
		addr := server.tcpListener.Addr().(*net.TCPAddr)
		node := newNode(NodeID(uuid.New()), addr.String())
		node.address = Address{IP: addr.IP, Port: addr.Port}
		node.caps.Store(capKeepsConnections)

		client := startClient(t, reuseConfig())
		for range 2 {
			if _, err := request(t, client, node, "x"); err != nil {
				t.Fatal(err)
			}
		}
		if n := client.pool.size(); n != 1 {
			t.Fatalf("%d pooled connections, want 1", n)
		}
		client.pool.mu.Lock()
		var pooled net.Conn
		for _, conns := range client.pool.idle {
			pooled = conns[0].conn
		}
		client.pool.mu.Unlock()
		cancel()
		wg.Wait()

		// The close takes a moment to get here. A request sent before that ends in
		// EOF, and has to: the client cannot tell it from one that was handled.
		for end := time.Now().Add(5 * time.Second); ; time.Sleep(100 * time.Microsecond) {
			if alive, _ := connAlive(pooled); !alive {
				break
			}
			if time.Now().After(end) {
				t.Fatal("a stopped node left a connection open")
			}
		}
		_, err := request(t, client, node, "y")
		var op *net.OpError
		if !errors.As(err, &op) || op.Op != "dial" {
			t.Fatalf("request to a stopped node: %v, want a failure to connect", err)
		}
	}
}
