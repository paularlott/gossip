package gossip

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip/codec"
	"github.com/paularlott/logger"
	"github.com/stretchr/testify/require"
)

// Rounds of more requests at once than the pool holds must not dial anew each
// time: closed connections keep their ports for a while, and there are only so
// many.
func TestBurstsReuseConnections(t *testing.T) {
	const atOnce, rounds = 64, 10 // the pool holds 16
	_, ln, node, _ := startEchoServer(t, reuseConfig(), func(int64) time.Duration { return 20 * time.Millisecond })
	client := startClient(t, reuseConfig())
	for range rounds {
		var wg sync.WaitGroup
		for i := range atOnce {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if got, err := request(t, client, node, fmt.Sprint(i)); err != nil || got != fmt.Sprintf("echo:%d", i) {
					t.Errorf("%q %v", got, err)
				}
			}()
		}
		wg.Wait()
	}
	require.LessOrEqual(t, ln.accepted.Load(), int64(2*atOnce), "connections for %d requests", atOnce*rounds)

	// Later the pool goes back to its size.
	addr := node.GetAddress()
	client.pool.mu.Lock()
	client.pool.missed[addr.String()] = time.Now().Add(-burstKeep)
	client.pool.mu.Unlock()
	for range atOnce {
		_, err := request(t, client, node, "x")
		require.NoError(t, err)
	}
	require.LessOrEqual(t, client.pool.size(), client.config.TCPPoolSize)
}

func TestDedicatedConnectionsAreKeptApart(t *testing.T) {
	_, ln, node, _ := startEchoServer(t, reuseConfig(), nil)
	client := startClient(t, reuseConfig())
	ask := func(ctx context.Context) {
		p := testPacket(client.config.MsgCodec, "x")
		defer p.Release()
		r, err := client.SendWithReplyContext(ctx, node, p)
		require.NoError(t, err)
		r.Release()
	}
	for range 3 {
		ask(context.Background())
		ask(WithDedicatedConnection(context.Background()))
	}
	require.EqualValues(t, 2, ln.accepted.Load())
	require.Equal(t, 2, client.pool.size())
}

// Requests that take up every connection the HTTP transport allows itself do not
// hold up a dedicated one.
func TestHTTPDedicatedConnection(t *testing.T) {
	release := make(chan struct{})
	busy := make(chan struct{}, 100)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer slow" {
			busy <- struct{}{}
			<-release
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	config := &Config{MsgCodec: codec.NewJSONCodec(), Logger: logger.NewNullLogger(), TCPMaxPacketSize: 65535,
		TCPDialTimeout: 5 * time.Second, TCPDeadline: 5 * time.Second, BearerToken: "slow"}
	transport := NewHTTPTransport(config)
	node := &Node{ID: NodeID(uuid.New()), advertiseAddr: server.URL, address: Address{URL: server.URL}}
	send := func(ctx context.Context) error {
		p := testPacket(config.MsgCodec, "x")
		defer p.Release()
		r, err := transport.SendWithReplyContext(ctx, node, p)
		if r != nil {
			r.Release()
		}
		return err
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(release)
	for range 60 {
		wg.Add(1)
		go func() { defer wg.Done(); _ = send(context.Background()) }()
	}
	for range 50 {
		<-busy
	}
	ctx, cancel := context.WithTimeout(WithDedicatedConnection(context.Background()), 2*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); _ = send(ctx) }()
	select {
	case <-busy: // it has arrived
	case <-ctx.Done():
		t.Error("the dedicated request waits for the others")
	}
	cancel()
	<-done
}

func TestIncarnationsRise(t *testing.T) {
	now := time.Now()
	require.Greater(t, newIncarnation(now.Add(time.Millisecond)), newIncarnation(now))
	require.NotEqual(t, newIncarnation(now), newIncarnation(now), "two processes started at one moment")
}
