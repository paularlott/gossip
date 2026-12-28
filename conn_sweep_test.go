package gossip

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paularlott/gossip/codec"
	"github.com/paularlott/logger"
	"github.com/stretchr/testify/require"
)

// What the pool has for an address goes away though nobody asks for that address
// again.
func TestPoolForgetsUnusedAddresses(t *testing.T) {
	serverCfg := reuseConfig()
	server, _, node, _ := startEchoServer(t, serverCfg, func(int64) time.Duration { return 10 * time.Millisecond })
	cfg := reuseConfig()
	cfg.TCPIdleTimeout = 400 * time.Millisecond // of which the client uses half
	client := startClient(t, cfg)

	const atOnce = 40 // more than the pool holds
	var wg sync.WaitGroup
	for range atOnce {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := request(t, client, node, "x")
			require.NoError(t, err)
		}()
	}
	wg.Wait()
	p := testPacket(client.config.MsgCodec, "x")
	r, err := client.SendWithReplyContext(WithDedicatedConnection(context.Background()), node, p)
	require.NoError(t, err)
	r.Release()
	p.Release()

	pool := client.pool
	pool.mu.Lock()
	require.Len(t, pool.missed, 2, "with the dedicated connection's")
	for addr := range pool.missed {
		pool.missed[addr] = time.Now().Add(-burstKeep)
	}
	pool.noReuse["expired"] = time.Now()
	pool.noReuse["not yet"] = time.Now().Add(time.Hour)
	pool.mu.Unlock()

	accepted := func() int {
		server.acceptedMu.Lock()
		defer server.acceptedMu.Unlock()
		return len(server.accepted)
	}
	require.Eventually(t, func() bool {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return len(pool.idle) == 0 && len(pool.missed) == 0 && len(pool.noReuse) == 1
	}, 5*time.Second, 5*time.Millisecond)
	// Long before the server would have closed them.
	require.Eventually(t, func() bool { return accepted() == 0 }, 5*time.Second, 5*time.Millisecond)
	_, err = request(t, client, node, "y")
	require.NoError(t, err)
}

// A connection that is in use is not the sweep's to close, however long that takes.
func TestSweepSparesConnectionsInUse(t *testing.T) {
	_, ln, node, _ := startEchoServer(t, reuseConfig(), func(n int64) time.Duration { return time.Duration(n-1) * 300 * time.Millisecond })
	cfg := reuseConfig()
	cfg.TCPIdleTimeout = 100 * time.Millisecond
	client := startClient(t, cfg)
	for range 2 { // the second takes six times as long as an idle one is kept
		got, err := request(t, client, node, "x")
		require.NoError(t, err)
		require.Equal(t, "echo:x", got)
	}
	require.LessOrEqual(t, ln.accepted.Load(), int64(2))
	require.Eventually(t, func() bool { return client.pool.size() == 0 }, 5*time.Second, 5*time.Millisecond)
}

// Closing old connections must not keep requests, votes among them, from the pool.
func TestSweepClosesOutsideTheMutex(t *testing.T) {
	pool := newConnPool(4, time.Millisecond)
	closing, release := make(chan struct{}), make(chan struct{})
	pool.idle["gone"] = []pooledConn{{conn: slowConn{closing: closing, release: release}}}
	done := make(chan struct{})
	go func() { defer close(done); pool.sweep() }()
	<-closing
	got := make(chan struct{})
	go func() { defer close(got); pool.get("other") }()
	select {
	case <-got:
	case <-time.After(5 * time.Second):
		t.Error("a request waits for the sweep")
	}
	close(release)
	<-done
}

type slowConn struct {
	net.Conn
	closing, release chan struct{}
}

func (c slowConn) Close() error {
	close(c.closing)
	<-c.release
	return nil
}

// One of three nodes is replaced again and again, each time at another address. What
// the others keep open for its predecessors must not add up.
func TestReplacedNodesLeaveNoConnections(t *testing.T) {
	start := func() (*Cluster, *SocketTransport, string) {
		for range 100 {
			cfg := DefaultConfig()
			cfg.BindAddr = fmt.Sprintf("127.0.0.1:%d", 20000+rand.IntN(12000)) // below the ports of outgoing connections
			cfg.AdvertiseAddr = cfg.BindAddr
			cfg.NodeID = uuid.NewString()
			cfg.MsgCodec = codec.NewJSONCodec()
			cfg.Logger = logger.NewNullLogger()
			cfg.GossipInterval = 50 * time.Millisecond
			cfg.ForceReliableTransport = true
			cfg.TCPIdleTimeout = time.Second
			l, err := net.Listen("tcp", cfg.BindAddr)
			if err != nil {
				continue
			}
			l.Close()
			st := NewSocketTransport(cfg)
			cfg.Transport = st
			c, err := NewCluster(cfg)
			require.NoError(t, err)
			c.Start()
			t.Cleanup(c.Stop)
			return c, st, cfg.BindAddr
		}
		t.Fatal("no free port")
		return nil, nil, ""
	}
	a, st, seed := start()
	b, _, _ := start()
	require.NoError(t, b.Join([]string{seed}))

	open := func() (addrs, conns int) {
		st.acceptedMu.Lock()
		conns = len(st.accepted)
		st.acceptedMu.Unlock()
		st.pool.mu.Lock()
		defer st.pool.mu.Unlock()
		for _, c := range st.pool.idle {
			conns += len(c)
		}
		return len(st.pool.idle), conns
	}
	const rounds = 30
	used, most := map[string]bool{}, 0
	for range rounds {
		c, _, addr := start()
		require.NoError(t, c.Join([]string{seed}))
		require.Eventually(t, func() bool {
			st.pool.mu.Lock()
			defer st.pool.mu.Unlock()
			used[addr] = used[addr] || len(st.pool.idle[addr]) > 0
			return used[addr] && a.NumAliveNodes() == 3
		}, 10*time.Second, time.Millisecond, "nothing was ever sent to the new node")
		c.Stop()
		addrs, _ := open()
		most = max(most, addrs)
	}
	_, before := open()
	var addrs, conns int
	require.Eventually(t, func() bool {
		addrs, conns = open()
		return addrs <= 1 // b's
	}, 10*time.Second, 5*time.Millisecond)
	t.Logf("%d addresses at most with connections at a time, of %d; %d connections at the end, %d a moment later", most, rounds, before, conns)
	require.Eventually(t, func() bool {
		st.pool.mu.Lock()
		defer st.pool.mu.Unlock()
		return len(st.pool.missed) <= 1+3 // of the last few seconds
	}, burstKeep+10*time.Second, 50*time.Millisecond)
}
