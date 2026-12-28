package gossip

import (
	"context"
	"net"
	"sync"
	"time"
)

// connPool keeps idle request/response connections per peer address so SendWithReply does not dial (and leave a
// socket in TIME_WAIT) for every call. A connection is used by one request at a time.
type connPool struct {
	mu      sync.Mutex
	max     int           // idle connections kept per address; 0 disables pooling
	maxIdle time.Duration // a connection idle longer than this is not reused (below the server's idle timeout)
	idle    map[string][]pooledConn
	noReuse map[string]time.Time // addresses whose peer closed a reused connection (an older server); not pooled until then
	missed  map[string]time.Time // when a request last found no idle connection for an address
	closed  bool
}

type pooledConn struct {
	conn  net.Conn
	since time.Time
	uses  int // replies received on this connection
}

// A burst of requests that finds the pool empty dials more connections than the pool holds. Closing the excess after
// each reply would have a busy sender dial all the time, until the system runs out of ports for the closed ones to
// linger on. So up to burstFactor times the limit are kept, until none has been missed for burstKeep.
const (
	burstKeep   = 10 * time.Second
	burstFactor = 16
)

// noReuseFor is how long pooling stays off for an address after its peer refused a reused connection.
const noReuseFor = 5 * time.Minute

func newConnPool(max int, serverIdle time.Duration) *connPool {
	if serverIdle <= 0 {
		max = 0 // nothing kept could ever be reused
	}
	return &connPool{max: max, maxIdle: serverIdle / 2, idle: map[string][]pooledConn{}, noReuse: map[string]time.Time{}, missed: map[string]time.Time{}}
}

func (p *connPool) enabled(addr string) bool {
	if p.max <= 0 || addr == "" {
		return false
	}
	if until, ok := p.noReuse[addr]; ok {
		if time.Now().Before(until) {
			return false
		}
		delete(p.noReuse, addr)
	}
	return true
}

// get returns the most recently used idle connection for addr and how many replies it has carried, discarding any
// that have been idle too long.
func (p *connPool) get(addr string) (net.Conn, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || !p.enabled(addr) {
		return nil, 0
	}
	conns := p.idle[addr]
	for len(conns) > 0 {
		c := conns[len(conns)-1]
		conns = conns[:len(conns)-1]
		if time.Since(c.since) < p.maxIdle {
			p.idle[addr] = conns
			return c.conn, c.uses
		}
		c.conn.Close()
	}
	delete(p.idle, addr)
	p.missed[addr] = time.Now()
	return nil, 0
}

// put returns a healthy connection to the pool, or closes it when the pool is full (see burstKeep), disabled or closed.
func (p *connPool) put(addr string, conn net.Conn, uses int) {
	if _, ok := connAlive(conn); !ok { // cannot be checked before reuse
		conn.Close()
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// The longest unused are in front. Those that get would not use any more are closed here, since with others
	// used before them get may not come across them.
	conns := p.idle[addr]
	for len(conns) > 0 && time.Since(conns[0].since) >= p.maxIdle {
		conns[0].conn.Close()
		conns[0] = pooledConn{}
		conns = conns[1:]
	}
	if len(conns) < len(p.idle[addr]) {
		p.idle[addr] = conns
	}
	limit := p.max
	if at, ok := p.missed[addr]; ok {
		if time.Since(at) < burstKeep {
			limit *= burstFactor
		} else {
			delete(p.missed, addr)
		}
	}
	if p.closed || !p.enabled(addr) || len(conns) >= limit {
		conn.Close()
		return
	}
	p.idle[addr] = append(p.idle[addr], pooledConn{conn: conn, since: time.Now(), uses: uses})
}

// refuse turns pooling off for addr for a while and closes its idle connections.
func (p *connPool) refuse(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.noReuse[addr] = time.Now().Add(noReuseFor)
	for _, c := range p.idle[addr] {
		c.conn.Close()
	}
	delete(p.idle, addr)
}

// sweep closes the connections that have been idle for too long and drops what is out of date, for every address: get
// and put see to the one they are called for only, and one whose peer has gone for good is not asked for again. The
// connections in use are not in the pool. They are closed outside the mutex, which every request needs.
func (p *connPool) sweep() {
	var old []net.Conn
	p.mu.Lock()
	for addr, conns := range p.idle {
		for len(conns) > 0 && time.Since(conns[0].since) >= p.maxIdle { // the longest unused are in front
			old = append(old, conns[0].conn)
			conns[0] = pooledConn{}
			conns = conns[1:]
		}
		if len(conns) == 0 {
			delete(p.idle, addr)
		} else {
			p.idle[addr] = conns
		}
	}
	for addr, until := range p.noReuse {
		if !time.Now().Before(until) {
			delete(p.noReuse, addr)
		}
	}
	for addr, at := range p.missed {
		if time.Since(at) >= burstKeep {
			delete(p.missed, addr)
		}
	}
	p.mu.Unlock()
	for _, conn := range old {
		conn.Close()
	}
}

// run sweeps the pool until ctx ends, often enough for a connection to be closed here before the server does it.
func (p *connPool) run(ctx context.Context) {
	if p.max <= 0 {
		<-ctx.Done()
		return
	}
	ticker := time.NewTicker(max(p.maxIdle/2, time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			p.sweep()
		case <-ctx.Done():
			return
		}
	}
}

func (p *connPool) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for addr, conns := range p.idle {
		for _, c := range conns {
			c.conn.Close()
		}
		delete(p.idle, addr)
	}
}
