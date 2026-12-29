package testserver

import (
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Proxy is a TCP proxy whose server->client direction can be frozen per
// connection, simulating a half-dead network path: the socket stays open
// but no frames arrive.
type Proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	conns  []*proxyConn
	closed atomic.Bool
}

type proxyConn struct {
	client, upstream net.Conn
	frozen           atomic.Bool
}

// NewProxy proxies to the server's listener and returns the proxied
// WebSocket URL.
func (s *Server) NewProxy(t testing.TB) (*Proxy, string) {
	t.Helper()
	p, url, err := StartProxy(s.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p, url
}

// StartProxy proxies to an http://host:port base URL (usable outside
// tests, e.g. demos).
func StartProxy(baseURL string) (*Proxy, string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", err
	}
	p := &Proxy{ln: ln, target: strings.TrimPrefix(baseURL, "http://")}
	go p.accept()
	return p, "ws://" + ln.Addr().String() + "/v1/ws", nil
}

func (p *Proxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		up, err := net.Dial("tcp", p.target)
		if err != nil {
			c.Close()
			continue
		}
		// Keep the proxy's receive window small so that, once frozen, the
		// server's socket fills quickly on every OS (Linux autotunes
		// loopback buffers to several MB).
		if tc, ok := up.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(16 << 10)
		}
		pc := &proxyConn{client: c, upstream: up}
		p.mu.Lock()
		p.conns = append(p.conns, pc)
		p.mu.Unlock()
		go func() { _, _ = io.Copy(up, c); up.Close(); c.Close() }()
		go pc.downstream()
	}
}

func (pc *proxyConn) downstream() {
	defer pc.client.Close()
	defer pc.upstream.Close()
	buf := make([]byte, 32<<10)
	for {
		n, err := pc.upstream.Read(buf)
		for n > 0 && pc.frozen.Load() {
			time.Sleep(10 * time.Millisecond)
		}
		if n > 0 {
			if _, werr := pc.client.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// FreezeAll stops server->client traffic on every existing connection.
// Connections opened afterwards are unaffected.
func (p *Proxy) FreezeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.frozen.Store(true)
	}
}

func (p *Proxy) Close() {
	if p.closed.Swap(true) {
		return
	}
	p.ln.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.frozen.Store(false)
		c.client.Close()
		c.upstream.Close()
	}
}
