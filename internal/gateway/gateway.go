// Package gateway serves the realtime WebSocket endpoint.
package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"chatserver/internal/auth"
	"chatserver/internal/broker"
	"chatserver/internal/chat"
	"chatserver/internal/httpx"
	"chatserver/internal/metrics"
	"chatserver/internal/protocol"
)

type Config struct {
	WatermarkInterval time.Duration
	SnapshotInterval  time.Duration
	PingInterval      time.Duration
	SessionCheck      time.Duration
	MaxFrameBytes     int64
	OutboundQueue     int
	WriteTimeout      time.Duration
	AllowedOrigins    []string
}

// Presence receives connection lifecycle and activity signals.
type Presence interface {
	Connect(user uuid.UUID, connID uint64)
	Disconnect(user uuid.UUID, connID uint64)
	Activity(user uuid.UUID, connID uint64)
}

// Typing handles ephemeral typing frames.
type Typing interface {
	Handle(ctx context.Context, user, conv uuid.UUID, state string) error
}

// Limiter is a keyed rate limiter.
type Limiter interface {
	Allow(key string) (ok bool, retryAfter time.Duration)
}

type Gateway struct {
	cfg    Config
	auth   *auth.Service
	chat   *chat.Service
	broker broker.Broker
	log    *slog.Logger
	m      *metrics.Metrics

	Presence      Presence
	Typing        Typing
	UserLimiter   Limiter // per-user limit on send/edit/delete/receipt (shared with REST)
	SyncLimiter   Limiter // per-user limit on sync requests
	TypingLimiter Limiter // per-user limit on typing frames (excess dropped silently)
	IPLimiter     Limiter // optional per-IP limit on handshakes

	mu      sync.Mutex
	closing bool
	users   map[uuid.UUID]*userConns
	conns   map[*conn]struct{}
	wg      sync.WaitGroup
	nextID  atomic.Uint64

	// opGate lets Shutdown wait for in-flight frame handlers to finish
	// before it starts refusing new ones.
	opGate   sync.RWMutex
	draining atomic.Bool
}

type userConns struct {
	conns map[*conn]struct{}
	unsub func()
}

func New(cfg Config, a *auth.Service, c *chat.Service, b broker.Broker, log *slog.Logger, m *metrics.Metrics) *Gateway {
	if cfg.OutboundQueue <= 0 {
		cfg.OutboundQueue = 256
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = 20 * time.Second
	}
	if cfg.SessionCheck <= 0 {
		cfg.SessionCheck = 15 * time.Second
	}
	if cfg.WatermarkInterval <= 0 {
		cfg.WatermarkInterval = protocol.DefaultWatermarkInterval
	}
	if cfg.SnapshotInterval < cfg.WatermarkInterval {
		cfg.SnapshotInterval = protocol.DefaultSnapshotInterval
	}
	return &Gateway{cfg: cfg, auth: a, chat: c, broker: b, log: log, m: m,
		users: map[uuid.UUID]*userConns{}, conns: map[*conn]struct{}{}}
}

// bearerFromSubprotocols finds "bearer.<token>" among offered subprotocols.
// Browsers cannot set headers on WebSocket requests, and query strings end
// up in logs, so this is how the web client authenticates.
func bearerFromSubprotocols(r *http.Request) string {
	for _, v := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, p := range strings.Split(v, ",") {
			p = strings.TrimSpace(p)
			if strings.HasPrefix(p, protocol.BearerPrefix) {
				return strings.TrimPrefix(p, protocol.BearerPrefix)
			}
		}
	}
	return ""
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if g.IPLimiter != nil {
		if ok, retry := g.IPLimiter.Allow(httpx.ClientIP(r)); !ok {
			g.m.RateLimited.WithLabelValues("ws_handshake").Inc()
			w.Header().Set("Retry-After", fmt.Sprint(int(retry.Seconds())+1))
			httpx.WriteError(w, r, httpx.NewError(http.StatusTooManyRequests, protocol.ErrRateLimited, "too many connection attempts"))
			return
		}
	}
	token := auth.BearerToken(r)
	if token == "" {
		token = bearerFromSubprotocols(r)
	}
	p, err := g.auth.Authenticate(r.Context(), token)
	if err != nil {
		httpx.WriteError(w, r, err)
		return
	}

	g.mu.Lock()
	if g.closing {
		g.mu.Unlock()
		httpx.WriteError(w, r, httpx.NewError(http.StatusServiceUnavailable, protocol.ErrShuttingDown, "server is shutting down"))
		return
	}
	g.wg.Add(1)
	g.mu.Unlock()
	defer g.wg.Done()

	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:   []string{protocol.Subprotocol},
		OriginPatterns: g.cfg.AllowedOrigins,
	})
	if err != nil {
		return // Accept already wrote the HTTP error
	}
	if ws.Subprotocol() != protocol.Subprotocol {
		ws.Close(websocket.StatusPolicyViolation, "subprotocol "+protocol.Subprotocol+" required")
		return
	}
	ws.SetReadLimit(g.cfg.MaxFrameBytes)

	ctx, cancel := context.WithCancel(context.Background())
	c := &conn{
		id: g.nextID.Add(1), user: p.UserID, principal: p, ws: ws, g: g, ctx: ctx, cancel: cancel,
		out: make(chan outFrame, g.cfg.OutboundQueue), writerDone: make(chan struct{}),
		lastSent: map[uuid.UUID]int64{},
	}
	g.run(c)
}

func (g *Gateway) run(c *conn) {
	g.m.Connections.Inc()
	g.m.ConnectionsTotal.Inc()
	defer g.m.Connections.Dec()

	g.register(c)
	go c.writeLoop()

	// ready is always the first frame. Live events published while it is
	// being built are held by the start gate and follow it.
	if err := g.sendSnapshot(c, protocol.TypeReady, true); err != nil {
		g.log.Warn("ready snapshot failed; closing", "user_id", c.user, "err", err)
		c.closeHard(websocket.StatusInternalError, "could not load conversations")
	}
	c.start()
	if g.Presence != nil {
		g.Presence.Connect(c.user, c.id)
	}
	go c.pingLoop()
	go g.heartbeat(c)

	g.readLoop(c)

	c.cancel()
	g.unregister(c)
	if g.Presence != nil {
		g.Presence.Disconnect(c.user, c.id)
	}
	c.closeGraceful(websocket.StatusNormalClosure, "")
	c.ws.CloseNow()
	<-c.writerDone
}

func (g *Gateway) register(c *conn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.conns[c] = struct{}{}
	uc := g.users[c.user]
	if uc == nil {
		uc = &userConns{conns: map[*conn]struct{}{}}
		user := c.user
		uc.unsub = g.broker.Subscribe(broker.UserTopic(user), func(payload []byte) { g.deliver(user, payload) })
		g.users[c.user] = uc
	}
	uc.conns[c] = struct{}{}
}

func (g *Gateway) unregister(c *conn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.conns, c)
	if uc := g.users[c.user]; uc != nil {
		delete(uc.conns, c)
		if len(uc.conns) == 0 {
			uc.unsub()
			delete(g.users, c.user)
		}
	}
}

// deliver fans a broker payload out to every local connection of user.
func (g *Gateway) deliver(user uuid.UUID, payload []byte) {
	g.mu.Lock()
	uc := g.users[user]
	var targets []*conn
	if uc != nil {
		targets = make([]*conn, 0, len(uc.conns))
		for c := range uc.conns {
			targets = append(targets, c)
		}
	}
	g.mu.Unlock()
	for _, c := range targets {
		c.enqueue(payload, nil)
	}
}

// ConnCount returns the number of open connections (tests and metrics).
func (g *Gateway) ConnCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.conns)
}

func (g *Gateway) heartbeat(c *conn) {
	wm := time.NewTicker(g.cfg.WatermarkInterval)
	defer wm.Stop()
	sess := time.NewTicker(g.cfg.SessionCheck)
	defer sess.Stop()
	perFull := int((g.cfg.SnapshotInterval + g.cfg.WatermarkInterval - 1) / g.cfg.WatermarkInterval)
	if perFull < 1 {
		perFull = 1
	}
	tick := 0
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-wm.C:
			tick++
			if err := g.sendSnapshot(c, protocol.TypeWatermarks, tick%perFull == 0); err != nil {
				g.log.Warn("watermarks failed", "user_id", c.user, "err", err)
			}
		case <-sess.C:
			ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
			ok, err := g.auth.SessionActive(ctx, c.principal.SessionID)
			cancel()
			if err == nil && !ok {
				c.closeGraceful(protocol.CloseTokenExpired, "session expired or revoked")
				return
			}
		}
	}
}

// sendSnapshot reads watermarks from Postgres and queues them as one or
// more pages. Full snapshots list every conversation; incremental ones list
// only conversations whose last_seq differs from what this connection was
// last told. A frame is always sent, even with no watermarks, so the client
// can detect a stale connection.
func (g *Gateway) sendSnapshot(c *conn, typ string, full bool) error {
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	wms, err := g.chat.Watermarks(ctx, c.user)
	cancel()
	if err != nil {
		if typ == protocol.TypeReady {
			return err
		}
		// Keep the heartbeat alive; lastSent is unchanged, so the next
		// successful tick reports whatever this one missed.
		g.enqueueSnapshot(c, typ, false, []protocol.Watermark{})
		return fmt.Errorf("read watermarks: %w", err)
	}
	list := make([]protocol.Watermark, 0, len(wms))
	if full {
		list = append(list, wms...)
	} else {
		for _, w := range wms {
			if prev, ok := c.lastSent[w.ConversationID]; !ok || prev != w.LastSeq {
				list = append(list, w)
			}
		}
	}
	c.lastSent = make(map[uuid.UUID]int64, len(wms))
	for _, w := range wms {
		c.lastSent[w.ConversationID] = w.LastSeq
	}
	g.enqueueSnapshot(c, typ, full, list)
	return nil
}

func (g *Gateway) enqueueSnapshot(c *conn, typ string, full bool, list []protocol.Watermark) {
	c.snapSeq++
	id := fmt.Sprintf("%x-%x-%d", c.id, time.Now().UnixNano()&0xffffff, c.snapSeq)
	pages := (len(list) + protocol.MaxWatermarksPerFrame - 1) / protocol.MaxWatermarksPerFrame
	if pages == 0 {
		pages = 1
	}
	for i := 0; i < pages; i++ {
		lo := i * protocol.MaxWatermarksPerFrame
		hi := min(lo+protocol.MaxWatermarksPerFrame, len(list))
		f := protocol.WatermarkFrame{Type: typ, SnapshotID: id, Page: i, HasMore: i < pages-1, Full: full,
			Watermarks: list[lo:hi]}
		if typ == protocol.TypeReady {
			f.UserID = &c.user
			f.HeartbeatIntervalMS = g.cfg.WatermarkInterval.Milliseconds()
			b, _ := jsonMarshal(f)
			c.enqueueFirst(b)
			continue
		}
		c.send(f)
	}
}

// Shutdown drains the gateway: it waits for in-flight frame handlers so
// their ACKs are queued, refuses new frames, flushes each connection's
// queue and closes it with CloseShuttingDown.
func (g *Gateway) Shutdown(ctx context.Context) error {
	g.mu.Lock()
	g.closing = true
	g.mu.Unlock()

	gated := make(chan struct{})
	go func() {
		g.opGate.Lock()
		g.draining.Store(true)
		g.opGate.Unlock()
		close(gated)
	}()
	select {
	case <-gated:
	case <-ctx.Done():
		g.draining.Store(true)
	}

	g.mu.Lock()
	conns := make([]*conn, 0, len(g.conns))
	for c := range g.conns {
		conns = append(conns, c)
	}
	g.mu.Unlock()
	for _, c := range conns {
		c.closeGraceful(protocol.CloseShuttingDown, "server shutting down")
	}

	done := make(chan struct{})
	go func() { g.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		for _, c := range conns {
			c.ws.CloseNow()
		}
		return errors.New("gateway: shutdown deadline exceeded; connections force-closed")
	}
}
