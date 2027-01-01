// Package client is a reusable Go client for the chat WebSocket protocol.
//
// It implements the recovery rules of the heartbeat contract:
//
//   - Events are applied per conversation strictly in seq order. An event
//     with seq <= cursor is a duplicate and ignored; seq > cursor+1 is a gap
//     and triggers sync.
//   - Every watermark with server_last_seq > cursor triggers sync. An
//     unknown conversation syncs from cursor 0.
//   - Syncs are coalesced (one in flight per conversation; later triggers
//     only raise the target) and rate limited.
//   - A conversation the user can no longer read (not_a_member, gone, or
//     their own member_leave) has its cursor dropped.
//   - No application frame for StaleTimeout (2.5x the heartbeat interval)
//     means the connection is stale: it is closed and re-dialed with
//     exponential backoff and jitter.
//   - Sends and mutations are retried with the same client_msg_id or
//     request_id until answered (at-least-once; the server deduplicates).
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"golang.org/x/time/rate"

	"chatserver/internal/protocol"
)

type Options struct {
	// URL of the WebSocket endpoint, e.g. ws://127.0.0.1:8080/v1/ws.
	URL string
	// Token returns a current access token; called before every dial.
	Token func(ctx context.Context) (string, error)
	Store CursorStore

	// Callbacks run on the client's event loop and must not block.
	OnEvent   func(protocol.Event)
	OnRemoved func(conv uuid.UUID, code string) // cursor dropped
	OnReady   func()
	OnFrame   func(typ string, raw []byte) // typing, presence, unknown

	// StaleTimeout overrides 2.5x the server's announced heartbeat interval.
	StaleTimeout   time.Duration
	SyncRate       float64 // sync requests per second (default 50)
	SyncBurst      int     // default 100
	SyncPageSize   int     // default protocol.DefaultSyncPage
	MinBackoff     time.Duration
	MaxBackoff     time.Duration
	RequestTimeout time.Duration // resend unanswered requests after this
	SyncTimeout    time.Duration // re-issue a sync with no answer after this (default 10s)
	Logger         *slog.Logger
}

// StaticToken returns a Token func for a fixed token.
func StaticToken(tok string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) { return tok, nil }
}

// ServerError is a non-retryable error frame.
type ServerError struct {
	Code    string
	Message string
}

func (e *ServerError) Error() string { return "server: " + e.Code + ": " + e.Message }

// Stats are cumulative counters, useful for tests and diagnostics.
type Stats struct {
	Connects        int64
	Readies         int64
	StaleReconnects int64
	SyncRequests    int64
	Applied         int64
	Duplicates      int64
	Gaps            int64
	Resends         int64
}

type stats struct {
	connects, readies, stale, syncs, applied, dups, gaps, resends atomic.Int64
}

type reply struct {
	ack protocol.Ack
	err error
}

type pending struct {
	key       string
	frame     []byte
	done      chan reply
	sentAt    time.Time // zero: not yet sent on the current connection
	notBefore time.Time
}

type convState struct {
	target     int64
	inflight   bool
	inflightID string
	inflightAt time.Time
	queued     bool
	probe      bool // sync to confirm membership after omission from a full snapshot
	retryAt    time.Time
}

type snapshotAcc struct {
	id    string
	next  int
	seen  map[uuid.UUID]bool
	valid bool
}

type Client struct {
	opts    Options
	log     *slog.Logger
	limiter *rate.Limiter
	st      stats
	forceCh chan struct{}

	mu      sync.Mutex
	ws      *websocket.Conn
	ready   bool
	userID  uuid.UUID
	pending map[string]*pending

	// Owned by the event loop.
	convs map[uuid.UUID]*convState
	queue []uuid.UUID
	snap  snapshotAcc
	stale time.Duration
}

func New(opts Options) *Client {
	if opts.Store == nil {
		opts.Store = NewMemoryStore()
	}
	if opts.SyncRate <= 0 {
		opts.SyncRate = 50
	}
	if opts.SyncBurst <= 0 {
		opts.SyncBurst = 100
	}
	if opts.SyncPageSize <= 0 {
		opts.SyncPageSize = protocol.DefaultSyncPage
	}
	if opts.MinBackoff <= 0 {
		opts.MinBackoff = 200 * time.Millisecond
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = 30 * time.Second
	}
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = 5 * time.Second
	}
	if opts.SyncTimeout <= 0 {
		opts.SyncTimeout = 10 * time.Second
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Client{
		opts: opts, log: log,
		limiter: rate.NewLimiter(rate.Limit(opts.SyncRate), opts.SyncBurst),
		forceCh: make(chan struct{}, 1),
		pending: map[string]*pending{},
		convs:   map[uuid.UUID]*convState{},
	}
}

func (c *Client) Stats() Stats {
	return Stats{
		Connects: c.st.connects.Load(), Readies: c.st.readies.Load(), StaleReconnects: c.st.stale.Load(),
		SyncRequests: c.st.syncs.Load(), Applied: c.st.applied.Load(), Duplicates: c.st.dups.Load(),
		Gaps: c.st.gaps.Load(), Resends: c.st.resends.Load(),
	}
}

// Cursor returns the last applied seq for conv.
func (c *Client) Cursor(conv uuid.UUID) int64 {
	v, _ := c.opts.Store.Get(conv)
	return v
}

// UserID is known after the first ready frame.
func (c *Client) UserID() uuid.UUID {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.userID
}

// ForceReconnect closes the current connection; Run re-dials.
func (c *Client) ForceReconnect() {
	select {
	case c.forceCh <- struct{}{}:
	default:
	}
}

var (
	errStale  = errors.New("client: connection stale")
	errForced = errors.New("client: reconnect requested")
)

// Run connects and keeps the client connected until ctx is cancelled.
func (c *Client) Run(ctx context.Context) error {
	backoff := c.opts.MinBackoff
	for {
		wasReady, err := c.session(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if wasReady {
			backoff = c.opts.MinBackoff
		}
		var delay time.Duration
		if !errors.Is(err, errForced) {
			// Equal jitter: half fixed, half random, so a fleet of clients
			// reconnecting after a restart spreads out.
			delay = backoff/2 + rand.N(backoff/2+1)
			backoff = min(backoff*2, c.opts.MaxBackoff)
		}
		c.log.Debug("reconnecting", "err", err, "delay", delay)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (c *Client) session(ctx context.Context) (wasReady bool, err error) {
	tok, err := c.opts.Token(ctx)
	if err != nil {
		return false, fmt.Errorf("token: %w", err)
	}
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	ws, resp, err := websocket.Dial(dctx, c.opts.URL, &websocket.DialOptions{
		Subprotocols: []string{protocol.Subprotocol},
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + tok}},
	})
	cancel()
	if err != nil {
		if resp != nil {
			return false, fmt.Errorf("dial: %w (status %d)", err, resp.StatusCode)
		}
		return false, fmt.Errorf("dial: %w", err)
	}
	c.st.connects.Add(1)
	ws.SetReadLimit(4 << 20)

	sctx, scancel := context.WithCancel(ctx)
	frames := make(chan []byte, 1024)
	readErr := make(chan error, 1)
	go func() {
		for {
			_, data, err := ws.Read(sctx)
			if err != nil {
				readErr <- err
				return
			}
			select {
			case frames <- data:
			case <-sctx.Done():
				return
			}
		}
	}()

	c.mu.Lock()
	c.ws, c.ready = ws, false
	for _, p := range c.pending {
		p.sentAt = time.Time{}
	}
	c.mu.Unlock()
	c.snap = snapshotAcc{}
	c.stale = c.opts.StaleTimeout
	if c.stale <= 0 {
		c.stale = protocol.StaleTimeout(protocol.DefaultWatermarkInterval)
	}
	defer func() {
		c.mu.Lock()
		c.ws, c.ready = nil, false
		c.mu.Unlock()
		scancel()
		ws.CloseNow()
		// Syncs in flight on this connection are lost; the next ready
		// re-triggers whatever is still behind.
		for _, st := range c.convs {
			st.inflight, st.queued = false, false
		}
		c.queue = nil
	}()

	lastFrame := time.Now()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			ws.Close(websocket.StatusNormalClosure, "")
			return wasReady, ctx.Err()
		case <-c.forceCh:
			ws.Close(websocket.StatusGoingAway, "client reconnect")
			return wasReady, errForced
		case err := <-readErr:
			return wasReady, err
		case data := <-frames:
			lastFrame = time.Now()
			if c.handle(ws, data) {
				wasReady = true
			}
			c.pump(ws)
		case now := <-tick.C:
			if now.Sub(lastFrame) > c.stale {
				c.st.stale.Add(1)
				c.log.Info("connection stale; reconnecting", "silence", now.Sub(lastFrame))
				// The peer is unresponsive, so a close handshake would only
				// wait for a reply that never comes: drop the socket.
				ws.CloseNow()
				return wasReady, errStale
			}
			c.pump(ws)
			c.resend(ws, now)
		}
	}
}

func (c *Client) write(ws *websocket.Conn, b []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = ws.Write(ctx, websocket.MessageText, b)
}

// handle processes one frame; it returns true when a ready snapshot completed.
func (c *Client) handle(ws *websocket.Conn, data []byte) bool {
	var head struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(data, &head) != nil {
		return false
	}
	switch head.Type {
	case protocol.TypeReady, protocol.TypeWatermarks:
		var wf protocol.WatermarkFrame
		if json.Unmarshal(data, &wf) != nil {
			return false
		}
		return c.onWatermarks(ws, wf)
	case protocol.TypeEvent:
		var ef protocol.EventFrame
		if json.Unmarshal(data, &ef) == nil {
			c.apply(ef.Event)
		}
	case protocol.TypeSyncResult:
		var r protocol.SyncResult
		if json.Unmarshal(data, &r) == nil {
			c.onSyncResult(r)
		}
	case protocol.TypeAck:
		var a protocol.Ack
		if json.Unmarshal(data, &a) == nil {
			c.resolve(ackKey(a.ConversationID, a.ClientMsgID, a.RequestID), reply{ack: a})
		}
	case protocol.TypeError:
		var e protocol.Error
		if json.Unmarshal(data, &e) == nil {
			c.onError(e, data)
		}
	default:
		if c.opts.OnFrame != nil {
			c.opts.OnFrame(head.Type, data)
		}
	}
	return false
}

func (c *Client) onWatermarks(ws *websocket.Conn, wf protocol.WatermarkFrame) bool {
	if wf.Type == protocol.TypeReady && wf.Page == 0 {
		c.mu.Lock()
		if wf.UserID != nil {
			c.userID = *wf.UserID
		}
		c.mu.Unlock()
		if c.opts.StaleTimeout <= 0 && wf.HeartbeatIntervalMS > 0 {
			c.stale = protocol.StaleTimeout(time.Duration(wf.HeartbeatIntervalMS) * time.Millisecond)
		}
	}
	for _, w := range wf.Watermarks {
		c.want(w.ConversationID, w.LastSeq)
	}

	// Track full snapshots page by page; pages from a different snapshot
	// are never combined.
	if wf.Full {
		if wf.Page == 0 {
			c.snap = snapshotAcc{id: wf.SnapshotID, seen: map[uuid.UUID]bool{}, valid: true}
		}
		if !c.snap.valid || c.snap.id != wf.SnapshotID || c.snap.next != wf.Page {
			c.snap.valid = false
		} else {
			c.snap.next++
			for _, w := range wf.Watermarks {
				c.snap.seen[w.ConversationID] = true
			}
			if !wf.HasMore {
				// Conversations we track but the server no longer lists:
				// confirm with a sync, which answers not_a_member or gone.
				for conv := range c.opts.Store.All() {
					if !c.snap.seen[conv] {
						c.state(conv).probe = true
						c.enqueue(conv)
					}
				}
				c.snap.valid = false
			}
		}
	}

	if wf.Type == protocol.TypeReady && !wf.HasMore {
		c.st.readies.Add(1)
		c.mu.Lock()
		c.ready = true
		c.mu.Unlock()
		c.resend(ws, time.Now())
		if c.opts.OnReady != nil {
			c.opts.OnReady()
		}
		return true
	}
	return false
}

func (c *Client) state(conv uuid.UUID) *convState {
	st := c.convs[conv]
	if st == nil {
		st = &convState{}
		c.convs[conv] = st
	}
	return st
}

// want records that the server has at least seq for conv.
func (c *Client) want(conv uuid.UUID, seq int64) {
	st := c.state(conv)
	if seq > st.target {
		st.target = seq
	}
	c.enqueue(conv)
}

func (c *Client) enqueue(conv uuid.UUID) {
	st := c.state(conv)
	if st.inflight || st.queued {
		return // coalesced: the running sync will pick up the new target
	}
	if st.target <= c.Cursor(conv) && !st.probe {
		return
	}
	st.queued = true
	c.queue = append(c.queue, conv)
}

// pump sends queued syncs within the rate limit.
func (c *Client) pump(ws *websocket.Conn) {
	c.mu.Lock()
	ready := c.ready
	c.mu.Unlock()
	if !ready {
		return
	}
	now := time.Now()
	for conv, st := range c.convs {
		if st.inflight && now.Sub(st.inflightAt) > c.opts.SyncTimeout {
			st.inflight = false // answer lost; try again
			c.enqueue(conv)
		}
	}
	var deferred []uuid.UUID
	for len(c.queue) > 0 {
		conv := c.queue[0]
		st := c.state(conv)
		if now.Before(st.retryAt) {
			c.queue = c.queue[1:]
			deferred = append(deferred, conv)
			continue
		}
		if !c.limiter.Allow() {
			break
		}
		c.queue = c.queue[1:]
		st.queued = false
		if st.inflight {
			continue
		}
		st.inflight, st.inflightAt, st.inflightID = true, now, uuid.NewString()
		b, _ := json.Marshal(protocol.ClientFrame{Type: protocol.TypeSync, RequestID: st.inflightID,
			ConversationID: conv, AfterSeq: c.Cursor(conv), Limit: c.opts.SyncPageSize})
		c.st.syncs.Add(1)
		c.write(ws, b)
	}
	c.queue = append(c.queue, deferred...)
}

func (c *Client) apply(ev protocol.Event) {
	cur := c.Cursor(ev.ConversationID)
	if ev.Seq <= cur {
		c.st.dups.Add(1)
		return
	}
	if ev.Seq != cur+1 {
		c.st.gaps.Add(1)
		c.want(ev.ConversationID, ev.Seq)
		return
	}
	if c.opts.OnEvent != nil {
		c.opts.OnEvent(ev)
	}
	c.opts.Store.Set(ev.ConversationID, ev.Seq)
	c.st.applied.Add(1)

	if ev.Type == protocol.EventMemberLeave {
		var p protocol.MemberPayload
		if json.Unmarshal(ev.Payload, &p) == nil && p.UserID == c.UserID() {
			c.drop(ev.ConversationID, protocol.ErrNotAMember)
		}
	}
}

func (c *Client) drop(conv uuid.UUID, code string) {
	c.opts.Store.Delete(conv)
	delete(c.convs, conv)
	if c.opts.OnRemoved != nil {
		c.opts.OnRemoved(conv, code)
	}
}

func (c *Client) onSyncResult(r protocol.SyncResult) {
	st := c.convs[r.ConversationID]
	if st == nil || !st.inflight || st.inflightID != r.RequestID {
		return // answer to a sync from an earlier connection
	}
	st.inflight, st.probe = false, false
	for _, ev := range r.Events {
		c.apply(ev)
	}
	if st = c.convs[r.ConversationID]; st == nil {
		return // dropped while applying (own member_leave)
	}
	if r.LastSeq > st.target {
		st.target = r.LastSeq
	}
	if r.HasMore || c.Cursor(r.ConversationID) < st.target {
		c.enqueue(r.ConversationID)
	}
}

func ackKey(conv uuid.UUID, clientMsgID, requestID string) string {
	if clientMsgID != "" {
		return "m:" + conv.String() + "/" + clientMsgID
	}
	return "r:" + requestID
}

func retryable(code string) bool {
	switch code {
	case protocol.ErrInternal, protocol.ErrShuttingDown, protocol.ErrRateLimited:
		return true
	}
	return false
}

func (c *Client) onError(e protocol.Error, raw []byte) {
	// Errors answering one of our syncs.
	if e.ConversationID != nil && e.RequestID != "" {
		if st := c.convs[*e.ConversationID]; st != nil && st.inflightID == e.RequestID {
			st.inflight = false
			switch e.Code {
			case protocol.ErrNotAMember, protocol.ErrGone:
				c.drop(*e.ConversationID, e.Code)
			default:
				st.retryAt = time.Now().Add(time.Second)
				c.enqueue(*e.ConversationID)
			}
			return
		}
	}
	if e.ClientMsgID != "" || e.RequestID != "" {
		var conv uuid.UUID
		if e.ConversationID != nil {
			conv = *e.ConversationID
		}
		key := ackKey(conv, e.ClientMsgID, e.RequestID)
		if retryable(e.Code) {
			c.mu.Lock()
			if p := c.pending[key]; p != nil {
				wait := time.Duration(e.RetryAfterMS) * time.Millisecond
				if wait < 200*time.Millisecond {
					wait = 200 * time.Millisecond
				}
				p.sentAt, p.notBefore = time.Time{}, time.Now().Add(wait)
			}
			c.mu.Unlock()
			return
		}
		if c.resolve(key, reply{err: &ServerError{Code: e.Code, Message: e.Message}}) {
			return
		}
	}
	if c.opts.OnFrame != nil {
		c.opts.OnFrame(protocol.TypeError, raw)
	}
}

func (c *Client) resolve(key string, r reply) bool {
	c.mu.Lock()
	p := c.pending[key]
	delete(c.pending, key)
	c.mu.Unlock()
	if p == nil {
		return false
	}
	p.done <- r
	return true
}

// resend (re)transmits pending requests that are unsent on this
// connection or unanswered for RequestTimeout.
func (c *Client) resend(ws *websocket.Conn, now time.Time) {
	c.mu.Lock()
	if !c.ready || c.ws != ws {
		c.mu.Unlock()
		return
	}
	var out [][]byte
	for _, p := range c.pending {
		if now.Before(p.notBefore) {
			continue
		}
		if p.sentAt.IsZero() || now.Sub(p.sentAt) > c.opts.RequestTimeout {
			if !p.sentAt.IsZero() {
				c.st.resends.Add(1)
			}
			p.sentAt = now
			out = append(out, p.frame)
		}
	}
	c.mu.Unlock()
	for _, b := range out {
		c.write(ws, b)
	}
}

func (c *Client) request(ctx context.Context, key string, frame any) (protocol.Ack, error) {
	b, err := json.Marshal(frame)
	if err != nil {
		return protocol.Ack{}, err
	}
	p := &pending{key: key, frame: b, done: make(chan reply, 1)}
	c.mu.Lock()
	if _, dup := c.pending[key]; dup {
		c.mu.Unlock()
		return protocol.Ack{}, fmt.Errorf("client: request %s already in flight", key)
	}
	c.pending[key] = p
	ws, ready := c.ws, c.ready
	if ws != nil && ready {
		p.sentAt = time.Now()
	}
	c.mu.Unlock()
	if ws != nil && ready {
		c.write(ws, b)
	}
	select {
	case r := <-p.done:
		return r.ack, r.err
	case <-ctx.Done():
		c.mu.Lock()
		if c.pending[key] == p {
			delete(c.pending, key)
		}
		c.mu.Unlock()
		return protocol.Ack{}, ctx.Err()
	}
}

// Send sends a message with a fresh client_msg_id and waits for its ACK,
// retrying across reconnects.
func (c *Client) Send(ctx context.Context, conv uuid.UUID, body string) (protocol.Ack, error) {
	return c.SendWithID(ctx, conv, uuid.NewString(), body)
}

// SendWithID sends with a caller-chosen client_msg_id (for retries that
// survive a client restart).
func (c *Client) SendWithID(ctx context.Context, conv uuid.UUID, clientMsgID, body string) (protocol.Ack, error) {
	return c.request(ctx, ackKey(conv, clientMsgID, ""), protocol.ClientFrame{
		Type: protocol.TypeSend, ConversationID: conv, ClientMsgID: clientMsgID, Body: body})
}

func (c *Client) mutate(ctx context.Context, f protocol.ClientFrame) (protocol.Ack, error) {
	f.RequestID = uuid.NewString()
	return c.request(ctx, ackKey(f.ConversationID, "", f.RequestID), f)
}

func (c *Client) Edit(ctx context.Context, conv, msg uuid.UUID, body string) (protocol.Ack, error) {
	return c.mutate(ctx, protocol.ClientFrame{Type: protocol.TypeEdit, ConversationID: conv, MessageID: msg, Body: body})
}

func (c *Client) Delete(ctx context.Context, conv, msg uuid.UUID) (protocol.Ack, error) {
	return c.mutate(ctx, protocol.ClientFrame{Type: protocol.TypeDelete, ConversationID: conv, MessageID: msg})
}

// MarkRead moves this user's read marker in conv to upToSeq: every message
// from others at or below it has been read. Usually upToSeq is the cursor.
// Calls that do not advance the marker are acknowledged as no-ops.
func (c *Client) MarkRead(ctx context.Context, conv uuid.UUID, upToSeq int64) (protocol.Ack, error) {
	return c.mutate(ctx, protocol.ClientFrame{Type: protocol.TypeReceipt, ConversationID: conv, Kind: "read", UpToSeq: upToSeq})
}

// MarkDelivered moves this user's delivered marker in conv to upToSeq.
func (c *Client) MarkDelivered(ctx context.Context, conv uuid.UUID, upToSeq int64) (protocol.Ack, error) {
	return c.mutate(ctx, protocol.ClientFrame{Type: protocol.TypeReceipt, ConversationID: conv, Kind: "delivered", UpToSeq: upToSeq})
}

// fire sends a frame once if connected (ephemeral frames).
func (c *Client) fire(f protocol.ClientFrame) {
	c.mu.Lock()
	ws, ready := c.ws, c.ready
	c.mu.Unlock()
	if ws == nil || !ready {
		return
	}
	b, _ := json.Marshal(f)
	c.write(ws, b)
}

// Typing sends an ephemeral typing indicator ("start" or "stop").
func (c *Client) Typing(conv uuid.UUID, state string) {
	c.fire(protocol.ClientFrame{Type: protocol.TypeTyping, ConversationID: conv, State: state})
}

// Activity reports user activity (resets the server's idle timer).
func (c *Client) Activity() { c.fire(protocol.ClientFrame{Type: protocol.TypeActivity}) }
