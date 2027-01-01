package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"chatserver/internal/chat"
	"chatserver/internal/fault"
	"chatserver/internal/httpx"
	"chatserver/internal/protocol"
	"chatserver/internal/telemetry"
)

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }

const handlerTimeout = 15 * time.Second

var knownTypes = map[string]bool{
	protocol.TypeSend: true, protocol.TypeSync: true, protocol.TypeEdit: true, protocol.TypeDelete: true,
	protocol.TypeReceipt: true, protocol.TypeTyping: true, protocol.TypeActivity: true,
}

func (g *Gateway) readLoop(c *conn) {
	for {
		typ, data, err := c.ws.Read(c.ctx)
		if err != nil {
			return // closed, or read limit exceeded (library closes with 1009)
		}
		if typ != websocket.MessageText {
			c.closeHard(websocket.StatusUnsupportedData, "text frames only")
			return
		}
		var f protocol.ClientFrame
		if err := json.Unmarshal(data, &f); err != nil {
			c.send(protocol.Error{Type: protocol.TypeError, Code: protocol.ErrBadRequest, Message: "invalid JSON frame"})
			continue
		}
		label := f.Type
		if !knownTypes[label] {
			label = "unknown"
		}
		g.m.FramesIn.WithLabelValues(label).Inc()
		g.dispatch(c, f)
	}
}

func errorFrame(err error, f protocol.ClientFrame) protocol.Error {
	e := protocol.Error{Type: protocol.TypeError, Code: protocol.ErrInternal, Message: "internal error",
		RequestID: f.RequestID, ClientMsgID: f.ClientMsgID}
	var he *httpx.Error
	if errors.As(err, &he) {
		e.Code, e.Message = he.Code, he.Message
	}
	if f.ConversationID != [16]byte{} {
		id := f.ConversationID
		e.ConversationID = &id
	}
	return e
}

func (g *Gateway) fail(ctx context.Context, c *conn, f protocol.ClientFrame, err error) {
	ef := errorFrame(err, f)
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("error.code", ef.Code))
	if ef.Code == protocol.ErrInternal {
		span.SetStatus(codes.Error, err.Error())
		g.log.Error("frame handler failed", "type", f.Type, "user_id", c.user, "conn_id", c.id,
			"trace_id", telemetry.TraceID(ctx), "err", err)
	}
	c.send(ef)
}

// rateLimited reports (and answers) frames over the user's budget. Sends
// and other mutations share UserLimiter (also used by REST); sync and
// typing have separate budgets so recovery and keystrokes cannot starve
// sending.
func (g *Gateway) rateLimited(c *conn, f protocol.ClientFrame) bool {
	lim, scope := g.UserLimiter, "ws_mutation"
	switch f.Type {
	case protocol.TypeSync:
		lim, scope = g.SyncLimiter, "ws_sync"
	case protocol.TypeTyping:
		lim, scope = g.TypingLimiter, "ws_typing"
	}
	if lim == nil {
		return false
	}
	ok, retry := lim.Allow(c.user.String())
	if ok {
		return false
	}
	g.m.RateLimited.WithLabelValues(scope).Inc()
	if f.Type == protocol.TypeTyping {
		return true // ephemeral; drop silently
	}
	e := errorFrame(httpx.NewError(429, protocol.ErrRateLimited, "rate limit exceeded"), f)
	e.RetryAfterMS = retry.Milliseconds()
	if e.RetryAfterMS < 1 {
		e.RetryAfterMS = 1
	}
	c.send(e)
	return true
}

func (g *Gateway) dispatch(c *conn, f protocol.ClientFrame) {
	if f.Type == protocol.TypeActivity {
		if g.Presence != nil {
			g.Presence.Activity(c.user, c.id)
		}
		return
	}
	g.opGate.RLock()
	defer g.opGate.RUnlock()
	if g.draining.Load() {
		c.send(errorFrame(httpx.NewError(503, protocol.ErrShuttingDown, "server is shutting down; reconnect"), f))
		return
	}
	if g.rateLimited(c, f) {
		return
	}
	// Handlers are not tied to the connection: once a transaction starts it
	// runs to completion even if the client disconnects.
	ctx, cancel := context.WithTimeout(context.Background(), handlerTimeout)
	defer cancel()
	ctx, span := telemetry.Tracer().Start(ctx, "ws."+f.Type, trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("user_id", c.user.String()),
			attribute.String("conversation_id", f.ConversationID.String()),
			attribute.Int64("conn_id", int64(c.id))))
	defer span.End()

	switch f.Type {
	case protocol.TypeSend:
		g.handleSend(ctx, c, f)
	case protocol.TypeSync:
		g.handleSync(ctx, c, f)
	case protocol.TypeEdit:
		res, err := g.chat.Edit(ctx, c.user, f.ConversationID, f.MessageID, f.Body)
		g.mutationAck(ctx, c, f, res, err)
	case protocol.TypeDelete:
		res, err := g.chat.Delete(ctx, c.user, f.ConversationID, f.MessageID)
		g.mutationAck(ctx, c, f, res, err)
	case protocol.TypeReceipt:
		res, err := g.chat.Receipt(ctx, c.user, f.ConversationID, f.Kind, f.UpToSeq, f.MessageID)
		g.mutationAck(ctx, c, f, res, err)
	case protocol.TypeTyping:
		if g.Typing == nil {
			return
		}
		if err := g.Typing.Handle(ctx, c.user, f.ConversationID, f.State); err != nil {
			g.fail(ctx, c, f, err)
		}
		if g.Presence != nil {
			g.Presence.Activity(c.user, c.id)
		}
	default:
		c.send(errorFrame(httpx.NewError(400, protocol.ErrBadRequest, "unknown frame type"), f))
	}
}

func (g *Gateway) handleSend(ctx context.Context, c *conn, f protocol.ClientFrame) {
	start := time.Now()
	res, err := g.chat.Send(ctx, c.user, f.ConversationID, f.ClientMsgID, f.Body)
	if errors.Is(err, chat.ErrSimulatedCrash) {
		return // fault injection: behave as if the process died after commit
	}
	if err != nil {
		g.fail(ctx, c, f, err)
		return
	}
	if g.Presence != nil {
		g.Presence.Activity(c.user, c.id)
	}
	if fault.Hit(fault.SendBeforeAck) != nil {
		return // fault injection: published but ACK lost
	}
	ack := protocol.Ack{Type: protocol.TypeAck, ClientMsgID: f.ClientMsgID, ConversationID: f.ConversationID,
		MessageID: &res.MessageID, EventID: &res.EventID, Seq: res.Seq, CreatedAt: &res.CreatedAt, Duplicate: res.Duplicate}
	b, _ := json.Marshal(ack)
	c.enqueue(b, func() { _ = fault.Hit(fault.SendAfterAck) })
	g.m.SendLatency.Observe(time.Since(start).Seconds())
}

func (g *Gateway) handleSync(ctx context.Context, c *conn, f protocol.ClientFrame) {
	page, err := g.chat.Sync(ctx, c.user, f.ConversationID, f.AfterSeq, f.Limit)
	if err != nil {
		g.fail(ctx, c, f, err)
		return
	}
	g.m.SyncEvents.Observe(float64(len(page.Events)))
	c.send(protocol.SyncResult{Type: protocol.TypeSyncResult, RequestID: f.RequestID, ConversationID: f.ConversationID,
		Events: page.Events, HasMore: page.HasMore, LastSeq: page.LastSeq})
}

func (g *Gateway) mutationAck(ctx context.Context, c *conn, f protocol.ClientFrame, res chat.MutationResult, err error) {
	if err != nil {
		g.fail(ctx, c, f, err)
		return
	}
	if g.Presence != nil {
		g.Presence.Activity(c.user, c.id)
	}
	ack := protocol.Ack{Type: protocol.TypeAck, RequestID: f.RequestID, ConversationID: f.ConversationID,
		EventID: res.EventID, Seq: res.Seq, Noop: res.Noop}
	if f.MessageID != uuid.Nil {
		ack.MessageID = &f.MessageID
	}
	c.send(ack)
}
