package gateway

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"chatserver/internal/auth"
	"chatserver/internal/protocol"
)

type outFrame struct {
	data  []byte
	after func() // runs after the frame is written to the socket
}

// conn is one WebSocket connection. All outbound frames go through a single
// bounded queue drained by writeLoop, so frame order is enqueue order.
type conn struct {
	id        uint64
	user      uuid.UUID
	principal auth.Principal
	ws        *websocket.Conn
	g         *Gateway
	ctx       context.Context
	cancel    context.CancelFunc

	out        chan outFrame
	writerDone chan struct{}

	mu          sync.Mutex
	started     bool       // false until the ready snapshot is queued
	pending     []outFrame // live frames that arrived before ready
	closing     bool
	closeCode   websocket.StatusCode
	closeReason string
	hard        atomic.Bool

	// Guarded by hbMu (ready snapshot and node heartbeat): the last
	// watermark sent per conversation, the snapshot counter, and whether
	// ready has been queued (heartbeat frames must never precede it).
	hbMu     sync.Mutex
	lastSent map[uuid.UUID]int64
	snapSeq  uint64
	hbReady  bool
}

func (c *conn) pushLocked(f outFrame) bool {
	select {
	case c.out <- f:
		c.g.m.QueueDepth.Observe(float64(len(c.out)))
		return true
	default:
		// The client is not keeping up. Close it; it recovers via sync on
		// reconnect, so nothing is lost.
		c.g.m.SlowConsumers.Inc()
		c.g.log.Warn("closing slow consumer", "user_id", c.user, "conn_id", c.id, "queue", cap(c.out))
		c.beginCloseLocked(protocol.CloseSlowConsumer, "slow consumer: outbound queue full", true)
		return false
	}
}

// enqueue queues a frame for writing. It never blocks.
func (c *conn) enqueue(data []byte, after func()) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		c.g.m.DroppedFrames.Inc()
		return false
	}
	f := outFrame{data: data, after: after}
	if !c.started {
		if len(c.pending) >= cap(c.out) {
			c.g.m.SlowConsumers.Inc()
			c.beginCloseLocked(protocol.CloseSlowConsumer, "slow consumer: outbound queue full", true)
			return false
		}
		c.pending = append(c.pending, f)
		return true
	}
	return c.pushLocked(f)
}

// enqueueFirst bypasses the start gate; used for the ready snapshot.
func (c *conn) enqueueFirst(data []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return false
	}
	return c.pushLocked(outFrame{data: data})
}

// start releases live frames that arrived while ready was being built.
func (c *conn) start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.started = true
	for _, f := range c.pending {
		if c.closing || !c.pushLocked(f) {
			break
		}
	}
	c.pending = nil
}

func (c *conn) send(v any) bool {
	b, err := json.Marshal(v)
	if err != nil {
		c.g.log.Error("marshal frame", "err", err)
		return false
	}
	return c.enqueue(b, nil)
}

// beginCloseLocked stops accepting frames. A graceful close lets the writer
// flush the queue and then sends the close frame; a hard close abandons the
// queue and closes immediately.
func (c *conn) beginCloseLocked(code websocket.StatusCode, reason string, hard bool) {
	if c.closing {
		return
	}
	c.closing = true
	c.closeCode, c.closeReason = code, reason
	if hard {
		c.hard.Store(true)
		// Try to deliver the close reason, but a stalled peer may never
		// accept it: cap the handshake and then drop the socket.
		go c.ws.Close(code, reason)
		time.AfterFunc(time.Second, func() { c.ws.CloseNow() })
	}
	close(c.out)
}

func (c *conn) closeGraceful(code websocket.StatusCode, reason string) {
	c.mu.Lock()
	c.beginCloseLocked(code, reason, false)
	c.mu.Unlock()
}

func (c *conn) closeHard(code websocket.StatusCode, reason string) {
	c.mu.Lock()
	c.beginCloseLocked(code, reason, true)
	c.mu.Unlock()
}

func (c *conn) writeLoop() {
	defer close(c.writerDone)
	for f := range c.out {
		if c.hard.Load() {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), c.g.cfg.WriteTimeout)
		err := c.ws.Write(ctx, websocket.MessageText, f.data)
		cancel()
		if err != nil {
			c.ws.CloseNow()
			return
		}
		if f.after != nil {
			f.after()
		}
	}
	if !c.hard.Load() {
		c.ws.Close(c.closeCode, c.closeReason)
	}
}

// pingLoop sends payload-free (library-numbered) protocol pings for
// liveness only. Application data never rides on ping/pong.
func (c *conn) pingLoop() {
	t := time.NewTicker(c.g.cfg.PingInterval)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(c.ctx, c.g.cfg.PingInterval)
			err := c.ws.Ping(ctx)
			cancel()
			if err != nil && c.ctx.Err() == nil {
				c.g.log.Info("ping failed; closing", "user_id", c.user, "conn_id", c.id, "err", err)
				c.ws.CloseNow()
				return
			}
		}
	}
}
