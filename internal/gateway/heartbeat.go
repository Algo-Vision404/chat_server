package gateway

import (
	"context"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/protocol"
)

// heartbeatBatch bounds the users per watermark query and the sessions per
// session query, so one tick stays a handful of round trips however many
// connections the node holds.
const heartbeatBatch = 1000

// heartbeatLoop is the node-wide heartbeat. Every WatermarkInterval it
// reads current watermarks for all connected users in batched queries and
// queues one frame (possibly empty) per connection, with a full snapshot
// every SnapshotInterval. Every SessionCheck it validates all live sessions
// in batched queries and closes revoked or expired ones.
//
// Database round trips per tick are ceil(users / 1000), not one per
// connection; the contract is unchanged: watermarks are read from Postgres
// using membership at send time, and a frame is sent every interval.
func (g *Gateway) heartbeatLoop(ctx context.Context) {
	defer close(g.hbDone)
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
		case <-ctx.Done():
			return
		case <-wm.C:
			tick++
			start := time.Now()
			g.watermarkTick(ctx, tick%perFull == 0)
			g.m.HeartbeatTick.Observe(time.Since(start).Seconds())
		case <-sess.C:
			g.sessionTick(ctx)
		}
	}
}

// heartbeatConns returns connections whose ready frame has been queued.
func (g *Gateway) heartbeatConns() []*conn {
	g.mu.Lock()
	conns := make([]*conn, 0, len(g.conns))
	for c := range g.conns {
		conns = append(conns, c)
	}
	g.mu.Unlock()
	out := conns[:0]
	for _, c := range conns {
		c.hbMu.Lock()
		ok := c.hbReady
		c.hbMu.Unlock()
		if ok {
			out = append(out, c)
		}
	}
	return out
}

func (g *Gateway) watermarkTick(ctx context.Context, full bool) {
	conns := g.heartbeatConns()
	if len(conns) == 0 {
		return
	}
	byUser := map[uuid.UUID][]*conn{}
	for _, c := range conns {
		byUser[c.user] = append(byUser[c.user], c)
	}
	users := make([]uuid.UUID, 0, len(byUser))
	for u := range byUser {
		users = append(users, u)
	}
	for lo := 0; lo < len(users); lo += heartbeatBatch {
		batch := users[lo:min(lo+heartbeatBatch, len(users))]
		qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		wms, err := g.chat.WatermarksForUsers(qctx, batch)
		cancel()
		g.m.HeartbeatQueries.Inc()
		for _, u := range batch {
			for _, c := range byUser[u] {
				c.hbMu.Lock()
				if err != nil {
					// Keep the heartbeat alive; lastSent is unchanged, so
					// the next successful tick reports what this one missed.
					g.enqueueSnapshot(c, protocol.TypeWatermarks, false, []protocol.Watermark{})
				} else {
					c.applySnapshot(g, protocol.TypeWatermarks, full, wms[u])
				}
				c.hbMu.Unlock()
			}
		}
		if err != nil {
			g.log.Warn("heartbeat watermarks failed; sent empty frames", "users", len(batch), "err", err)
		}
	}
}

func (g *Gateway) sessionTick(ctx context.Context) {
	conns := g.heartbeatConns()
	bySession := map[uuid.UUID][]*conn{}
	for _, c := range conns {
		bySession[c.principal.SessionID] = append(bySession[c.principal.SessionID], c)
	}
	ids := make([]uuid.UUID, 0, len(bySession))
	for id := range bySession {
		ids = append(ids, id)
	}
	for lo := 0; lo < len(ids); lo += heartbeatBatch {
		batch := ids[lo:min(lo+heartbeatBatch, len(ids))]
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		active, err := g.auth.ActiveSessions(qctx, batch)
		cancel()
		g.m.HeartbeatQueries.Inc()
		if err != nil {
			g.log.Warn("heartbeat session check failed", "err", err)
			continue // fail open: a database blip must not disconnect everyone
		}
		for _, id := range batch {
			if active[id] {
				continue
			}
			for _, c := range bySession[id] {
				c.closeGraceful(protocol.CloseTokenExpired, "session expired or revoked")
			}
		}
	}
}
