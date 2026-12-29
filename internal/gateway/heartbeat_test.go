package gateway_test

import (
	"context"
	"testing"
	"time"

	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
	"chatserver/internal/testutil"
)

// The heartbeat costs a constant number of queries per tick, however many
// connections the node holds: one batched watermark query (per 1,000
// users) instead of one per connection.
func TestHeartbeatQueriesDoNotScaleWithConnections(t *testing.T) {
	s := testserver.Start(t, func(c *config.Config) {
		c.WatermarkInterval, c.SnapshotInterval = 200*time.Millisecond, 600*time.Millisecond
		c.SessionCheck = time.Hour // count watermark queries only
	})
	owner := s.Signup("owner")
	const users = 40
	conns := make([]*testserver.Conn, 0, users)
	for i := 0; i < users; i++ {
		u := s.Signup("user" + string(rune('a'+i/26)) + string(rune('a'+i%26)))
		if _, _, err := testutil.DM(context.Background(), s.App.Chat, owner.ID, u.ID); err != nil {
			t.Fatal(err)
		}
		c := s.Dial(u.Token)
		c.NextOf(protocol.TypeReady, 2*time.Second)
		conns = append(conns, c)
	}

	for _, c := range conns {
		c.Drain()
	}
	before := promtest.ToFloat64(s.App.Metrics.HeartbeatQueries)
	time.Sleep(time.Second) // ~5 ticks
	queries := promtest.ToFloat64(s.App.Metrics.HeartbeatQueries) - before

	// Every connection still got a frame on every tick...
	for i, c := range conns {
		frames := 0
		for {
			f, err := c.TryNext(10 * time.Millisecond)
			if err != nil {
				break
			}
			if f.Type == protocol.TypeWatermarks {
				frames++
			}
		}
		if frames < 4 {
			t.Fatalf("connection %d got %d watermark frames in ~5 ticks", i, frames)
		}
	}
	// ...for about one query per tick, where the per-connection design
	// needed one per connection per tick (~200 here).
	if queries < 4 || queries > 7 {
		t.Fatalf("heartbeat issued %v queries over ~5 ticks for %d connections, want ~5", queries, users)
	}
	t.Logf("%d connections, ~5 ticks: %v heartbeat queries (per-connection design: ~%d)", users, queries, 5*users)
}

// Revoking a session closes its connections at the next batched check.
func TestHeartbeatClosesRevokedSessions(t *testing.T) {
	s := testserver.Start(t, func(c *config.Config) { c.SessionCheck = 200 * time.Millisecond })
	a, b := s.Signup("alice"), s.Signup("bob")
	ca, cb := s.Dial(a.Token), s.Dial(b.Token)
	ca.NextOf(protocol.TypeReady, 2*time.Second)
	cb.NextOf(protocol.TypeReady, 2*time.Second)
	p, err := s.App.Auth.Authenticate(context.Background(), a.Token)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.App.Auth.Logout(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ca.Closed():
	case <-time.After(3 * time.Second):
		t.Fatal("revoked session's connection not closed")
	}
	for {
		if _, err := ca.TryNext(time.Second); err != nil {
			if err == testserver.ErrTimeout {
				t.Fatal("no close")
			}
			break
		}
	}
	// Bob's connection is unaffected. (The server unregisters alice just
	// after her client sees the close frame, so poll.)
	cb.NextOf(protocol.TypeWatermarks, 2*time.Second)
	for deadline := time.Now().Add(3 * time.Second); s.App.Gateway.ConnCount() != 1; {
		if time.Now().After(deadline) {
			t.Fatalf("conns = %d, want 1", s.App.Gateway.ConnCount())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
