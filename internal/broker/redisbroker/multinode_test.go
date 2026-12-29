package redisbroker_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"chatserver/internal/app"
	"chatserver/internal/broker/redisbroker"
	"chatserver/internal/client"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
	"chatserver/internal/testutil"
)

type watcher struct {
	mu     sync.Mutex
	events map[int64]time.Time
	frames []protocol.Typing
	pres   []protocol.Presence
}

func connect(t *testing.T, url, token string, w *watcher) *client.Client {
	t.Helper()
	c := client.New(client.Options{
		URL: url, Token: client.StaticToken(token), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		OnEvent: func(ev protocol.Event) {
			w.mu.Lock()
			w.events[ev.Seq] = time.Now()
			w.mu.Unlock()
		},
		OnFrame: func(typ string, raw []byte) {
			w.mu.Lock()
			defer w.mu.Unlock()
			switch typ {
			case protocol.TypeTyping:
				var ty protocol.Typing
				_ = json.Unmarshal(raw, &ty)
				w.frames = append(w.frames, ty)
			case protocol.TypePresence:
				var p protocol.Presence
				_ = json.Unmarshal(raw, &p)
				w.pres = append(w.pres, p)
			}
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = c.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return c
}

func waitUntil(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Two server nodes share Postgres and Redis. A user on node 1 and a user on
// node 2 exchange messages, typing and presence live, across nodes.
func TestTwoNodesShareLiveDelivery(t *testing.T) {
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	b1, err := redisbroker.New(ctx, RedisURL(), quiet)
	if err != nil {
		t.Skipf("redis not available: %v", err)
	}
	b2, err := redisbroker.New(ctx, RedisURL(), quiet)
	if err != nil {
		t.Fatal(err)
	}
	tdb := testutil.NewDB(t)
	n1 := testserver.StartOn(t, tdb, nil, app.WithBroker(b1))
	n2 := testserver.StartOn(t, tdb, nil, app.WithBroker(b2))

	alice, bob := n1.Signup("alice"), n1.Signup("bob")
	dm, _, err := testutil.DM(ctx, n1.App.Chat, alice.ID, bob.ID)
	if err != nil {
		t.Fatal(err)
	}
	aw, bw := &watcher{events: map[int64]time.Time{}}, &watcher{events: map[int64]time.Time{}}
	bc := connect(t, n2.WSURL, bob.Token, bw)
	waitUntil(t, "bob synced on node 2", 3*time.Second, func() bool { return bc.Cursor(dm.ID) == 2 })
	ac := connect(t, n1.WSURL, alice.Token, aw)
	waitUntil(t, "alice synced on node 1", 3*time.Second, func() bool { return ac.Cursor(dm.ID) == 2 })
	if n1.App.Gateway.ConnCount() != 1 || n2.App.Gateway.ConnCount() != 1 {
		t.Fatalf("connections: node1=%d node2=%d", n1.App.Gateway.ConnCount(), n2.App.Gateway.ConnCount())
	}

	// Presence published on node 1 reaches bob on node 2.
	waitUntil(t, "alice's presence on node 2", 3*time.Second, func() bool {
		bw.mu.Lock()
		defer bw.mu.Unlock()
		for _, p := range bw.pres {
			if p.UserID == alice.ID && p.Status == protocol.PresenceOnline {
				return true
			}
		}
		return false
	})

	syncsBefore := bc.Stats().SyncRequests
	var worst time.Duration
	for i := 0; i < 20; i++ {
		sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		start := time.Now()
		ack, err := ac.Send(sctx, dm.ID, "across nodes")
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		waitUntil(t, "cross-node delivery", 2*time.Second, func() bool { return bc.Cursor(dm.ID) >= ack.Seq })
		if d := time.Since(start); d > worst {
			worst = d
		}
	}
	// Live fan-out, not recovery: no gaps and (almost) no extra syncs.
	if st := bc.Stats(); st.Gaps != 0 || st.SyncRequests > syncsBefore+1 {
		t.Fatalf("delivery used sync instead of live fan-out: %+v (syncs before %d)", st, syncsBefore)
	}
	t.Logf("20 messages node1 -> node2: slowest send-to-receive %s", worst.Round(time.Millisecond))

	// Typing from node 2 reaches node 1.
	bc.Typing(dm.ID, "start")
	waitUntil(t, "typing on node 1", 2*time.Second, func() bool {
		aw.mu.Lock()
		defer aw.mu.Unlock()
		return len(aw.frames) > 0 && aw.frames[0].UserID == bob.ID
	})
}
