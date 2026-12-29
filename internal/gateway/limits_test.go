package gateway_test

import (
	"chatserver/internal/testutil"
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
)

func TestWebSocketSendRateLimit(t *testing.T) {
	s := testserver.Start(t, func(c *config.Config) {
		c.RateUserPerSec, c.RateUserBurst = 1, 5
		c.RateTypingPerSec, c.RateTypingBurst = 0.001, 2
	})
	a, b := s.Signup("alice"), s.Signup("bob")
	dm, _, err := testutil.DM(context.Background(), s.App.Chat, a.ID, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	ca := s.Dial(a.Token)
	ca.NextOf(protocol.TypeReady, 2*time.Second)
	cb := s.Dial(b.Token)
	cb.NextOf(protocol.TypeReady, 2*time.Second)

	for i := 0; i < 10; i++ {
		ca.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: dm.ID, ClientMsgID: uuid.NewString(), Body: "flood"})
	}
	acks, limited := 0, 0
	for acks+limited < 10 {
		f := ca.Next(2 * time.Second)
		switch f.Type {
		case protocol.TypeAck:
			acks++
		case protocol.TypeError:
			var e protocol.Error
			f.Decode(&e)
			if e.Code != protocol.ErrRateLimited || e.RetryAfterMS <= 0 || e.ClientMsgID == "" {
				t.Fatalf("error = %+v", e)
			}
			limited++
		}
	}
	if acks != 5 || limited != 5 {
		t.Fatalf("acks=%d limited=%d, want 5 and 5 (burst 5)", acks, limited)
	}
	if n := promtest.ToFloat64(s.App.Metrics.RateLimited.WithLabelValues("ws_mutation")); n != 5 {
		t.Fatalf("ws_mutation metric = %v", n)
	}
	// Other users have their own budget.
	cb.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: dm.ID, ClientMsgID: "b1", Body: "hi"})
	if f := cb.NextOf(protocol.TypeAck, 2*time.Second); f.Type != protocol.TypeAck {
		t.Fatal("bob limited by alice's traffic")
	}
	// Sync has its own budget: still allowed with the send budget empty.
	ca.Send(protocol.ClientFrame{Type: protocol.TypeSync, RequestID: "s1", ConversationID: dm.ID})
	ca.NextOf(protocol.TypeSyncResult, 2*time.Second)

	// Typing over budget is dropped silently (no error frame).
	ca.Drain()
	for i := 0; i < 5; i++ {
		ca.Send(protocol.ClientFrame{Type: protocol.TypeTyping, ConversationID: dm.ID, State: "start"})
	}
	if f, err := ca.TryNext(300 * time.Millisecond); err == nil && f.Type == protocol.TypeError {
		t.Fatalf("typing over budget produced an error frame: %s", f.Raw)
	}
	// Frames are handled asynchronously; wait for all five to be counted.
	for deadline := time.Now().Add(5 * time.Second); ; {
		n := promtest.ToFloat64(s.App.Metrics.RateLimited.WithLabelValues("ws_typing"))
		if n == 3 {
			break
		}
		if n > 3 || time.Now().After(deadline) {
			t.Fatalf("ws_typing metric = %v, want 3", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRESTRateLimits(t *testing.T) {
	s := testserver.Start(t, func(c *config.Config) {
		c.RateAuthPerSec, c.RateAuthBurst = 0.001, 3
		c.RateIPPerSec, c.RateIPBurst = 0.001, 20
		c.RateUserPerSec, c.RateUserBurst = 0.001, 2
	})
	u := s.Signup("alice")

	// Credential endpoints: 3 attempts, then 429 with Retry-After.
	for i := 0; i < 3; i++ {
		if code := s.Do("POST", "/v1/auth/login", "", map[string]string{"username": "alice", "password": "wrongpass1"}, nil); code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d", i, code)
		}
	}
	req, _ := http.NewRequest("POST", s.URL+"/v1/auth/login", strings.NewReader(`{"username":"alice","password":"password123"}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("4th login = %d Retry-After=%q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}

	// Per-user mutation budget (burst 2) applies to REST writes, not reads.
	for i := 0; i < 2; i++ {
		if code := s.Do("POST", "/v1/conversations/groups", u.Token, map[string]any{"title": "g"}, nil); code != http.StatusCreated {
			t.Fatalf("create %d = %d", i, code)
		}
	}
	if code := s.Do("POST", "/v1/conversations/groups", u.Token, map[string]any{"title": "g"}, nil); code != http.StatusTooManyRequests {
		t.Fatalf("3rd create = %d, want 429", code)
	}
	if code := s.Do("GET", "/v1/conversations", u.Token, nil, nil); code != http.StatusOK {
		t.Fatalf("GET with exhausted write budget = %d", code)
	}
	// The same budget covers WebSocket sends.
	c := s.Dial(u.Token)
	var ready protocol.WatermarkFrame
	c.NextOf(protocol.TypeReady, 2*time.Second).Decode(&ready)
	c.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: ready.Watermarks[0].ConversationID, ClientMsgID: "x", Body: "hi"})
	var e protocol.Error
	c.NextOf(protocol.TypeError, 2*time.Second).Decode(&e)
	if e.Code != protocol.ErrRateLimited {
		t.Fatalf("ws send after REST exhausted budget = %+v", e)
	}

	// Per-IP budget (burst 20, ~9 used so far): eventually 429, while
	// health checks are never limited.
	got429 := false
	for i := 0; i < 30 && !got429; i++ {
		got429 = s.Do("GET", "/v1/me", u.Token, nil, nil) == http.StatusTooManyRequests
	}
	if !got429 {
		t.Fatal("per-IP limit never triggered")
	}
	for i := 0; i < 5; i++ {
		if code := s.Do("GET", "/healthz", "", nil, nil); code != http.StatusOK {
			t.Fatalf("healthz limited: %d", code)
		}
	}
	// Handshakes count against the IP budget too.
	if _, err := s.TryDial(testserver.DialOptions(u.Token)); err == nil || !strings.Contains(err.Error(), "429") {
		t.Fatalf("handshake over IP budget: %v", err)
	}
}

func TestOversizedFrameRejected(t *testing.T) {
	s := testserver.Start(t, func(c *config.Config) { c.MaxFrameBytes = 2048 })
	u := s.Signup("alice")
	c := s.Dial(u.Token)
	c.NextOf(protocol.TypeReady, 2*time.Second)
	c.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: uuid.New(), ClientMsgID: "big", Body: strings.Repeat("x", 4096)})
	for {
		_, err := c.TryNext(3 * time.Second)
		if err == testserver.ErrTimeout {
			t.Fatal("connection not closed after oversized frame")
		}
		if err != nil {
			if code := websocket.CloseStatus(err); code != websocket.StatusMessageTooBig {
				t.Fatalf("close = %v (%d), want 1009", err, code)
			}
			return
		}
	}
}

func TestSlowConsumerDroppedWithoutBlockingOthers(t *testing.T) {
	s := testserver.Start(t, func(c *config.Config) {
		c.OutboundQueue = 16
		c.WatermarkInterval, c.SnapshotInterval = time.Hour, time.Hour
	})
	a, b, c := s.Signup("alice"), s.Signup("bob"), s.Signup("carol")
	g, err := testutil.Group(context.Background(), s.App.Chat, a.ID, "g", []uuid.UUID{b.ID, c.ID})
	if err != nil {
		t.Fatal(err)
	}
	proxy, url := s.NewProxy(t)
	bob := s.DialURL(url, b.Token)
	bob.NextOf(protocol.TypeReady, 2*time.Second)
	carol := s.Dial(c.Token)
	carol.NextOf(protocol.TypeReady, 2*time.Second)
	if s.App.Gateway.ConnCount() != 2 {
		t.Fatalf("conns = %d", s.App.Gateway.ConnCount())
	}

	proxy.FreezeAll() // bob stops reading
	// How much data it takes to fill the kernel buffers between the server
	// and a stalled reader depends on the OS (Linux autotunes loopback
	// buffers to several MB), so keep sending until the server gives up on
	// bob, with a generous cap.
	const maxSends = 4000
	body := strings.Repeat("y", 3900)
	var durations []time.Duration
	var last int64
	n := 0
	for n < maxSends && s.App.Gateway.ConnCount() == 2 {
		start := time.Now()
		r, err := s.App.Chat.Send(context.Background(), a.ID, g.ID, uuid.NewString(), body)
		if err != nil {
			t.Fatal(err)
		}
		n++
		last = r.Seq
		durations = append(durations, time.Since(start))
	}
	// Publishing never waits on a slow socket. If it did, sends would stall
	// for the write timeout (10s); occasional GC or fsync pauses on a busy
	// CI runner are not that, so check the bulk and the extreme separately.
	slices.Sort(durations)
	p95, worst := durations[len(durations)*95/100], durations[len(durations)-1]
	if p95 > 250*time.Millisecond || worst > 2*time.Second {
		t.Fatalf("send latency p95=%s max=%s: publishing appears to wait on the stalled reader", p95, worst)
	}
	deadline := time.Now().Add(5 * time.Second)
	for s.App.Gateway.ConnCount() != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("slow consumer not disconnected after %d sends (~%d KiB); conns=%d", n, n*len(body)/1024, s.App.Gateway.ConnCount())
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("stalled reader disconnected after %d sends (~%d KiB)", n, n*len(body)/1024)
	if v := promtest.ToFloat64(s.App.Metrics.SlowConsumers); v != 1 {
		t.Fatalf("slow consumer metric = %v", v)
	}
	// Carol, a healthy reader, got every event.
	got := 0
	for got < n {
		f := carol.Next(3 * time.Second)
		if f.Type == protocol.TypeEvent {
			got++
		}
	}
	// Bob reconnects and recovers everything through sync.
	bob2 := s.Dial(b.Token)
	var wf protocol.WatermarkFrame
	bob2.NextOf(protocol.TypeReady, 2*time.Second).Decode(&wf)
	if flatten([]protocol.WatermarkFrame{wf})[g.ID] != last {
		t.Fatalf("ready watermark = %v, want %d", wf.Watermarks, last)
	}
	var after int64
	for after < last {
		page := syncAfter(t, bob2, g.ID, after)
		after = page.Events[len(page.Events)-1].Seq
	}
}
