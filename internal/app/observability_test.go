package app_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
	"chatserver/internal/testutil"
)

func scrape(t *testing.T, s *testserver.Server) string {
	t.Helper()
	resp, err := http.Get(s.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}

func TestMetricsExposed(t *testing.T) {
	s := testserver.Start(t, nil)
	a, b := s.Signup("alice"), s.Signup("bob")
	dm, _, err := testutil.DM(context.Background(), s.App.Chat, a.ID, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	ca, cb := s.Dial(a.Token), s.Dial(b.Token)
	ca.NextOf(protocol.TypeReady, 2*time.Second)
	cb.NextOf(protocol.TypeReady, 2*time.Second)
	ca.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: dm.ID, ClientMsgID: "m1", Body: "hi"})
	ca.NextOf(protocol.TypeAck, 2*time.Second)
	ca.Send(protocol.ClientFrame{Type: protocol.TypeSync, RequestID: "s", ConversationID: dm.ID})
	ca.NextOf(protocol.TypeSyncResult, 2*time.Second)

	body := scrape(t, s)
	for _, want := range []string{
		"chat_ws_connections 2",
		"chat_ws_connections_total 2",
		"chat_send_latency_seconds_count 1",
		"chat_sync_events_count 1",
		"chat_publish_errors_total 0",
		"chat_slow_consumer_disconnects_total 0",
		`chat_ws_frames_in_total{type="send"} 1`,
		"chat_outbound_queue_depth_count",
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
}

func TestTracingSpansAndPropagation(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(prevTP); otel.SetTextMapPropagator(prevProp) })

	s := testserver.Start(t, nil)
	a, b := s.Signup("alice"), s.Signup("bob")
	dm, _, _ := testutil.DM(context.Background(), s.App.Chat, a.ID, b.ID)

	// An incoming traceparent is continued by the HTTP span.
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	req, _ := http.NewRequest("GET", s.URL+"/v1/me", nil)
	req.Header.Set("Authorization", "Bearer "+a.Token)
	req.Header.Set("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	req.Header.Set("X-Request-ID", "req-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	c := s.Dial(a.Token)
	c.NextOf(protocol.TypeReady, 2*time.Second)
	c.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: dm.ID, ClientMsgID: "m1", Body: "hi"})
	c.NextOf(protocol.TypeAck, 2*time.Second)

	var httpSpan, wsSpan, sendSpan sdktrace.ReadOnlySpan
	deadline := time.Now().Add(2 * time.Second)
	for (httpSpan == nil || wsSpan == nil || sendSpan == nil) && time.Now().Before(deadline) {
		for _, sp := range rec.Ended() {
			switch sp.Name() {
			case "GET /v1/me":
				httpSpan = sp
			case "ws.send":
				wsSpan = sp
			case "chat.send":
				sendSpan = sp
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if httpSpan == nil || wsSpan == nil || sendSpan == nil {
		t.Fatalf("missing spans: http=%v ws=%v send=%v", httpSpan != nil, wsSpan != nil, sendSpan != nil)
	}
	if got := httpSpan.SpanContext().TraceID().String(); got != traceID {
		t.Fatalf("http span trace id %s, want propagated %s", got, traceID)
	}
	attrs := map[string]string{}
	for _, kv := range httpSpan.Attributes() {
		attrs[string(kv.Key)] = kv.Value.Emit()
	}
	if attrs["request_id"] != "req-123" || attrs["http.status_code"] != "200" {
		t.Fatalf("http span attributes = %v", attrs)
	}
	if sendSpan.Parent().SpanID() != wsSpan.SpanContext().SpanID() {
		t.Fatal("chat.send is not a child of ws.send")
	}
	sendAttrs := map[string]string{}
	for _, kv := range sendSpan.Attributes() {
		sendAttrs[string(kv.Key)] = kv.Value.Emit()
	}
	if sendAttrs["seq"] != "3" || sendAttrs["duplicate"] != "false" || sendAttrs["conversation_id"] != dm.ID.String() {
		t.Fatalf("chat.send attributes = %v", sendAttrs)
	}
}

// Shutdown during a burst of sends: every message that committed had its
// ACK delivered before the connection closed with 4002, and nothing was
// ACKed that did not commit.
func TestGracefulShutdownLosesNoAckedMessages(t *testing.T) {
	s := testserver.Start(t, nil)
	owner := s.Signup("owner")
	const senders, perSender = 4, 150
	users := make([]testserver.User, senders)
	ids := make([]uuid.UUID, senders)
	for i := range users {
		users[i] = s.Signup("user" + string(rune('a'+i)))
		ids[i] = users[i].ID
	}
	g, err := testutil.Group(context.Background(), s.App.Chat, owner.ID, "g", ids)
	if err != nil {
		t.Fatal(err)
	}

	type result struct {
		acked   map[string]bool
		refused int
		close   websocket.StatusCode
	}
	results := make([]result, senders)
	conns := make([]*testserver.Conn, senders)
	for i, u := range users {
		conns[i] = s.Dial(u.Token)
		conns[i].NextOf(protocol.TypeReady, 2*time.Second)
	}
	firstAck := make(chan struct{})
	var once sync.Once
	var wg sync.WaitGroup
	for i := range users {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := conns[i]
			go func() {
				for j := 0; j < perSender; j++ {
					b := protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: g.ID,
						ClientMsgID: uuid.NewString(), Body: "burst"}
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					err := c.WS.Write(ctx, websocket.MessageText, mustJSON(b))
					cancel()
					if err != nil {
						return
					}
				}
			}()
			r := result{acked: map[string]bool{}}
			for {
				f, err := c.TryNext(10 * time.Second)
				if err != nil {
					r.close = websocket.CloseStatus(err)
					break
				}
				switch f.Type {
				case protocol.TypeAck:
					var a protocol.Ack
					f.Decode(&a)
					r.acked[a.ClientMsgID] = true
					once.Do(func() { close(firstAck) })
				case protocol.TypeError:
					var e protocol.Error
					f.Decode(&e)
					if e.Code == protocol.ErrShuttingDown {
						r.refused++
					}
				}
			}
			results[i] = r
		}(i)
	}

	<-firstAck
	time.Sleep(150 * time.Millisecond) // let the burst build up
	s.App.MarkDraining()
	if code := s.Do("GET", "/readyz", "", nil, nil); code != http.StatusServiceUnavailable {
		t.Fatalf("readyz while draining = %d", code)
	}
	if code := s.Do("GET", "/healthz", "", nil, nil); code != http.StatusOK {
		t.Fatalf("healthz while draining = %d", code)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.App.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	wg.Wait()

	totalAcked, totalCommitted := 0, 0
	for i, u := range users {
		r := results[i]
		if r.close != 4002 {
			t.Fatalf("sender %d closed with %d, want 4002 (shutting down)", i, r.close)
		}
		rows, err := s.DB.Pool.Query(context.Background(), `SELECT client_msg_id FROM messages WHERE conversation_id = $1 AND sender_id = $2`, g.ID, u.ID)
		if err != nil {
			t.Fatal(err)
		}
		committed := map[string]bool{}
		for rows.Next() {
			var id string
			_ = rows.Scan(&id)
			committed[id] = true
		}
		rows.Close()
		for id := range committed {
			if !r.acked[id] {
				t.Fatalf("sender %d: message %s committed but its ACK was lost in shutdown", i, id)
			}
		}
		for id := range r.acked {
			if !committed[id] {
				t.Fatalf("sender %d: ACK for %s without a committed message", i, id)
			}
		}
		totalAcked += len(r.acked)
		totalCommitted += len(committed)
	}
	if totalAcked == senders*perSender {
		t.Log("warning: every send finished before shutdown; the drain path was not exercised")
	}
	t.Logf("%d committed, %d acked, shutdown mid-burst of %d sends", totalCommitted, totalAcked, senders*perSender)
}
