package gateway_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/app"
	"chatserver/internal/chat"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
	"chatserver/internal/testutil"
)

type pair struct {
	s      *testserver.Server
	a, b   testserver.User
	ca, cb *testserver.Conn
	conv   uuid.UUID
	fp     *chat.FaultyPublisher
}

// newPair starts a server whose publisher is wrapped in a FaultyPublisher,
// creates a DM between alice and bob, and connects both.
func newPair(t *testing.T) *pair {
	t.Helper()
	p := &pair{}
	p.s = testserver.Start(t, nil, app.WithPublisherWrapper(func(next chat.Publisher) chat.Publisher {
		p.fp = chat.NewFaultyPublisher(next)
		return p.fp
	}))
	p.a, p.b = p.s.Signup("alice"), p.s.Signup("bob")
	dm, _, err := testutil.DM(context.Background(), p.s.App.Chat, p.a.ID, p.b.ID)
	if err != nil {
		t.Fatal(err)
	}
	p.conv = dm.ID
	p.ca, p.cb = p.s.Dial(p.a.Token), p.s.Dial(p.b.Token)
	p.ca.Snapshot(protocol.TypeReady, 2*time.Second)
	p.cb.Snapshot(protocol.TypeReady, 2*time.Second)
	return p
}

func (p *pair) send(c *testserver.Conn, clientMsgID, body string) {
	c.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: p.conv, ClientMsgID: clientMsgID, Body: body})
}

// reply waits for the ack or error answering clientMsgID.
func reply(t *testing.T, c *testserver.Conn, clientMsgID string, timeout time.Duration) (protocol.Ack, *protocol.Error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		f, err := c.TryNext(time.Until(deadline))
		if err != nil {
			t.Fatalf("waiting for reply to %s: %v", clientMsgID, err)
		}
		switch f.Type {
		case protocol.TypeAck:
			var a protocol.Ack
			f.Decode(&a)
			if a.ClientMsgID == clientMsgID {
				return a, nil
			}
		case protocol.TypeError:
			var e protocol.Error
			f.Decode(&e)
			if e.ClientMsgID == clientMsgID {
				return protocol.Ack{}, &e
			}
		}
	}
}

// noReply asserts no ack/error for clientMsgID arrives within d.
func noReply(t *testing.T, c *testserver.Conn, clientMsgID string, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		f, err := c.TryNext(time.Until(deadline))
		if err != nil {
			return // timeout
		}
		if f.Type == protocol.TypeAck || f.Type == protocol.TypeError {
			var a protocol.Ack
			f.Decode(&a)
			if a.ClientMsgID == clientMsgID {
				t.Fatalf("unexpected %s for %s", f.Type, clientMsgID)
			}
		}
	}
}

// liveEvent waits for an event frame with the given seq.
func liveEvent(t *testing.T, c *testserver.Conn, seq int64, timeout time.Duration) protocol.Event {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		f, err := c.TryNext(time.Until(deadline))
		if err != nil {
			t.Fatalf("waiting for live event seq %d: %v", seq, err)
		}
		if f.Type == protocol.TypeEvent {
			var ef protocol.EventFrame
			f.Decode(&ef)
			if ef.Event.Seq == seq {
				return ef.Event
			}
		}
	}
}

// noLiveEvent asserts no event frame with seq arrives within d.
func noLiveEvent(t *testing.T, c *testserver.Conn, seq int64, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		f, err := c.TryNext(time.Until(deadline))
		if err != nil {
			return
		}
		if f.Type == protocol.TypeEvent {
			var ef protocol.EventFrame
			f.Decode(&ef)
			if ef.Event.Seq == seq {
				t.Fatalf("event seq %d was delivered live", seq)
			}
		}
	}
}

func (p *pair) counts(t *testing.T, clientMsgID string) (messages, events int) {
	t.Helper()
	ctx := context.Background()
	if err := p.s.DB.Pool.QueryRow(ctx, `SELECT count(*) FROM messages WHERE conversation_id = $1 AND client_msg_id = $2`, p.conv, clientMsgID).Scan(&messages); err != nil {
		t.Fatal(err)
	}
	if err := p.s.DB.Pool.QueryRow(ctx, `SELECT count(*) FROM events e JOIN messages m ON m.id = e.message_id
		WHERE e.conversation_id = $1 AND m.client_msg_id = $2 AND e.type = 'message'`, p.conv, clientMsgID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	return
}

func (p *pair) gapless(t *testing.T) int64 {
	t.Helper()
	var last, n, max int64
	ctx := context.Background()
	if err := p.s.DB.Pool.QueryRow(ctx, `SELECT last_seq FROM conversations WHERE id = $1`, p.conv).Scan(&last); err != nil {
		t.Fatal(err)
	}
	if err := p.s.DB.Pool.QueryRow(ctx, `SELECT count(*), COALESCE(max(seq), 0) FROM events WHERE conversation_id = $1`, p.conv).Scan(&n, &max); err != nil {
		t.Fatal(err)
	}
	if n != last || max != last {
		t.Fatalf("not gapless: events=%d max=%d last_seq=%d", n, max, last)
	}
	return last
}

// syncAfter syncs over the socket and returns the events.
func syncAfter(t *testing.T, c *testserver.Conn, conv uuid.UUID, after int64) protocol.SyncResult {
	t.Helper()
	rid := uuid.NewString()
	c.Send(protocol.ClientFrame{Type: protocol.TypeSync, RequestID: rid, ConversationID: conv, AfterSeq: after})
	for {
		f := c.NextOf(protocol.TypeSyncResult, 2*time.Second)
		var r protocol.SyncResult
		f.Decode(&r)
		if r.RequestID == rid {
			return r
		}
	}
}

func TestSendAckAfterCommitAndLiveMatchesSync(t *testing.T) {
	p := newPair(t)
	p.send(p.ca, "m1", "hello bob")
	ack, e := reply(t, p.ca, "m1", 2*time.Second)
	if e != nil {
		t.Fatalf("error: %+v", e)
	}
	if ack.Seq != 3 || ack.Duplicate || ack.MessageID == nil || ack.EventID == nil {
		t.Fatalf("ack = %+v (DM starts with two member_join events)", ack)
	}
	// The ACK is sent strictly after commit: the row is visible now.
	if m, ev := p.counts(t, "m1"); m != 1 || ev != 1 {
		t.Fatalf("after ack: messages=%d events=%d", m, ev)
	}

	live := liveEvent(t, p.cb, ack.Seq, 2*time.Second)
	if live.EventID != *ack.EventID {
		t.Fatalf("live event id %s != ack event id %s", live.EventID, *ack.EventID)
	}
	// Invariant 2: the live payload is exactly what sync reproduces.
	page := syncAfter(t, p.cb, p.conv, ack.Seq-1)
	if len(page.Events) != 1 {
		t.Fatalf("sync = %+v", page)
	}
	lj, _ := json.Marshal(live)
	sj, _ := json.Marshal(page.Events[0])
	if string(lj) != string(sj) {
		t.Fatalf("live and sync differ:\nlive: %s\nsync: %s", lj, sj)
	}
	var mp protocol.MessagePayload
	_ = json.Unmarshal(live.Payload, &mp)
	if mp.Body != "hello bob" || mp.SenderID != p.a.ID || mp.ClientMsgID != "m1" {
		t.Fatalf("payload = %+v", mp)
	}
}

func TestSendValidationAndAuthorization(t *testing.T) {
	p := newPair(t)
	cases := []struct {
		name, id, body, code string
	}{
		{"empty body", "v1", "   ", protocol.ErrBadRequest},
		{"missing client_msg_id", "", "hi", protocol.ErrBadRequest},
		{"body too long", "v2", string(make([]rune, 5000)), protocol.ErrBadRequest},
	}
	for _, tc := range cases {
		body := tc.body
		if tc.name == "body too long" {
			b := make([]byte, 4001)
			for i := range b {
				b[i] = 'x'
			}
			body = string(b)
		}
		p.send(p.ca, tc.id, body)
		_, e := reply(t, p.ca, tc.id, 2*time.Second)
		if e == nil || e.Code != tc.code {
			t.Fatalf("%s: reply = %+v, want %s", tc.name, e, tc.code)
		}
	}
	// A non-member cannot send, and learns nothing about the conversation.
	x := p.s.Signup("mallory")
	cx := p.s.Dial(x.Token)
	cx.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: p.conv, ClientMsgID: "x1", Body: "hi"})
	if _, e := reply(t, cx, "x1", 2*time.Second); e == nil || e.Code != protocol.ErrNotAMember {
		t.Fatalf("non-member reply = %+v", e)
	}
	if last := p.gapless(t); last != 2 {
		t.Fatalf("rejected sends changed last_seq to %d", last)
	}
}

// Matrix row: duplicate client_msg_id -> one message and one event.
func TestDuplicateClientMsgID(t *testing.T) {
	p := newPair(t)
	p.send(p.ca, "dup", "once")
	a1, _ := reply(t, p.ca, "dup", 2*time.Second)
	p.send(p.ca, "dup", "once")
	a2, _ := reply(t, p.ca, "dup", 2*time.Second)
	if a1.Duplicate || !a2.Duplicate || a1.Seq != a2.Seq || *a1.MessageID != *a2.MessageID || *a1.EventID != *a2.EventID {
		t.Fatalf("acks differ: %+v vs %+v", a1, a2)
	}
	if m, ev := p.counts(t, "dup"); m != 1 || ev != 1 {
		t.Fatalf("messages=%d events=%d, want 1 and 1", m, ev)
	}
	// The same client_msg_id from a different sender is a different message.
	p.send(p.cb, "dup", "mine")
	if b, _ := reply(t, p.cb, "dup", 2*time.Second); b.Duplicate || b.Seq == a1.Seq {
		t.Fatalf("other sender's ack = %+v", b)
	}
	p.gapless(t)
}

// Matrix row: concurrent retries of one client_msg_id -> one seq, no gaps.
func TestConcurrentRetriesAllocateOneSeq(t *testing.T) {
	p := newPair(t)
	const n = 20
	var wg sync.WaitGroup
	results := make([]chat.SendResult, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = p.s.App.Chat.Send(context.Background(), p.a.ID, p.conv, "race", "same message")
		}(i)
	}
	wg.Wait()
	originals := 0
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("send %d: %v", i, errs[i])
		}
		if results[i].Seq != results[0].Seq || results[i].MessageID != results[0].MessageID {
			t.Fatalf("send %d got seq %d, send 0 got %d", i, results[i].Seq, results[0].Seq)
		}
		if !results[i].Duplicate {
			originals++
		}
	}
	if originals != 1 {
		t.Fatalf("%d sends were treated as original, want 1", originals)
	}
	if m, ev := p.counts(t, "race"); m != 1 || ev != 1 {
		t.Fatalf("messages=%d events=%d", m, ev)
	}
	// Interleave distinct concurrent sends too: still gapless.
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := p.s.App.Chat.Send(context.Background(), p.b.ID, p.conv, uuid.NewString(), "x"); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if last := p.gapless(t); last != 3+n {
		t.Fatalf("last_seq = %d, want %d", last, 3+n)
	}
}

// Matrix row (decorator form): publish dropped after commit. The sender
// still gets its ACK (commit happened); the recipient gets nothing live but
// the event is in Postgres and visible to watermarks and sync.
func TestDroppedPublishIsDurable(t *testing.T) {
	p := newPair(t)
	p.fp.Set(chat.Drop, 1)
	p.send(p.ca, "lost", "you will not see this live")
	ack, e := reply(t, p.ca, "lost", 2*time.Second)
	if e != nil {
		t.Fatalf("error: %+v", e)
	}
	noLiveEvent(t, p.cb, ack.Seq, 300*time.Millisecond)
	if m, ev := p.counts(t, "lost"); m != 1 || ev != 1 {
		t.Fatalf("messages=%d events=%d", m, ev)
	}
	if d := p.fp.Dropped(); len(d) != 1 || d[0].Seq != ack.Seq {
		t.Fatalf("dropped = %+v", d)
	}
	// Recovery hint: the next heartbeat reports the new last_seq.
	for {
		var wf protocol.WatermarkFrame
		p.cb.NextOf(protocol.TypeWatermarks, 2*time.Second).Decode(&wf)
		if got := flatten([]protocol.WatermarkFrame{wf})[p.conv]; got == ack.Seq {
			break
		}
	}
	if page := syncAfter(t, p.cb, p.conv, ack.Seq-1); len(page.Events) != 1 || page.Events[0].EventID != *ack.EventID {
		t.Fatalf("sync = %+v", page)
	}

	// A failing (erroring) publish behaves the same way and is counted.
	p.fp.Set(chat.Fail, 1)
	p.send(p.ca, "failed", "publish errors")
	if _, e := reply(t, p.ca, "failed", 2*time.Second); e != nil {
		t.Fatalf("publish error leaked to sender: %+v", e)
	}
	if m, ev := p.counts(t, "failed"); m != 1 || ev != 1 {
		t.Fatalf("messages=%d events=%d", m, ev)
	}
}

// Delayed publish: the ACK does not wait for live delivery.
func TestDelayedPublishDoesNotDelayAck(t *testing.T) {
	p := newPair(t)
	p.fp.SetDelay(500 * time.Millisecond)
	p.fp.Set(chat.Delay, 1)
	start := time.Now()
	p.send(p.ca, "slow", "eventually")
	ack, _ := reply(t, p.ca, "slow", 2*time.Second)
	if d := time.Since(start); d > 300*time.Millisecond {
		t.Fatalf("ack took %s", d)
	}
	ev := liveEvent(t, p.cb, ack.Seq, 2*time.Second)
	if time.Since(start) < 450*time.Millisecond || ev.EventID != *ack.EventID {
		t.Fatal("delayed event arrived too early or wrong")
	}
}
