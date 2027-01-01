package client_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/client"
	"chatserver/internal/protocol"
)

func waitEvent(t *testing.T, tc *tclient, match func(protocol.Event) bool, timeout time.Duration) protocol.Event {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case ev := <-tc.evCh:
			if match(ev) {
				return ev
			}
		case <-deadline:
			t.Fatal("timed out waiting for event")
		}
	}
}

// marker matches a delivered/read event for user reaching at least upTo.
func marker(typ string, user uuid.UUID, upTo int64) func(protocol.Event) bool {
	return func(ev protocol.Event) bool {
		if ev.Type != typ {
			return false
		}
		var p protocol.ReceiptPayload
		_ = json.Unmarshal(ev.Payload, &p)
		return p.UserID == user && p.UpToSeq >= upTo
	}
}

func TestReceiptMarkersEndToEnd(t *testing.T) {
	w := newWorld(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	aliceStore := client.NewMemoryStore()
	alice := startClient(t, w.s.WSURL, w.a.Token, aliceStore, nil)
	bob := startClient(t, w.s.WSURL, w.b.Token, nil, nil)
	alice.waitCursor(w.dm, 2, 3*time.Second)
	bob.waitCursor(w.dm, 2, 3*time.Second)

	ack, err := alice.c.Send(ctx, w.dm, "did you get this?")
	if err != nil {
		t.Fatal(err)
	}
	msg := *ack.MessageID
	bob.waitCursor(w.dm, ack.Seq, 2*time.Second)

	// Bob marks delivered, then read; alice sees both live, in order.
	if r, err := bob.c.MarkDelivered(ctx, w.dm, bob.c.Cursor(w.dm)); err != nil || r.Noop {
		t.Fatalf("delivered: %+v %v", r, err)
	}
	d := waitEvent(t, alice, marker(protocol.EventDelivered, w.b.ID, ack.Seq), 2*time.Second)
	if r, err := bob.c.MarkRead(ctx, w.dm, bob.c.Cursor(w.dm)); err != nil || r.Noop {
		t.Fatalf("read: %+v %v", r, err)
	}
	rd := waitEvent(t, alice, marker(protocol.EventRead, w.b.ID, ack.Seq), 2*time.Second)
	if rd.Seq != d.Seq+1 {
		t.Fatalf("delivered seq %d then read seq %d", d.Seq, rd.Seq)
	}
	// Marking read up to the newest event (bob's own receipt) is a no-op:
	// no receipt feeds on another.
	bob.waitCursor(w.dm, rd.Seq, 2*time.Second)
	if r, err := bob.c.MarkRead(ctx, w.dm, bob.c.Cursor(w.dm)); err != nil || !r.Noop {
		t.Fatalf("read up to own receipt: %+v %v", r, err)
	}

	// Alice goes offline; bob reads a burst of three with one marker move;
	// alice recovers that single event through sync on reconnect.
	var last int64
	for i := 0; i < 3; i++ {
		a, err := alice.c.Send(ctx, w.dm, "burst")
		if err != nil {
			t.Fatal(err)
		}
		last = a.Seq
	}
	alice.waitCursor(w.dm, last, 2*time.Second)
	alice.stop()
	bob.waitCursor(w.dm, last, 2*time.Second)
	r, err := bob.c.MarkRead(ctx, w.dm, bob.c.Cursor(w.dm))
	if err != nil || r.Noop {
		t.Fatalf("burst read: %+v %v", r, err)
	}
	alice2 := startClient(t, w.s.WSURL, w.a.Token, aliceStore, nil)
	ev := waitEvent(t, alice2, marker(protocol.EventRead, w.b.ID, last), 3*time.Second)
	if ev.Seq != r.Seq {
		t.Fatalf("recovered read seq %d, want %d", ev.Seq, r.Seq)
	}
	alice2.waitCursor(w.dm, r.Seq, 2*time.Second)
	if got := alice2.seqs(w.dm); len(got) != 1 || got[0] != r.Seq {
		t.Fatalf("alice applied %v after reconnect, want only the single read event %d", got, r.Seq)
	}

	// REST summary for the sender, and the markers on the conversation.
	var sum struct {
		DeliveredCount int `json:"delivered_count"`
		ReadCount      int `json:"read_count"`
	}
	path := "/v1/conversations/" + w.dm.String() + "/messages/" + msg.String() + "/receipts"
	if code := w.s.Do("GET", path, w.a.Token, nil, &sum); code != 200 || sum.DeliveredCount != 1 || sum.ReadCount != 1 {
		t.Fatalf("GET receipts = %d %+v", code, sum)
	}
	var conv struct {
		Members []struct {
			UserID  uuid.UUID `json:"user_id"`
			ReadSeq int64     `json:"read_seq"`
		} `json:"members"`
	}
	w.s.Do("GET", "/v1/conversations/"+w.dm.String(), w.a.Token, nil, &conv)
	for _, m := range conv.Members {
		if m.UserID == w.b.ID && m.ReadSeq != last {
			t.Fatalf("bob's read_seq in conversation = %d, want %d", m.ReadSeq, last)
		}
	}
	x := w.s.Signup("mallory")
	if code := w.s.Do("GET", path, x.Token, nil, nil); code != 404 {
		t.Fatalf("non-member GET receipts = %d, want 404", code)
	}
	_, err = bob.c.MarkRead(ctx, uuid.New(), 5)
	if se, ok := err.(*client.ServerError); !ok || se.Code != protocol.ErrNotAMember {
		t.Fatalf("receipt in unknown conversation: %v", err)
	}
}
