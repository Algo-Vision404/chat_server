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

func receiptFor(msg uuid.UUID, typ string) func(protocol.Event) bool {
	return func(ev protocol.Event) bool {
		return ev.Type == typ && ev.MessageID != nil && *ev.MessageID == msg
	}
}

func TestReceiptsEndToEnd(t *testing.T) {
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
	waitEvent(t, bob, func(ev protocol.Event) bool { return ev.Seq == ack.Seq }, 2*time.Second)

	// Bob acknowledges delivery, then reads; alice sees both live, in order.
	if r, err := bob.c.Receipt(ctx, w.dm, msg, "delivered"); err != nil || r.Noop {
		t.Fatalf("delivered: %+v %v", r, err)
	}
	d := waitEvent(t, alice, receiptFor(msg, protocol.EventDelivered), 2*time.Second)
	if r, err := bob.c.Receipt(ctx, w.dm, msg, "read"); err != nil || r.Noop {
		t.Fatalf("read: %+v %v", r, err)
	}
	rd := waitEvent(t, alice, receiptFor(msg, protocol.EventRead), 2*time.Second)
	if rd.Seq != d.Seq+1 {
		t.Fatalf("delivered seq %d then read seq %d", d.Seq, rd.Seq)
	}
	var p protocol.ReceiptPayload
	_ = json.Unmarshal(rd.Payload, &p)
	if p.UserID != w.b.ID || p.ReadCount != 1 || p.MessageSeq != ack.Seq {
		t.Fatalf("read payload = %+v", p)
	}
	// Duplicate receipts are acknowledged as no-ops.
	if r, err := bob.c.Receipt(ctx, w.dm, msg, "read"); err != nil || !r.Noop {
		t.Fatalf("duplicate read: %+v %v", r, err)
	}

	// Alice goes offline; bob reads a second message; alice recovers the
	// receipt through sync on reconnect.
	ack2, err := alice.c.Send(ctx, w.dm, "second")
	if err != nil {
		t.Fatal(err)
	}
	alice.waitCursor(w.dm, ack2.Seq, 2*time.Second)
	alice.stop()
	r, err := bob.c.Receipt(ctx, w.dm, *ack2.MessageID, "read")
	if err != nil {
		t.Fatal(err)
	}
	alice2 := startClient(t, w.s.WSURL, w.a.Token, aliceStore, nil)
	ev := waitEvent(t, alice2, receiptFor(*ack2.MessageID, protocol.EventRead), 3*time.Second)
	if ev.Seq != r.Seq {
		t.Fatalf("recovered read seq %d, want %d", ev.Seq, r.Seq)
	}

	// REST summary for the sender.
	var sum struct {
		DeliveredCount int `json:"delivered_count"`
		ReadCount      int `json:"read_count"`
	}
	path := "/v1/conversations/" + w.dm.String() + "/messages/" + msg.String() + "/receipts"
	if code := w.s.Do("GET", path, w.a.Token, nil, &sum); code != 200 || sum.DeliveredCount != 1 || sum.ReadCount != 1 {
		t.Fatalf("GET receipts = %d %+v", code, sum)
	}
	x := w.s.Signup("mallory")
	if code := w.s.Do("GET", path, x.Token, nil, nil); code != 404 {
		t.Fatalf("non-member GET receipts = %d, want 404", code)
	}
	_, err = bob.c.Receipt(ctx, uuid.New(), msg, "read")
	if se, ok := err.(*client.ServerError); !ok || se.Code != protocol.ErrNotAMember {
		t.Fatalf("receipt in unknown conversation: %v", err)
	}
}
