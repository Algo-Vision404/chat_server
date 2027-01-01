package main

import (
	"context"
	"fmt"
	"time"

	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

// demoReceipts: alice sends; bob's client marks it delivered as soon as it
// arrives and read a moment later; alice sees delivered, then read. Then
// alice sends a burst of five and bob reads them all with one marker move:
// one receipt event, not five.
func demoReceipts() error {
	h, err := newHarness(nil)
	if err != nil {
		return err
	}
	defer h.Close()
	alice, err := h.signup("alice")
	if err != nil {
		return err
	}
	bob, err := h.signup("bob")
	if err != nil {
		return err
	}
	dm, _, err := testutil.DM(h.ctx, h.app.Chat, alice.id, bob.id)
	if err != nil {
		return err
	}

	seen := make(chan string, 16)
	alice.onEvent = func(ev protocol.Event) {
		switch ev.Type {
		case protocol.EventDelivered, protocol.EventRead:
			p := decode[protocol.ReceiptPayload](ev.Payload)
			h.logf("alice sees %-9s marker from %s: up to seq %d (event seq %d)", ev.Type, h.name(p.UserID), p.UpToSeq, ev.Seq)
			seen <- ev.Type
		}
	}
	first := true
	bob.onEvent = func(ev protocol.Event) {
		if ev.Type != protocol.EventMessage || ev.ActorID == nil || *ev.ActorID == bob.id || !first {
			return
		}
		first = false
		p := decode[protocol.MessagePayload](ev.Payload)
		h.logf("bob receives seq %d: %q", ev.Seq, p.Body)
		seq := ev.Seq
		// Callbacks must not block the event loop; send receipts async.
		go func() {
			ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
			defer cancel()
			if _, err := bob.c.MarkDelivered(ctx, dm.ID, seq); err != nil {
				h.logf("bob delivered marker failed: %v", err)
			}
			time.Sleep(time.Second)
			h.logf("bob opens the conversation")
			if _, err := bob.c.MarkRead(ctx, dm.ID, seq); err != nil {
				h.logf("bob read marker failed: %v", err)
			}
		}()
	}
	h.connect(alice)
	h.connect(bob)
	h.logf("alice and bob connected")

	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	ack, err := alice.c.Send(ctx, dm.ID, "lunch at noon?")
	if err != nil {
		return err
	}
	h.logf("alice's message acked as seq %d", ack.Seq)

	var order []string
	for len(order) < 2 {
		select {
		case typ := <-seen:
			order = append(order, typ)
		case <-time.After(5 * time.Second):
			return fmt.Errorf("receipts not seen (got %v)", order)
		}
	}
	if order[0] != protocol.EventDelivered || order[1] != protocol.EventRead {
		return fmt.Errorf("order = %v, want delivered then read", order)
	}

	// A burst: five messages, one read marker.
	var last int64
	for i := 1; i <= 5; i++ {
		a, err := alice.c.Send(ctx, dm.ID, fmt.Sprintf("agenda item %d", i))
		if err != nil {
			return err
		}
		last = a.Seq
	}
	h.logf("alice sends 5 more messages (up to seq %d)", last)
	if err := waitCursor(bob, dm.ID, last, 5*time.Second); err != nil {
		return err
	}
	r, err := bob.c.MarkRead(ctx, dm.ID, bob.c.Cursor(dm.ID))
	if err != nil {
		return err
	}
	select {
	case <-seen:
	case <-time.After(5 * time.Second):
		return fmt.Errorf("burst read marker not seen")
	}
	select {
	case typ := <-seen:
		return fmt.Errorf("extra %s event for a single read", typ)
	case <-time.After(500 * time.Millisecond):
	}
	h.logf("bob reads all five with one marker move: 1 receipt event (seq %d), not 5", r.Seq)

	sum, err := h.app.Chat.Receipts(h.ctx, alice.id, dm.ID, *ack.MessageID)
	if err != nil {
		return err
	}
	h.logf("receipt summary for the first message: delivered=%d read=%d", sum.DeliveredCount, sum.ReadCount)
	return nil
}
