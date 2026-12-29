package main

import (
	"chatserver/internal/testutil"
	"context"
	"fmt"
	"time"

	"chatserver/internal/protocol"
)

// demoReceipts: alice sends; bob's client acknowledges delivery as soon as
// the message arrives and marks it read a moment later; alice sees
// delivered, then read.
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

	seen := make(chan string, 8)
	alice.onEvent = func(ev protocol.Event) {
		switch ev.Type {
		case protocol.EventDelivered, protocol.EventRead:
			p := decode[protocol.ReceiptPayload](ev.Payload)
			h.logf("alice sees %-9s from %s for message seq %d (seq %d; delivered=%d read=%d)",
				ev.Type, h.name(p.UserID), p.MessageSeq, ev.Seq, p.DeliveredCount, p.ReadCount)
			seen <- ev.Type
		}
	}
	bob.onEvent = func(ev protocol.Event) {
		if ev.Type != protocol.EventMessage || ev.ActorID == nil || *ev.ActorID == bob.id {
			return
		}
		p := decode[protocol.MessagePayload](ev.Payload)
		h.logf("bob receives seq %d: %q", ev.Seq, p.Body)
		msg := *ev.MessageID
		// Callbacks must not block the event loop; send receipts async.
		go func() {
			ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
			defer cancel()
			if _, err := bob.c.Receipt(ctx, dm.ID, msg, "delivered"); err != nil {
				h.logf("bob delivered receipt failed: %v", err)
			}
			time.Sleep(time.Second)
			h.logf("bob opens the conversation")
			if _, err := bob.c.Receipt(ctx, dm.ID, msg, "read"); err != nil {
				h.logf("bob read receipt failed: %v", err)
			}
		}()
	}
	h.connect(alice)
	h.connect(bob)
	h.logf("alice and bob connected")

	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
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
	sum, err := h.app.Chat.Receipts(h.ctx, alice.id, dm.ID, *ack.MessageID)
	if err != nil {
		return err
	}
	h.logf("receipt summary: delivered=%d read=%d", sum.DeliveredCount, sum.ReadCount)
	return nil
}
