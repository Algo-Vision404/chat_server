package main

import (
	"chatserver/internal/testutil"
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/protocol"
)

// timeline is a client-side rendering built only from applied events.
type timeline struct {
	mu    sync.Mutex
	order []uuid.UUID
	body  map[uuid.UUID]string
	state map[uuid.UUID]string // "", "edited", "deleted"
}

func newTimeline() *timeline {
	return &timeline{body: map[uuid.UUID]string{}, state: map[uuid.UUID]string{}}
}

func (t *timeline) apply(ev protocol.Event) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch ev.Type {
	case protocol.EventMessage:
		p := decode[protocol.MessagePayload](ev.Payload)
		t.order = append(t.order, *ev.MessageID)
		t.body[*ev.MessageID] = p.Body
		if p.Deleted {
			t.state[*ev.MessageID] = "deleted"
		}
	case protocol.EventEdit:
		p := decode[protocol.EditPayload](ev.Payload)
		t.body[*ev.MessageID] = p.Body
		if t.state[*ev.MessageID] != "deleted" {
			t.state[*ev.MessageID] = "edited"
		}
	case protocol.EventDelete:
		t.body[*ev.MessageID] = ""
		t.state[*ev.MessageID] = "deleted"
	}
}

func (t *timeline) render() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, 0, len(t.order))
	for _, id := range t.order {
		switch t.state[id] {
		case "deleted":
			out = append(out, "[message deleted]")
		case "edited":
			out = append(out, t.body[id]+" (edited)")
		default:
			out = append(out, t.body[id])
		}
	}
	return out
}

func demoEdits() error {
	h, err := newHarness(nil)
	if err != nil {
		return err
	}
	defer h.Close()
	alice, _ := h.signup("alice")
	bob, _ := h.signup("bob")
	carol, _ := h.signup("carol")
	g, err := testutil.Group(h.ctx, h.app.Chat, alice.id, "plans", []uuid.UUID{bob.id, carol.id})
	if err != nil {
		return err
	}

	bobView, carolView := newTimeline(), newTimeline()
	bobLive := make(chan protocol.Event, 64)
	bob.onEvent = func(ev protocol.Event) {
		bobView.apply(ev)
		if ev.Type == protocol.EventEdit || ev.Type == protocol.EventDelete {
			bobLive <- ev
		}
	}
	carol.onEvent = carolView.apply
	h.connect(alice)
	h.connect(bob)
	h.connect(carol)
	h.logf("alice, bob and carol connected to group %q", *g.Title)

	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	send := func(body string) (uuid.UUID, error) {
		ack, err := alice.c.Send(ctx, g.ID, body)
		if err != nil {
			return uuid.Nil, err
		}
		h.logf("alice sends seq %d: %q", ack.Seq, body)
		return *ack.MessageID, nil
	}
	m1, err := send("meet at 6")
	if err != nil {
		return err
	}
	m2, err := send("bring snacks")
	if err != nil {
		return err
	}
	m3, err := send("my password is hunter2")
	if err != nil {
		return err
	}
	if err := waitCursor(carol, g.ID, alice.c.Cursor(g.ID), 3*time.Second); err != nil {
		return err
	}

	carol.disconnect()
	h.logf("carol goes offline at seq %d", carol.c.Cursor(g.ID))

	if _, err := alice.c.Edit(ctx, g.ID, m1, "meet at 7"); err != nil {
		return err
	}
	h.logf("alice edits message 1")
	if _, err := alice.c.Delete(ctx, g.ID, m3); err != nil {
		return err
	}
	h.logf("alice deletes message 3")
	if _, err := bob.c.Edit(ctx, g.ID, m2, "hijack"); err == nil {
		return fmt.Errorf("bob edited alice's message")
	} else {
		h.logf("bob tries to edit alice's message -> %v", err)
	}
	for i := 0; i < 2; i++ {
		select {
		case ev := <-bobLive:
			h.logf("bob receives %s live (seq %d)", ev.Type, ev.Seq)
		case <-time.After(3 * time.Second):
			return fmt.Errorf("bob did not receive edit/delete live")
		}
	}

	h.connect(carol)
	if err := waitCursor(carol, g.ID, alice.c.Cursor(g.ID), 3*time.Second); err != nil {
		return err
	}
	h.logf("carol reconnects and syncs to seq %d", carol.c.Cursor(g.ID))

	b, c := bobView.render(), carolView.render()
	h.logf("bob   (live): %s", strings.Join(b, " | "))
	h.logf("carol (sync): %s", strings.Join(c, " | "))
	if strings.Join(b, "|") != strings.Join(c, "|") {
		return fmt.Errorf("views differ")
	}
	for _, line := range c {
		if strings.Contains(line, "hunter2") {
			return fmt.Errorf("deleted content visible after sync")
		}
	}
	h.logf("views match; deleted content not present")
	return nil
}
