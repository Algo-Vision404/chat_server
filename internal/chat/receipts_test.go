package chat_test

import (
	"chatserver/internal/testutil"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"chatserver/internal/chat"
	"chatserver/internal/protocol"
)

func receiptPayload(t *testing.T, ev protocol.Event) protocol.ReceiptPayload {
	t.Helper()
	var p protocol.ReceiptPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		t.Fatal(err)
	}
	return p
}

func lastEvent(t *testing.T, e *env, conv uuid.UUID) protocol.Event {
	t.Helper()
	page, err := e.svc.Sync(e.ctx, mustMember(t, e, conv), conv, 0, 500)
	if err != nil {
		t.Fatal(err)
	}
	return page.Events[len(page.Events)-1]
}

func mustMember(t *testing.T, e *env, conv uuid.UUID) uuid.UUID {
	t.Helper()
	ids, err := e.svc.ActiveMembers(e.ctx, conv)
	if err != nil || len(ids) == 0 {
		t.Fatalf("members: %v %v", ids, err)
	}
	return ids[0]
}

func TestReceiptsDuplicateAndMonotonic(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("alice"), e.user("bob")
	dm, _, err := testutil.DM(e.ctx, e.svc, a, b)
	if err != nil {
		t.Fatal(err)
	}
	m, err := e.svc.Send(e.ctx, a, dm.ID, "m1", "hi")
	if err != nil {
		t.Fatal(err)
	}

	r1, err := e.svc.Receipt(e.ctx, b, dm.ID, m.MessageID, chat.ReceiptDelivered)
	if err != nil || r1.Noop || r1.EventID == nil || r1.Seq != m.Seq+1 {
		t.Fatalf("delivered = %+v, %v", r1, err)
	}
	ev := lastEvent(t, e, dm.ID)
	p := receiptPayload(t, ev)
	if ev.Type != protocol.EventDelivered || p.UserID != b || p.MessageSeq != m.Seq || p.DeliveredCount != 1 || p.ReadCount != 0 {
		t.Fatalf("delivered event = %s %+v", ev.Type, p)
	}

	// Duplicate delivered: no event, no seq.
	if r, err := e.svc.Receipt(e.ctx, b, dm.ID, m.MessageID, chat.ReceiptDelivered); err != nil || !r.Noop || r.EventID != nil {
		t.Fatalf("duplicate delivered = %+v, %v", r, err)
	}
	r2, err := e.svc.Receipt(e.ctx, b, dm.ID, m.MessageID, chat.ReceiptRead)
	if err != nil || r2.Noop || r2.Seq != r1.Seq+1 {
		t.Fatalf("read = %+v, %v", r2, err)
	}
	if p := receiptPayload(t, lastEvent(t, e, dm.ID)); p.ReadCount != 1 || p.DeliveredCount != 1 {
		t.Fatalf("read payload = %+v", p)
	}
	// Read is never downgraded; repeated read is a no-op.
	for _, kind := range []string{chat.ReceiptDelivered, chat.ReceiptRead} {
		if r, err := e.svc.Receipt(e.ctx, b, dm.ID, m.MessageID, kind); err != nil || !r.Noop {
			t.Fatalf("%s after read = %+v, %v", kind, r, err)
		}
	}
	if n := e.count(`SELECT count(*) FROM events WHERE conversation_id = $1 AND type IN ('delivered','read')`, dm.ID); n != 2 {
		t.Fatalf("receipt events = %d, want 2", n)
	}
	e.assertGapless(dm.ID)
}

func TestReceiptsOutOfOrderReadImpliesDelivered(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("alice"), e.user("bob")
	dm, _, _ := testutil.DM(e.ctx, e.svc, a, b)
	m, err := e.svc.Send(e.ctx, a, dm.ID, "m1", "hi")
	if err != nil {
		t.Fatal(err)
	}
	// Read arrives first (e.g. the delivered receipt was lost or reordered).
	if r, err := e.svc.Receipt(e.ctx, b, dm.ID, m.MessageID, chat.ReceiptRead); err != nil || r.Noop {
		t.Fatalf("read = %+v, %v", r, err)
	}
	if r, err := e.svc.Receipt(e.ctx, b, dm.ID, m.MessageID, chat.ReceiptDelivered); err != nil || !r.Noop {
		t.Fatalf("late delivered = %+v, %v, want no-op", r, err)
	}
	sum, err := e.svc.Receipts(e.ctx, a, dm.ID, m.MessageID)
	if err != nil {
		t.Fatal(err)
	}
	if sum.DeliveredCount != 1 || sum.ReadCount != 1 || len(sum.Receipts) != 1 || sum.Receipts[0].DeliveredAt == nil {
		t.Fatalf("summary = %+v, want read implying delivered", sum)
	}
}

func TestReceiptsAuthorization(t *testing.T) {
	e := newEnv(t)
	a, b, x := e.user("alice"), e.user("bob"), e.user("mallory")
	dm, _, _ := testutil.DM(e.ctx, e.svc, a, b)
	m, _ := e.svc.Send(e.ctx, a, dm.ID, "m1", "hi")

	_, err := e.svc.Receipt(e.ctx, x, dm.ID, m.MessageID, chat.ReceiptRead)
	wantErr(t, err, chat.ErrNotAMember)
	_, err = e.svc.Receipts(e.ctx, x, dm.ID, m.MessageID)
	wantErr(t, err, chat.ErrNotAMember)
	// Own message.
	if _, err := e.svc.Receipt(e.ctx, a, dm.ID, m.MessageID, chat.ReceiptRead); err == nil {
		t.Fatal("receipt for own message accepted")
	}
	// Bad kind, unknown message, message from another conversation.
	if _, err := e.svc.Receipt(e.ctx, b, dm.ID, m.MessageID, "seen"); err == nil {
		t.Fatal("unknown kind accepted")
	}
	_, err = e.svc.Receipt(e.ctx, b, dm.ID, uuid.New(), chat.ReceiptRead)
	wantErr(t, err, chat.ErrMessageNotFound)
	g := e.group(a, b)
	_, err = e.svc.Receipt(e.ctx, b, g, m.MessageID, chat.ReceiptRead)
	wantErr(t, err, chat.ErrMessageNotFound)
	// A member who left can no longer send receipts.
	gm, _ := e.svc.Send(e.ctx, a, g, "g1", "hi group")
	if err := e.svc.RemoveMember(e.ctx, b, g, b); err != nil {
		t.Fatal(err)
	}
	_, err = e.svc.Receipt(e.ctx, b, g, gm.MessageID, chat.ReceiptRead)
	wantErr(t, err, chat.ErrNotAMember)
	e.assertGapless(dm.ID)
	e.assertGapless(g)
}

func TestReceiptsGroupAggregation(t *testing.T) {
	e := newEnv(t)
	a := e.user("alice")
	others := []uuid.UUID{e.user("bob"), e.user("carol"), e.user("dave")}
	g := e.group(a, others...)
	m, err := e.svc.Send(e.ctx, a, g, "m1", "hello all")
	if err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		user                uuid.UUID
		kind                string
		wantDelivered, read int
	}{
		{others[0], chat.ReceiptDelivered, 1, 0},
		{others[1], chat.ReceiptDelivered, 2, 0},
		{others[0], chat.ReceiptRead, 2, 1},
		{others[2], chat.ReceiptRead, 3, 2},
		{others[1], chat.ReceiptRead, 3, 3},
	}
	for i, s := range steps {
		if _, err := e.svc.Receipt(e.ctx, s.user, g, m.MessageID, s.kind); err != nil {
			t.Fatal(err)
		}
		p := receiptPayload(t, lastEvent(t, e, g))
		if p.DeliveredCount != s.wantDelivered || p.ReadCount != s.read || p.MessageSeq != m.Seq {
			t.Fatalf("step %d: payload = %+v, want delivered=%d read=%d", i, p, s.wantDelivered, s.read)
		}
	}
	sum, err := e.svc.Receipts(e.ctx, others[2], g, m.MessageID)
	if err != nil {
		t.Fatal(err)
	}
	if sum.DeliveredCount != 3 || sum.ReadCount != 3 || len(sum.Receipts) != 3 {
		t.Fatalf("summary = %+v", sum)
	}
	e.assertGapless(g)
}
