package chat_test

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"chatserver/internal/chat"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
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
	ids, err := e.svc.ActiveMembers(e.ctx, conv)
	if err != nil || len(ids) == 0 {
		t.Fatalf("members: %v %v", ids, err)
	}
	page, err := e.svc.Sync(e.ctx, ids[0], conv, 0, 500)
	if err != nil {
		t.Fatal(err)
	}
	return page.Events[len(page.Events)-1]
}

func (e *env) markers(conv, user uuid.UUID) (delivered, read int64) {
	e.t.Helper()
	if err := e.pool.QueryRow(e.ctx, `SELECT delivered_seq, read_seq FROM members WHERE conversation_id = $1 AND user_id = $2`,
		conv, user).Scan(&delivered, &read); err != nil {
		e.t.Fatal(err)
	}
	return
}

func (e *env) receipt(user, conv uuid.UUID, kind string, upTo int64) chat.MutationResult {
	e.t.Helper()
	r, err := e.svc.Receipt(e.ctx, user, conv, kind, upTo, uuid.Nil)
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

func TestReceiptMarkersAdvanceOnlyForward(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("alice"), e.user("bob")
	dm, _, err := testutil.DM(e.ctx, e.svc, a, b) // seq 1-2: joins
	if err != nil {
		t.Fatal(err)
	}
	var seqs []int64
	for i := 0; i < 3; i++ {
		m, err := e.svc.Send(e.ctx, a, dm.ID, uuid.NewString(), "hi")
		if err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, m.Seq) // 3, 4, 5
	}

	r := e.receipt(b, dm.ID, chat.ReceiptDelivered, seqs[2])
	if r.Noop || r.Seq != 6 {
		t.Fatalf("delivered = %+v", r)
	}
	ev := lastEvent(t, e, dm.ID)
	if p := receiptPayload(t, ev); ev.Type != protocol.EventDelivered || p.UserID != b || p.UpToSeq != seqs[2] {
		t.Fatalf("event = %s %+v", ev.Type, p)
	}
	if r := e.receipt(b, dm.ID, chat.ReceiptDelivered, seqs[2]); !r.Noop {
		t.Fatal("repeated delivered was not a no-op")
	}
	if r := e.receipt(b, dm.ID, chat.ReceiptDelivered, seqs[0]); !r.Noop {
		t.Fatal("delivered marker moved backwards")
	}

	// Read is tracked separately and implies delivered.
	if r := e.receipt(b, dm.ID, chat.ReceiptRead, seqs[1]); r.Noop {
		t.Fatal("read up to seq 4 was a no-op")
	}
	if d, rd := e.markers(dm.ID, b); d != seqs[2] || rd != seqs[1] {
		t.Fatalf("markers delivered=%d read=%d, want %d and %d", d, rd, seqs[2], seqs[1])
	}
	if r := e.receipt(b, dm.ID, chat.ReceiptRead, seqs[0]); !r.Noop {
		t.Fatal("read marker moved backwards")
	}

	// "Read up to the newest event" is clamped to the newest message from
	// someone else, so it cannot feed on its own receipt events.
	last := e.assertGapless(dm.ID)
	if r := e.receipt(b, dm.ID, chat.ReceiptRead, last); r.Noop {
		t.Fatal("read up to latest was a no-op")
	}
	if p := receiptPayload(t, lastEvent(t, e, dm.ID)); p.UpToSeq != seqs[2] {
		t.Fatalf("read clamped to %d, want last message seq %d", p.UpToSeq, seqs[2])
	}
	for i := 0; i < 3; i++ {
		if r := e.receipt(b, dm.ID, chat.ReceiptRead, e.assertGapless(dm.ID)); !r.Noop {
			t.Fatalf("read up to latest produced another event (round %d)", i)
		}
	}
	// Delivered after read changes nothing: read already implied it.
	if r := e.receipt(b, dm.ID, chat.ReceiptDelivered, seqs[2]); !r.Noop {
		t.Fatal("delivered after read was not a no-op")
	}
	e.assertGapless(dm.ID)
}

func TestReceiptMarkersIgnoreOwnMessages(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("alice"), e.user("bob")
	dm, _, _ := testutil.DM(e.ctx, e.svc, a, b)
	// Only own messages: nothing to mark.
	own, _ := e.svc.Send(e.ctx, b, dm.ID, "b1", "mine")
	if r := e.receipt(b, dm.ID, chat.ReceiptRead, own.Seq); !r.Noop {
		t.Fatal("reading only your own messages produced an event")
	}
	fromA, _ := e.svc.Send(e.ctx, a, dm.ID, "a1", "theirs")
	mine, _ := e.svc.Send(e.ctx, b, dm.ID, "b2", "mine again")
	e.receipt(b, dm.ID, chat.ReceiptRead, mine.Seq)
	if _, rd := e.markers(dm.ID, b); rd != fromA.Seq {
		t.Fatalf("read marker = %d, want %d (alice's message, not bob's own)", rd, fromA.Seq)
	}
	// After sending, bob's own message never makes his marker stale.
	if r := e.receipt(b, dm.ID, chat.ReceiptRead, mine.Seq); !r.Noop {
		t.Fatal("own message advanced the read marker")
	}
}

// The point of markers: receipt traffic per read is O(1), not O(messages).
func TestReceiptOneEventPerAdvanceInGroups(t *testing.T) {
	e := newEnv(t)
	owner := e.user("owner")
	var members []uuid.UUID
	for i := 0; i < 9; i++ {
		members = append(members, e.user("member"+string(rune('a'+i))))
	}
	g := e.group(owner, members...)
	var first chat.SendResult
	for i := 0; i < 20; i++ {
		r, err := e.svc.Send(e.ctx, owner, g, uuid.NewString(), "update")
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = r
		}
	}
	before := e.count(`SELECT count(*) FROM events WHERE conversation_id = $1`, g)
	for _, m := range members {
		e.receipt(m, g, chat.ReceiptRead, e.assertGapless(g))
	}
	added := e.count(`SELECT count(*) FROM events WHERE conversation_id = $1`, g) - before
	if added != len(members) {
		t.Fatalf("%d readers x 20 messages produced %d events, want %d (one per reader)", len(members), added, len(members))
	}

	sum, err := e.svc.Receipts(e.ctx, owner, g, first.MessageID)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ReadCount != 9 || sum.DeliveredCount != 9 || len(sum.Receipts) != 9 {
		t.Fatalf("summary = %+v", sum)
	}
	for _, u := range sum.Receipts {
		if u.UserID == owner {
			t.Fatal("sender listed in their own message's receipts")
		}
	}
	c, err := e.svc.GetConversation(e.ctx, owner, g)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range c.Members {
		if m.UserID != owner && (m.ReadSeq == 0 || m.DeliveredSeq != m.ReadSeq) {
			t.Fatalf("member markers in conversation response = %+v", m)
		}
	}
	e.assertGapless(g)
}

func TestReceiptByMessageIDAndAuthorization(t *testing.T) {
	e := newEnv(t)
	a, b, x := e.user("alice"), e.user("bob"), e.user("mallory")
	dm, _, _ := testutil.DM(e.ctx, e.svc, a, b)
	m1, _ := e.svc.Send(e.ctx, a, dm.ID, "m1", "one")
	m2, _ := e.svc.Send(e.ctx, a, dm.ID, "m2", "two")

	// message_id form (older clients): marks up to that message.
	r, err := e.svc.Receipt(e.ctx, b, dm.ID, chat.ReceiptRead, 0, m1.MessageID)
	if err != nil || r.Noop {
		t.Fatalf("read by message id = %+v, %v", r, err)
	}
	sum, _ := e.svc.Receipts(e.ctx, a, dm.ID, m1.MessageID)
	sum2, _ := e.svc.Receipts(e.ctx, a, dm.ID, m2.MessageID)
	if sum.ReadCount != 1 || sum2.ReadCount != 0 {
		t.Fatalf("m1 read=%d m2 read=%d, want 1 and 0", sum.ReadCount, sum2.ReadCount)
	}

	_, err = e.svc.Receipt(e.ctx, x, dm.ID, chat.ReceiptRead, m2.Seq, uuid.Nil)
	wantErr(t, err, chat.ErrNotAMember)
	_, err = e.svc.Receipts(e.ctx, x, dm.ID, m1.MessageID)
	wantErr(t, err, chat.ErrNotAMember)
	_, err = e.svc.Receipt(e.ctx, b, dm.ID, chat.ReceiptRead, 0, uuid.New())
	wantErr(t, err, chat.ErrMessageNotFound)
	if _, err := e.svc.Receipt(e.ctx, b, dm.ID, "seen", m2.Seq, uuid.Nil); err == nil {
		t.Fatal("unknown kind accepted")
	}
	if _, err := e.svc.Receipt(e.ctx, b, dm.ID, chat.ReceiptRead, 0, uuid.Nil); err == nil {
		t.Fatal("receipt without a target accepted")
	}
	g := e.group(a, b)
	_, err = e.svc.Receipt(e.ctx, b, g, chat.ReceiptRead, 0, m1.MessageID)
	wantErr(t, err, chat.ErrMessageNotFound)
	gm, _ := e.svc.Send(e.ctx, a, g, "g1", "hi group")
	if err := e.svc.RemoveMember(e.ctx, b, g, b); err != nil {
		t.Fatal(err)
	}
	_, err = e.svc.Receipt(e.ctx, b, g, chat.ReceiptRead, gm.Seq, uuid.Nil)
	wantErr(t, err, chat.ErrNotAMember)
	e.assertGapless(dm.ID)
	e.assertGapless(g)
}
