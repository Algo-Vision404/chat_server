package chat_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	"chatserver/internal/chat"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

// view is a client-side projection built only from events, the way a
// client would render a conversation.
type view struct {
	body    map[uuid.UUID]string
	edited  map[uuid.UUID]bool
	deleted map[uuid.UUID]bool
	order   []uuid.UUID
}

func project(t *testing.T, events []protocol.Event) view {
	t.Helper()
	v := view{body: map[uuid.UUID]string{}, edited: map[uuid.UUID]bool{}, deleted: map[uuid.UUID]bool{}}
	for _, ev := range events {
		switch ev.Type {
		case protocol.EventMessage:
			var p protocol.MessagePayload
			_ = json.Unmarshal(ev.Payload, &p)
			v.order = append(v.order, *ev.MessageID)
			v.body[*ev.MessageID] = p.Body
			if p.Deleted {
				v.deleted[*ev.MessageID] = true
			}
		case protocol.EventEdit:
			var p protocol.EditPayload
			_ = json.Unmarshal(ev.Payload, &p)
			v.body[*ev.MessageID] = p.Body
			v.edited[*ev.MessageID] = true
		case protocol.EventDelete:
			v.deleted[*ev.MessageID] = true
			v.body[*ev.MessageID] = ""
		}
	}
	return v
}

func allEvents(t *testing.T, e *env, user, conv uuid.UUID) []protocol.Event {
	t.Helper()
	page, err := e.svc.Sync(e.ctx, user, conv, 0, 500)
	if err != nil {
		t.Fatal(err)
	}
	return page.Events
}

func TestEditAuthorizationAndNoop(t *testing.T) {
	e := newEnv(t)
	a, b, x := e.user("alice"), e.user("bob"), e.user("mallory")
	dm, _, _ := testutil.DM(e.ctx, e.svc, a, b)
	m, _ := e.svc.Send(e.ctx, a, dm.ID, "m1", "helo")

	_, err := e.svc.Edit(e.ctx, b, dm.ID, m.MessageID, "hacked")
	wantErr(t, err, chat.ErrForbidden)
	_, err = e.svc.Edit(e.ctx, x, dm.ID, m.MessageID, "hacked")
	wantErr(t, err, chat.ErrNotAMember)
	_, err = e.svc.Edit(e.ctx, a, dm.ID, uuid.New(), "x")
	wantErr(t, err, chat.ErrMessageNotFound)
	if _, err := e.svc.Edit(e.ctx, a, dm.ID, m.MessageID, "  "); err == nil {
		t.Fatal("empty edit accepted")
	}

	r, err := e.svc.Edit(e.ctx, a, dm.ID, m.MessageID, "hello")
	if err != nil || r.Noop || r.Seq != m.Seq+1 {
		t.Fatalf("edit = %+v, %v", r, err)
	}
	if r, err := e.svc.Edit(e.ctx, a, dm.ID, m.MessageID, "hello"); err != nil || !r.Noop {
		t.Fatalf("same-body edit = %+v, %v, want no-op", r, err)
	}
	var edited bool
	_ = e.pool.QueryRow(e.ctx, `SELECT edited_at IS NOT NULL FROM messages WHERE id = $1`, m.MessageID).Scan(&edited)
	if !edited {
		t.Fatal("edited_at not set")
	}
	if v := project(t, allEvents(t, e, b, dm.ID)); v.body[m.MessageID] != "hello" || !v.edited[m.MessageID] {
		t.Fatalf("projection = %+v", v)
	}
	e.assertGapless(dm.ID)
}

func TestDeleteAuthorizationAndEditAfterDelete(t *testing.T) {
	e := newEnv(t)
	owner, admin, m1, m2 := e.user("owner"), e.user("admin"), e.user("member1"), e.user("member2")
	g := e.group(owner, admin, m1, m2)
	if err := e.svc.SetRole(e.ctx, owner, g, admin, chat.RoleAdmin); err != nil {
		t.Fatal(err)
	}
	msg1, _ := e.svc.Send(e.ctx, m1, g, "a", "from member1")
	msg2, _ := e.svc.Send(e.ctx, m1, g, "b", "also from member1")
	msg3, _ := e.svc.Send(e.ctx, m2, g, "c", "from member2")

	// A plain member cannot delete someone else's message.
	_, err := e.svc.Delete(e.ctx, m2, g, msg1.MessageID)
	wantErr(t, err, chat.ErrForbidden)
	// The author can.
	if r, err := e.svc.Delete(e.ctx, m1, g, msg1.MessageID); err != nil || r.Noop {
		t.Fatalf("author delete = %+v, %v", r, err)
	}
	// Admins and owners moderate any message.
	if _, err := e.svc.Delete(e.ctx, admin, g, msg2.MessageID); err != nil {
		t.Fatalf("admin delete: %v", err)
	}
	if _, err := e.svc.Delete(e.ctx, owner, g, msg3.MessageID); err != nil {
		t.Fatalf("owner delete: %v", err)
	}
	// Deleting again is a no-op; editing a deleted message is rejected.
	if r, err := e.svc.Delete(e.ctx, m1, g, msg1.MessageID); err != nil || !r.Noop {
		t.Fatalf("second delete = %+v, %v", r, err)
	}
	_, err = e.svc.Edit(e.ctx, m1, g, msg1.MessageID, "resurrect")
	wantErr(t, err, chat.ErrMessageDeleted)

	var deletedBy uuid.UUID
	_ = e.pool.QueryRow(e.ctx, `SELECT deleted_by FROM messages WHERE id = $1`, msg2.MessageID).Scan(&deletedBy)
	if deletedBy != admin {
		t.Fatalf("deleted_by = %s, want admin", deletedBy)
	}
	e.assertGapless(g)

	// In a DM nobody moderates: the other participant cannot delete.
	a, b := e.user("alice"), e.user("bob")
	dm, _, _ := testutil.DM(e.ctx, e.svc, a, b)
	dmMsg, _ := e.svc.Send(e.ctx, a, dm.ID, "d", "dm")
	_, err = e.svc.Delete(e.ctx, b, dm.ID, dmMsg.MessageID)
	wantErr(t, err, chat.ErrForbidden)
}

func TestDeletedContentIsTombstonedInSync(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("alice"), e.user("bob")
	dm, _, _ := testutil.DM(e.ctx, e.svc, a, b)
	m, _ := e.svc.Send(e.ctx, a, dm.ID, "m1", "secret v1")
	if _, err := e.svc.Edit(e.ctx, a, dm.ID, m.MessageID, "secret v2"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.Delete(e.ctx, a, dm.ID, m.MessageID); err != nil {
		t.Fatal(err)
	}
	events := allEvents(t, e, b, dm.ID)
	raw, _ := json.Marshal(events)
	if strings.Contains(string(raw), "secret") {
		t.Fatalf("deleted content leaked through sync: %s", raw)
	}
	// The sequence is unchanged: message, edit and delete events are all
	// still there; only the content is withheld.
	var types []string
	for _, ev := range events[2:] {
		types = append(types, ev.Type)
	}
	if strings.Join(types, ",") != "message,edit,delete" {
		t.Fatalf("types = %v", types)
	}
	var mp protocol.MessagePayload
	_ = json.Unmarshal(events[2].Payload, &mp)
	if !mp.Deleted || mp.SenderID != a || mp.ClientMsgID != "m1" {
		t.Fatalf("tombstone = %+v", mp)
	}
	// The original is preserved in the database.
	var body string
	_ = e.pool.QueryRow(e.ctx, `SELECT body FROM messages WHERE id = $1`, m.MessageID).Scan(&body)
	if body != "secret v2" {
		t.Fatalf("stored body = %q, want the last edit preserved", body)
	}
	e.assertGapless(dm.ID)
}

// Replaying the full history through sync gives the same final state as
// following it live, at any page size.
func TestReplayThroughSyncMatchesLive(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("alice"), e.user("bob")
	dm, _, _ := testutil.DM(e.ctx, e.svc, a, b)
	var ids []uuid.UUID
	for i := 0; i < 6; i++ {
		r, err := e.svc.Send(e.ctx, a, dm.ID, uuid.NewString(), "msg")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, r.MessageID)
	}
	_, _ = e.svc.Edit(e.ctx, a, dm.ID, ids[1], "edited once")
	_, _ = e.svc.Edit(e.ctx, a, dm.ID, ids[1], "edited twice")
	_, _ = e.svc.Delete(e.ctx, a, dm.ID, ids[2])
	_, _ = e.svc.Edit(e.ctx, a, dm.ID, ids[3], "edited then deleted")
	_, _ = e.svc.Delete(e.ctx, a, dm.ID, ids[3])

	// "Live" view: the events as they were published at commit time.
	var live []protocol.Event
	for _, d := range e.pub.all() {
		if d.Event.ConversationID == dm.ID {
			live = append(live, d.Event)
		}
	}
	want := project(t, live)

	for _, pageSize := range []int{1, 3, 500} {
		var got []protocol.Event
		var after int64
		for {
			page, err := e.svc.Sync(e.ctx, b, dm.ID, after, pageSize)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, page.Events...)
			if len(page.Events) > 0 {
				after = page.Events[len(page.Events)-1].Seq
			}
			if !page.HasMore {
				break
			}
		}
		if len(got) != len(live) {
			t.Fatalf("page %d: %d events, live %d", pageSize, len(got), len(live))
		}
		v := project(t, got)
		for _, id := range ids {
			if v.body[id] != want.body[id] || v.deleted[id] != want.deleted[id] || v.edited[id] != want.edited[id] {
				t.Fatalf("page %d: message %s sync=(%q del=%v ed=%v) live=(%q del=%v ed=%v)", pageSize, id,
					v.body[id], v.deleted[id], v.edited[id], want.body[id], want.deleted[id], want.edited[id])
			}
		}
	}
	if !want.deleted[ids[2]] || want.body[ids[1]] != "edited twice" || !want.deleted[ids[3]] {
		t.Fatalf("live projection wrong: %+v", want)
	}
}
