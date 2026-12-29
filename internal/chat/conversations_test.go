package chat_test

import (
	"sync"
	"testing"

	"github.com/google/uuid"

	"chatserver/internal/chat"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

func TestDMIsUniquePerPair(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("alice"), e.user("bob")

	c1, created, err := e.svc.CreateDM(e.ctx, a, b)
	if err != nil || !created {
		t.Fatalf("create = %v, %v", created, err)
	}
	// Only the creator is a member; bob is invited (a message request).
	if len(c1.Members) != 1 || len(c1.Invited) != 1 || c1.Invited[0].UserID != b || c1.Type != chat.TypeDM {
		t.Fatalf("dm = %+v", c1)
	}
	// Bob creating the DM back is his consent: same conversation, he joins.
	c2, created, err := e.svc.CreateDM(e.ctx, b, a)
	if err != nil || created || c2.ID != c1.ID {
		t.Fatalf("reverse create = %v created=%v err=%v, want same DM", c2.ID, created, err)
	}
	if len(c2.Members) != 2 || len(c2.Invited) != 0 {
		t.Fatalf("dm after reverse create = %+v", c2)
	}

	// Concurrent creation for a new pair still yields exactly one DM.
	c := e.user("carol")
	var wg sync.WaitGroup
	ids := make([]uuid.UUID, 10)
	for i := range ids {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			x, _, err := e.svc.CreateDM(e.ctx, a, c)
			if err != nil {
				t.Error(err)
			}
			ids[i] = x.ID
		}(i)
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatal("concurrent CreateDM produced different conversations")
		}
	}
	if n := e.count(`SELECT count(*) FROM conversations WHERE type = 'dm'`); n != 2 {
		t.Fatalf("dm count = %d, want 2", n)
	}
	if n := e.assertGapless(ids[0]); n != 1 {
		t.Fatalf("dm events = %d, want 1 member_join (carol is only invited)", n)
	}
	if n := e.count(`SELECT count(*) FROM invitations WHERE conversation_id = $1`, ids[0]); n != 1 {
		t.Fatalf("invitations = %d, want 1", n)
	}

	if _, _, err := e.svc.CreateDM(e.ctx, a, a); err == nil {
		t.Fatal("DM with self allowed")
	}
	if _, _, err := e.svc.CreateDM(e.ctx, a, uuid.New()); err == nil {
		t.Fatal("DM with unknown user allowed")
	}
	wantErr(t, e.svc.RemoveMember(e.ctx, a, c1.ID, a), chat.ErrCannotLeaveDM)
}

func TestGroupPermissionMatrix(t *testing.T) {
	e := newEnv(t)
	owner, admin, m1, m2, outsider := e.user("owner"), e.user("admin"), e.user("member1"), e.user("member2"), e.user("outsider")
	g := e.group(owner, admin, m1)
	if err := e.svc.SetRole(e.ctx, owner, g, admin, chat.RoleAdmin); err != nil {
		t.Fatal(err)
	}

	// Adding members.
	wantErr(t, e.svc.AddMember(e.ctx, outsider, g, m2, ""), chat.ErrNotAMember)
	wantErr(t, e.svc.AddMember(e.ctx, m1, g, m2, ""), chat.ErrForbidden)
	wantErr(t, e.svc.AddMember(e.ctx, admin, g, m2, chat.RoleAdmin), chat.ErrForbidden)
	if err := testutil.AddAndAccept(e.ctx, e.svc, admin, g, m2, ""); err != nil {
		t.Fatalf("admin add member: %v", err)
	}
	wantErr(t, e.svc.AddMember(e.ctx, admin, g, m2, ""), chat.ErrAlreadyMember)

	// Role changes: owner only.
	wantErr(t, e.svc.SetRole(e.ctx, admin, g, m1, chat.RoleAdmin), chat.ErrForbidden)
	wantErr(t, e.svc.SetRole(e.ctx, m1, g, m2, chat.RoleAdmin), chat.ErrForbidden)

	// Removing members.
	admin2 := e.user("admin2")
	if err := testutil.AddAndAccept(e.ctx, e.svc, owner, g, admin2, chat.RoleAdmin); err != nil {
		t.Fatalf("owner add admin: %v", err)
	}
	wantErr(t, e.svc.RemoveMember(e.ctx, admin, g, admin2), chat.ErrForbidden)
	wantErr(t, e.svc.RemoveMember(e.ctx, admin, g, owner), chat.ErrForbidden)
	wantErr(t, e.svc.RemoveMember(e.ctx, m1, g, m2), chat.ErrForbidden)
	if err := e.svc.RemoveMember(e.ctx, admin, g, m2); err != nil {
		t.Fatalf("admin remove member: %v", err)
	}
	if err := e.svc.RemoveMember(e.ctx, owner, g, admin2); err != nil {
		t.Fatalf("owner remove admin: %v", err)
	}
	// A removed member can be re-added.
	if err := testutil.AddAndAccept(e.ctx, e.svc, owner, g, m2, ""); err != nil {
		t.Fatalf("re-add: %v", err)
	}

	// Leaving.
	if err := e.svc.RemoveMember(e.ctx, m2, g, m2); err != nil {
		t.Fatalf("leave: %v", err)
	}
	wantErr(t, e.svc.AddMember(e.ctx, m2, g, outsider, ""), chat.ErrNotAMember)

	// The owner leaving hands ownership to the longest-standing admin.
	if err := e.svc.RemoveMember(e.ctx, owner, g, owner); err != nil {
		t.Fatalf("owner leave: %v", err)
	}
	c, err := e.svc.GetConversation(e.ctx, admin, g)
	if err != nil || c.Role != chat.RoleOwner {
		t.Fatalf("heir role = %q err=%v, want owner", c.Role, err)
	}

	// Ownership transfer via SetRole.
	if err := e.svc.SetRole(e.ctx, admin, g, m1, chat.RoleOwner); err != nil {
		t.Fatal(err)
	}
	if c, _ := e.svc.GetConversation(e.ctx, admin, g); c.Role != chat.RoleAdmin {
		t.Fatalf("previous owner role = %q, want admin", c.Role)
	}

	// Deleting: owner only; afterwards members get "gone".
	wantErr(t, e.svc.DeleteConversation(e.ctx, admin, g), chat.ErrForbidden)
	if err := e.svc.DeleteConversation(e.ctx, m1, g); err != nil {
		t.Fatal(err)
	}
	_, err = e.svc.Sync(e.ctx, admin, g, 0, 10)
	wantErr(t, err, chat.ErrGone)
	_, err = e.svc.Sync(e.ctx, m2, g, 0, 10) // left before deletion
	wantErr(t, err, chat.ErrNotAMember)
	if convs, _ := e.svc.ListConversations(e.ctx, admin); len(convs) != 0 {
		t.Fatalf("deleted conversation still listed: %+v", convs)
	}
	_, err = e.svc.Send(e.ctx, admin, g, "x", "hello")
	wantErr(t, err, chat.ErrGone)

	e.assertGapless(g)
}

func TestMembershipEventsAndRecipients(t *testing.T) {
	e := newEnv(t)
	owner, m := e.user("owner"), e.user("member")
	g := e.group(owner, m)
	before := len(e.pub.all())
	if err := e.svc.RemoveMember(e.ctx, owner, g, m); err != nil {
		t.Fatal(err)
	}
	ds := e.pub.all()[before:]
	if len(ds) != 1 || ds[0].Event.Type != protocol.EventMemberLeave {
		t.Fatalf("deliveries = %+v", ds)
	}
	// The removed member is told about their own removal.
	got := map[uuid.UUID]bool{}
	for _, r := range ds[0].Recipients {
		got[r] = true
	}
	if !got[owner] || !got[m] {
		t.Fatalf("recipients = %v, want owner and removed member", ds[0].Recipients)
	}
	page, err := e.svc.Sync(e.ctx, owner, g, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	types := []string{}
	for _, ev := range page.Events {
		types = append(types, ev.Type)
	}
	want := []string{"member_join", "member_join", "member_leave"}
	if len(types) != len(want) {
		t.Fatalf("event types = %v, want %v", types, want)
	}
	for i := range want {
		if types[i] != want[i] || page.Events[i].Seq != int64(i+1) {
			t.Fatalf("event %d = %s seq %d, want %s seq %d", i, types[i], page.Events[i].Seq, want[i], i+1)
		}
	}
}

func TestNonMembersRejected(t *testing.T) {
	e := newEnv(t)
	a, b, x := e.user("alice"), e.user("bob"), e.user("mallory")
	dm, _, err := e.svc.CreateDM(e.ctx, a, b)
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.svc.GetConversation(e.ctx, x, dm.ID)
	wantErr(t, err, chat.ErrNotAMember)
	_, err = e.svc.Sync(e.ctx, x, dm.ID, 0, 10)
	wantErr(t, err, chat.ErrNotAMember)
	_, err = e.svc.Send(e.ctx, x, dm.ID, "m1", "hi")
	wantErr(t, err, chat.ErrNotAMember)
	_, err = e.svc.Sync(e.ctx, x, uuid.New(), 0, 10)
	wantErr(t, err, chat.ErrNotAMember)
	wantErr(t, e.svc.AddMember(e.ctx, x, dm.ID, x, ""), chat.ErrNotAMember)
	if ok, _ := e.svc.IsMember(e.ctx, x, dm.ID); ok {
		t.Fatal("outsider reported as member")
	}
}
