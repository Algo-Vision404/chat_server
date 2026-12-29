package chat_test

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/google/uuid"

	"chatserver/internal/chat"
	"chatserver/internal/protocol"
)

func (e *env) coMembers(u uuid.UUID) []uuid.UUID {
	e.t.Helper()
	ids, err := e.svc.CoMembers(e.ctx, u)
	if err != nil {
		e.t.Fatal(err)
	}
	return ids
}

func (e *env) invitations(u uuid.UUID) []protocol.Invitation {
	e.t.Helper()
	list, err := e.svc.ListInvitations(e.ctx, u)
	if err != nil {
		e.t.Fatal(err)
	}
	return list
}

// Being added to a group needs the invitee's consent: until they accept
// they are not a member, receive nothing, and are not in anyone's presence
// audience (and nobody is in theirs).
func TestGroupInvitationRequiresConsent(t *testing.T) {
	e := newEnv(t)
	owner, b := e.user("owner"), e.user("bob")
	g, err := e.svc.CreateGroup(e.ctx, owner, "team", []uuid.UUID{b})
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Members) != 1 || len(g.Invited) != 1 || g.Invited[0].UserID != b || g.Invited[0].InvitedBy != owner {
		t.Fatalf("group = %+v", g)
	}
	_, _ = e.svc.Send(e.ctx, owner, g.ID, "before", "sent before bob joined")

	// Not a member yet.
	_, err = e.svc.Sync(e.ctx, b, g.ID, 0, 10)
	wantErr(t, err, chat.ErrNotAMember)
	if wms, _ := e.svc.Watermarks(e.ctx, b); len(wms) != 0 {
		t.Fatalf("invitee has watermarks: %+v", wms)
	}
	if ids := e.coMembers(owner); len(ids) != 0 {
		t.Fatalf("invitee in presence audience: %v", ids)
	}
	if ids := e.coMembers(b); len(ids) != 0 {
		t.Fatalf("invitee sees presence of %v", ids)
	}
	_, err = e.svc.Send(e.ctx, b, g.ID, "x", "hi")
	wantErr(t, err, chat.ErrNotAMember)

	// The invitee is told, live and durably.
	inv := e.invitations(b)
	if len(inv) != 1 || inv[0].ConversationID != g.ID || inv[0].InvitedBy != owner || inv[0].InvitedByUsername != "owner" ||
		inv[0].Title == nil || *inv[0].Title != "team" || inv[0].ConversationType != chat.TypeGroup {
		t.Fatalf("invitations = %+v", inv)
	}
	if e.notes.count(b) != 1 {
		t.Fatalf("notifications to invitee = %d", e.notes.count(b))
	}
	var frame protocol.Invitation
	_ = json.Unmarshal(e.notes.sent[b][0], &frame)
	if frame.Type != protocol.TypeInvitation || frame.ConversationID != g.ID {
		t.Fatalf("notification = %+v", frame)
	}

	// Decline: gone, and accepting afterwards fails.
	if err := e.svc.DeclineInvitation(e.ctx, b, g.ID); err != nil {
		t.Fatal(err)
	}
	if len(e.invitations(b)) != 0 {
		t.Fatal("invitation survived decline")
	}
	_, err = e.svc.AcceptInvitation(e.ctx, b, g.ID)
	wantErr(t, err, chat.ErrInvitationNotFound)

	// Re-invite and accept: a normal member_join, full history visible.
	if err := e.svc.AddMember(e.ctx, owner, g.ID, b, ""); err != nil {
		t.Fatal(err)
	}
	c, err := e.svc.AcceptInvitation(e.ctx, b, g.ID)
	if err != nil || c.Role != chat.RoleMember || len(c.Members) != 2 || len(c.Invited) != 0 {
		t.Fatalf("accept = %+v, %v", c, err)
	}
	page, err := e.svc.Sync(e.ctx, b, g.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	last := page.Events[len(page.Events)-1]
	var mp protocol.MemberPayload
	_ = json.Unmarshal(last.Payload, &mp)
	if last.Type != protocol.EventMemberJoin || mp.UserID != b || mp.By == nil || *mp.By != owner {
		t.Fatalf("join event = %s %+v", last.Type, mp)
	}
	if !slices.Contains(e.coMembers(owner), b) {
		t.Fatal("member missing from presence audience after accepting")
	}
	_, err = e.svc.AcceptInvitation(e.ctx, b, g.ID)
	wantErr(t, err, chat.ErrInvitationNotFound)
	e.assertGapless(g.ID)
}

func TestInvitationRoleRevokeAndDelete(t *testing.T) {
	e := newEnv(t)
	owner, admin, m, x, y := e.user("owner"), e.user("admin"), e.user("member"), e.user("xavier"), e.user("yvonne")
	g := e.group(owner, admin, m)
	if err := e.svc.SetRole(e.ctx, owner, g, admin, chat.RoleAdmin); err != nil {
		t.Fatal(err)
	}
	// The invited role is applied on accept.
	if err := e.svc.AddMember(e.ctx, owner, g, x, chat.RoleAdmin); err != nil {
		t.Fatal(err)
	}
	if c, err := e.svc.AcceptInvitation(e.ctx, x, g); err != nil || c.Role != chat.RoleAdmin {
		t.Fatalf("accept as admin = %+v, %v", c.Role, err)
	}
	// Pending invitations can be revoked by owners and admins, not members.
	if err := e.svc.AddMember(e.ctx, admin, g, y, ""); err != nil {
		t.Fatal(err)
	}
	wantErr(t, e.svc.RemoveMember(e.ctx, m, g, y), chat.ErrForbidden)
	if err := e.svc.RemoveMember(e.ctx, admin, g, y); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if len(e.invitations(y)) != 0 {
		t.Fatal("revoked invitation still pending")
	}
	// Deleting the group removes pending invitations.
	if err := e.svc.AddMember(e.ctx, owner, g, y, ""); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.DeleteConversation(e.ctx, owner, g); err != nil {
		t.Fatal(err)
	}
	if len(e.invitations(y)) != 0 {
		t.Fatal("invitation to a deleted group still listed")
	}
	_, err := e.svc.AcceptInvitation(e.ctx, y, g)
	wantErr(t, err, chat.ErrInvitationNotFound)
}

// A DM is a message request: the sender can write immediately; the
// recipient sees everything once they accept.
func TestDMMessageRequest(t *testing.T) {
	e := newEnv(t)
	a, b := e.user("alice"), e.user("bob")
	dm, _, err := e.svc.CreateDM(e.ctx, a, b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.Send(e.ctx, a, dm.ID, "m1", "hi bob, it's alice"); err != nil {
		t.Fatalf("sender cannot write to a pending DM: %v", err)
	}
	if len(e.invitations(b)) != 1 || len(e.coMembers(a)) != 0 {
		t.Fatal("bob should be invited only, with no presence exposure")
	}
	// Calling CreateDM again does not spam a second invitation.
	if _, _, err := e.svc.CreateDM(e.ctx, a, b); err != nil {
		t.Fatal(err)
	}
	if e.notes.count(b) != 1 {
		t.Fatalf("notifications = %d, want 1", e.notes.count(b))
	}
	if _, err := e.svc.AcceptInvitation(e.ctx, b, dm.ID); err != nil {
		t.Fatal(err)
	}
	page, err := e.svc.Sync(e.ctx, b, dm.ID, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawMessage bool
	for _, ev := range page.Events {
		sawMessage = sawMessage || ev.Type == protocol.EventMessage
	}
	if !sawMessage {
		t.Fatal("accepted recipient does not see the request message")
	}
	e.assertGapless(dm.ID)
}

func TestBlockingDropsInvitationsAndHidesPresence(t *testing.T) {
	e := newEnv(t)
	a, b, c := e.user("alice"), e.user("bob"), e.user("carol")

	// They already share a group before the block.
	g := e.group(a, b)
	if !slices.Contains(e.coMembers(a), b) {
		t.Fatal("setup: not co-members")
	}
	// A pending invitation from alice to bob is removed when bob blocks her.
	g2, err := e.svc.CreateGroup(e.ctx, a, "second", []uuid.UUID{b})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.svc.Block(e.ctx, b, a); err != nil {
		t.Fatal(err)
	}
	if len(e.invitations(b)) != 0 {
		t.Fatal("invitation from blocked user survived the block")
	}
	_, err = e.svc.AcceptInvitation(e.ctx, b, g2.ID)
	wantErr(t, err, chat.ErrInvitationNotFound)

	// Presence is hidden in both directions, though the group still works.
	if slices.Contains(e.coMembers(a), b) || slices.Contains(e.coMembers(b), a) {
		t.Fatal("presence still shared across a block")
	}
	if _, err := e.svc.Send(e.ctx, a, g, "still", "existing conversation still works"); err != nil {
		t.Fatal(err)
	}

	// New invitations from alice are dropped silently: success for her, no
	// invitation and no notification for bob.
	before := e.notes.count(b)
	dm, _, err := e.svc.CreateDM(e.ctx, a, b)
	if err != nil {
		t.Fatalf("CreateDM revealed the block: %v", err)
	}
	g3, err := e.svc.CreateGroup(e.ctx, a, "third", []uuid.UUID{b, c})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.svc.AddMember(e.ctx, a, g2.ID, b, ""); err != nil {
		t.Fatalf("AddMember revealed the block: %v", err)
	}
	if len(e.invitations(b)) != 0 || e.notes.count(b) != before {
		t.Fatalf("blocked user's invitations reached bob: %+v", e.invitations(b))
	}
	if len(dm.Invited) != 0 {
		t.Fatalf("dm shows bob as invited: %+v", dm.Invited)
	}
	// Other invitees are unaffected.
	if inv := e.invitations(c); len(inv) != 1 || inv[0].ConversationID != g3.ID {
		t.Fatalf("carol's invitations = %+v", inv)
	}

	// Bob cannot open a DM with someone he blocked until he unblocks them.
	_, _, err = e.svc.CreateDM(e.ctx, b, a)
	wantErr(t, err, chat.ErrBlockedByYou)
	if list, _ := e.svc.ListBlocks(e.ctx, b); len(list) != 1 || list[0].UserID != a || list[0].Username != "alice" {
		t.Fatalf("blocks = %+v", list)
	}
	if err := e.svc.Unblock(e.ctx, b, a); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(e.coMembers(a), b) {
		t.Fatal("presence not restored after unblock")
	}
	if _, _, err := e.svc.CreateDM(e.ctx, b, a); err != nil {
		t.Fatalf("DM after unblock: %v", err)
	}
	if err := e.svc.Block(e.ctx, b, b); err == nil {
		t.Fatal("self-block allowed")
	}
	if err := e.svc.Block(e.ctx, b, uuid.New()); err == nil {
		t.Fatal("blocking an unknown user allowed")
	}
}
