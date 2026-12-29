package testutil

import (
	"context"

	"github.com/google/uuid"

	"chatserver/internal/chat"
)

// DM creates the DM between a and b and has b accept the invitation, so
// both are members. It has the same results as chat.Service.CreateDM.
func DM(ctx context.Context, svc *chat.Service, a, b uuid.UUID) (chat.Conversation, bool, error) {
	c, created, err := svc.CreateDM(ctx, a, b)
	if err != nil {
		return c, created, err
	}
	if _, err := svc.AcceptInvitation(ctx, b, c.ID); err != nil && err != chat.ErrInvitationNotFound {
		return c, created, err
	}
	c, err = svc.GetConversation(ctx, a, c.ID)
	return c, created, err
}

// Group creates a group owned by owner and has every invitee accept, so
// all of them are members. It has the same results as CreateGroup.
func Group(ctx context.Context, svc *chat.Service, owner uuid.UUID, title string, members []uuid.UUID) (chat.Conversation, error) {
	c, err := svc.CreateGroup(ctx, owner, title, members)
	if err != nil {
		return c, err
	}
	for _, m := range members {
		if m == owner {
			continue
		}
		if _, err := svc.AcceptInvitation(ctx, m, c.ID); err != nil {
			return c, err
		}
	}
	return svc.GetConversation(ctx, owner, c.ID)
}

// AddAndAccept invites target and has them accept.
func AddAndAccept(ctx context.Context, svc *chat.Service, actor, conv, target uuid.UUID, role string) error {
	if err := svc.AddMember(ctx, actor, conv, target, role); err != nil {
		return err
	}
	_, err := svc.AcceptInvitation(ctx, target, conv)
	return err
}
