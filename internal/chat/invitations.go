package chat

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"chatserver/internal/httpx"
	"chatserver/internal/protocol"
)

var (
	ErrInvitationNotFound = httpx.NewError(http.StatusNotFound, protocol.ErrNotFound, "invitation not found")
	ErrBlockedByYou       = httpx.NewError(http.StatusConflict, "blocked", "you have blocked this user; unblock them first")
)

// Notifier delivers ephemeral frames (such as invitation notices) to a
// user's live connections. Like live events, delivery is best-effort; the
// durable copy is GET /v1/invitations.
type Notifier interface {
	Notify(ctx context.Context, user uuid.UUID, frame []byte)
}

type InvitedMember struct {
	UserID    uuid.UUID `json:"user_id"`
	Username  string    `json:"username"`
	Role      string    `json:"role"`
	InvitedBy uuid.UUID `json:"invited_by"`
}

// blocks reports whether blocker has blocked blocked.
func blocks(ctx context.Context, q querier, blocker, blocked uuid.UUID) (bool, error) {
	var ok bool
	err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM blocks WHERE blocker_id = $1 AND blocked_id = $2)`, blocker, blocked).Scan(&ok)
	return ok, err
}

// invite records an invitation for target. It reports false, without an
// error, when target has blocked the inviter: the invitation is dropped
// silently so that a block is never revealed. Re-inviting refreshes the
// role and inviter.
func invite(ctx context.Context, tx pgx.Tx, conv, target, by uuid.UUID, role string) (bool, error) {
	blocked, err := blocks(ctx, tx, target, by)
	if err != nil || blocked {
		return false, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO invitations (conversation_id, user_id, invited_by, role) VALUES ($1, $2, $3, $4)
		ON CONFLICT (conversation_id, user_id) DO UPDATE SET invited_by = EXCLUDED.invited_by, role = EXCLUDED.role, created_at = now()`,
		conv, target, by, role)
	return err == nil, err
}

// notifyInvited sends an invitation notice to each invitee after commit.
func (s *Service) notifyInvited(ctx context.Context, conv uuid.UUID, invitees []uuid.UUID) {
	if s.Notifier == nil || len(invitees) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for _, u := range invitees {
		list, err := s.listInvitations(ctx, u, &conv)
		if err != nil || len(list) == 0 {
			continue
		}
		b, _ := json.Marshal(list[0])
		s.Notifier.Notify(ctx, u, b)
	}
}

func (s *Service) listInvitations(ctx context.Context, user uuid.UUID, only *uuid.UUID) ([]protocol.Invitation, error) {
	rows, err := s.pool.Query(ctx, `SELECT i.conversation_id, c.type, c.title, i.role, i.invited_by, u.username, i.created_at
		FROM invitations i
		JOIN conversations c ON c.id = i.conversation_id AND c.deleted_at IS NULL
		JOIN users u ON u.id = i.invited_by
		WHERE i.user_id = $1 AND ($2::uuid IS NULL OR i.conversation_id = $2)
		ORDER BY i.created_at, i.conversation_id`, user, only)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (protocol.Invitation, error) {
		inv := protocol.Invitation{Type: protocol.TypeInvitation}
		err := r.Scan(&inv.ConversationID, &inv.ConversationType, &inv.Title, &inv.Role, &inv.InvitedBy, &inv.InvitedByUsername, &inv.CreatedAt)
		inv.CreatedAt = inv.CreatedAt.UTC()
		return inv, err
	})
}

// ListInvitations returns the user's pending invitations.
func (s *Service) ListInvitations(ctx context.Context, user uuid.UUID) ([]protocol.Invitation, error) {
	list, err := s.listInvitations(ctx, user, nil)
	if list == nil {
		list = []protocol.Invitation{}
	}
	return list, err
}

// AcceptInvitation turns user's invitation into membership. The join is a
// normal member_join event, so existing members learn about it live or
// through sync, and the new member syncs the history from seq 0.
func (s *Service) AcceptInvitation(ctx context.Context, user, conv uuid.UUID) (Conversation, error) {
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		var role string
		var by uuid.UUID
		err := tx.QueryRow(ctx, `DELETE FROM invitations WHERE conversation_id = $1 AND user_id = $2 RETURNING role, invited_by`, conv, user).Scan(&role, &by)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrInvitationNotFound
		}
		if err != nil {
			return nil, err
		}
		if c.Deleted {
			return nil, ErrGone // rolls back, but the conversation is gone anyway
		}
		if c.Type == TypeDM {
			role = RoleMember
		}
		ev, err := joinLocked(ctx, tx, conv, user, role, by)
		if err != nil {
			return nil, err
		}
		return &outcome{events: []protocol.Event{ev}}, nil
	})
	if errors.Is(err, ErrNotAMember) {
		return Conversation{}, ErrInvitationNotFound
	}
	if err != nil {
		return Conversation{}, err
	}
	return s.GetConversation(ctx, user, conv)
}

// joinLocked makes user an active member and appends member_join. The
// caller holds the conversation lock.
func joinLocked(ctx context.Context, tx pgx.Tx, conv, user uuid.UUID, role string, by uuid.UUID) (protocol.Event, error) {
	if _, err := tx.Exec(ctx, `INSERT INTO members (conversation_id, user_id, role) VALUES ($1, $2, $3)
		ON CONFLICT (conversation_id, user_id) DO UPDATE SET role = EXCLUDED.role, joined_at = now(), left_at = NULL`,
		conv, user, role); err != nil {
		return protocol.Event{}, err
	}
	return appendEvent(ctx, tx, conv, eventSpec{Type: protocol.EventMemberJoin, Actor: &user,
		Payload: protocol.MemberPayload{UserID: user, Role: role, By: &by}})
}

// DeclineInvitation removes the invitation. It is idempotent.
func (s *Service) DeclineInvitation(ctx context.Context, user, conv uuid.UUID) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM invitations WHERE conversation_id = $1 AND user_id = $2`, conv, user)
	return err
}

// ---- blocking ----

type BlockedUser struct {
	UserID    uuid.UUID `json:"user_id"`
	Username  string    `json:"username"`
	CreatedAt time.Time `json:"created_at"`
}

// Block stops target from inviting user (their invitations are dropped
// silently) and hides presence between the two in both directions. Pending
// invitations from target to user are removed. Conversations they already
// share are unaffected; user can leave them.
func (s *Service) Block(ctx context.Context, user, target uuid.UUID) error {
	if user == target {
		return badRequest("cannot block yourself")
	}
	if ok, err := userExists(ctx, s.pool, target); err != nil {
		return err
	} else if !ok {
		return ErrUserNotFound
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO blocks (blocker_id, blocked_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, user, target); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM invitations WHERE user_id = $1 AND invited_by = $2`, user, target)
		return err
	})
}

func (s *Service) Unblock(ctx context.Context, user, target uuid.UUID) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM blocks WHERE blocker_id = $1 AND blocked_id = $2`, user, target)
	return err
}

func (s *Service) ListBlocks(ctx context.Context, user uuid.UUID) ([]BlockedUser, error) {
	rows, err := s.pool.Query(ctx, `SELECT b.blocked_id, u.username, b.created_at FROM blocks b
		JOIN users u ON u.id = b.blocked_id WHERE b.blocker_id = $1 ORDER BY b.created_at`, user)
	if err != nil {
		return nil, err
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (BlockedUser, error) {
		var b BlockedUser
		err := r.Scan(&b.UserID, &b.Username, &b.CreatedAt)
		return b, err
	})
	if list == nil {
		list = []BlockedUser{}
	}
	return list, err
}
