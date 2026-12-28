package chat

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"chatserver/internal/httpx"
	"chatserver/internal/protocol"
)

const (
	RoleOwner  = "owner"
	RoleAdmin  = "admin"
	RoleMember = "member"

	TypeDM    = "dm"
	TypeGroup = "group"
)

var (
	ErrAlreadyMember = httpx.NewError(http.StatusConflict, "already_member", "user is already a member")
	ErrCannotLeaveDM = httpx.NewError(http.StatusBadRequest, "cannot_leave_dm", "direct messages cannot be left")
	ErrNotGroup      = httpx.NewError(http.StatusBadRequest, "not_a_group", "operation requires a group conversation")
)

type Member struct {
	UserID   uuid.UUID `json:"user_id"`
	Username string    `json:"username"`
	Role     string    `json:"role"`
	JoinedAt time.Time `json:"joined_at"`
}

type Conversation struct {
	ID        uuid.UUID `json:"id"`
	Type      string    `json:"type"`
	Title     *string   `json:"title,omitempty"`
	Role      string    `json:"role"`
	LastSeq   int64     `json:"last_seq"`
	CreatedAt time.Time `json:"created_at"`
	Members   []Member  `json:"members"`
}

func dmKey(a, b uuid.UUID) string {
	x, y := a.String(), b.String()
	if x > y {
		x, y = y, x
	}
	return x + ":" + y
}

func userExists(ctx context.Context, q querier, id uuid.UUID) (bool, error) {
	var ok bool
	err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM users WHERE id = $1)`, id).Scan(&ok)
	return ok, err
}

// CreateDM returns the DM between actor and other, creating it if needed.
// There is at most one DM per user pair (enforced by dm_key UNIQUE).
func (s *Service) CreateDM(ctx context.Context, actor, other uuid.UUID) (Conversation, bool, error) {
	if actor == other {
		return Conversation{}, false, badRequest("cannot create a DM with yourself")
	}
	if ok, err := userExists(ctx, s.pool, other); err != nil {
		return Conversation{}, false, err
	} else if !ok {
		return Conversation{}, false, ErrUserNotFound
	}
	var (
		convID  uuid.UUID
		created bool
		events  []protocol.Event
	)
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `INSERT INTO conversations (type, dm_key, created_by) VALUES ('dm', $1, $2)
			ON CONFLICT (dm_key) DO NOTHING RETURNING id`, dmKey(actor, other), actor).Scan(&convID)
		if errors.Is(err, pgx.ErrNoRows) {
			return tx.QueryRow(ctx, `SELECT id FROM conversations WHERE dm_key = $1`, dmKey(actor, other)).Scan(&convID)
		}
		if err != nil {
			return err
		}
		created = true
		// The inserting transaction holds the new row's lock until commit.
		for _, u := range []uuid.UUID{actor, other} {
			if _, err := tx.Exec(ctx, `INSERT INTO members (conversation_id, user_id, role) VALUES ($1, $2, 'member')`, convID, u); err != nil {
				return err
			}
			ev, err := appendEvent(ctx, tx, convID, eventSpec{Type: protocol.EventMemberJoin, Actor: &actor,
				Payload: protocol.MemberPayload{UserID: u, Role: RoleMember, By: &actor}})
			if err != nil {
				return err
			}
			events = append(events, ev)
		}
		return nil
	})
	if err != nil {
		return Conversation{}, false, err
	}
	s.publish(ctx, events, []uuid.UUID{actor, other})
	c, err := s.GetConversation(ctx, actor, convID)
	return c, created, err
}

func normalizeTitle(title string) (string, error) {
	title = strings.TrimSpace(title)
	if n := utf8.RuneCountInString(title); n < 1 || n > 100 {
		return "", badRequest("title must be 1-100 characters")
	}
	return title, nil
}

// CreateGroup creates a group owned by actor with the given initial members.
func (s *Service) CreateGroup(ctx context.Context, actor uuid.UUID, title string, memberIDs []uuid.UUID) (Conversation, error) {
	title, err := normalizeTitle(title)
	if err != nil {
		return Conversation{}, err
	}
	others := union(nil, memberIDs)
	for i, id := range others {
		if id == actor {
			others = append(others[:i], others[i+1:]...)
			break
		}
	}
	if len(others)+1 > s.cfg.MaxGroupMembers {
		return Conversation{}, badRequest("too many members")
	}
	if len(others) > 0 {
		var n int
		if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM users WHERE id = ANY($1::uuid[])`, uuidStrings(others)).Scan(&n); err != nil {
			return Conversation{}, err
		}
		if n != len(others) {
			return Conversation{}, ErrUserNotFound
		}
	}
	var convID uuid.UUID
	var events []protocol.Event
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `INSERT INTO conversations (type, title, created_by) VALUES ('group', $1, $2) RETURNING id`, title, actor).Scan(&convID); err != nil {
			return err
		}
		add := func(u uuid.UUID, role string) error {
			if _, err := tx.Exec(ctx, `INSERT INTO members (conversation_id, user_id, role) VALUES ($1, $2, $3)`, convID, u, role); err != nil {
				return err
			}
			ev, err := appendEvent(ctx, tx, convID, eventSpec{Type: protocol.EventMemberJoin, Actor: &actor,
				Payload: protocol.MemberPayload{UserID: u, Role: role, By: &actor}})
			events = append(events, ev)
			return err
		}
		if err := add(actor, RoleOwner); err != nil {
			return err
		}
		for _, u := range others {
			if err := add(u, RoleMember); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return Conversation{}, err
	}
	s.publish(ctx, events, append([]uuid.UUID{actor}, others...))
	return s.GetConversation(ctx, actor, convID)
}

func validRole(role string) bool { return role == RoleAdmin || role == RoleMember }

// AddMember adds (or re-adds) target. Owners and admins may add members;
// only the owner may add admins.
func (s *Service) AddMember(ctx context.Context, actor, conv, target uuid.UUID, role string) error {
	if role == "" {
		role = RoleMember
	}
	if !validRole(role) {
		return badRequest("role must be 'admin' or 'member'")
	}
	if ok, err := userExists(ctx, s.pool, target); err != nil {
		return err
	} else if !ok {
		return ErrUserNotFound
	}
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		actorRole, err := s.requireLive(ctx, tx, c, actor)
		if err != nil {
			return nil, err
		}
		if c.Type != TypeGroup {
			return nil, ErrNotGroup
		}
		if actorRole == RoleMember || (role == RoleAdmin && actorRole != RoleOwner) {
			return nil, ErrForbidden
		}
		if r, err := activeRole(ctx, tx, conv, target); err != nil {
			return nil, err
		} else if r != "" {
			return nil, ErrAlreadyMember
		}
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM members WHERE conversation_id = $1 AND left_at IS NULL`, conv).Scan(&n); err != nil {
			return nil, err
		}
		if n >= s.cfg.MaxGroupMembers {
			return nil, badRequest("group is full")
		}
		if _, err := tx.Exec(ctx, `INSERT INTO members (conversation_id, user_id, role) VALUES ($1, $2, $3)
			ON CONFLICT (conversation_id, user_id) DO UPDATE SET role = EXCLUDED.role, joined_at = now(), left_at = NULL`,
			conv, target, role); err != nil {
			return nil, err
		}
		ev, err := appendEvent(ctx, tx, conv, eventSpec{Type: protocol.EventMemberJoin, Actor: &actor,
			Payload: protocol.MemberPayload{UserID: target, Role: role, By: &actor}})
		if err != nil {
			return nil, err
		}
		return &outcome{events: []protocol.Event{ev}}, nil
	})
	return err
}

// requireLive checks the conversation is not deleted and actor is an active
// member, returning actor's role.
func (s *Service) requireLive(ctx context.Context, tx pgx.Tx, c convRow, actor uuid.UUID) (string, error) {
	role, err := activeRole(ctx, tx, c.ID, actor)
	if err != nil {
		return "", err
	}
	if role == "" {
		return "", ErrNotAMember
	}
	if c.Deleted {
		return "", ErrGone
	}
	return role, nil
}

// RemoveMember removes target from a group. When actor == target this is a
// leave. The owner can remove anyone; admins can remove plain members.
// If the owner leaves, ownership passes to the longest-standing admin, or
// else the longest-standing member.
func (s *Service) RemoveMember(ctx context.Context, actor, conv, target uuid.UUID) error {
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		actorRole, err := s.requireLive(ctx, tx, c, actor)
		if err != nil {
			return nil, err
		}
		if c.Type == TypeDM {
			return nil, ErrCannotLeaveDM
		}
		targetRole, err := activeRole(ctx, tx, conv, target)
		if err != nil {
			return nil, err
		}
		if targetRole == "" {
			return nil, httpx.NewError(http.StatusNotFound, protocol.ErrNotFound, "user is not a member")
		}
		reason := "left"
		if actor != target {
			reason = "removed"
			allowed := actorRole == RoleOwner || (actorRole == RoleAdmin && targetRole == RoleMember)
			if !allowed {
				return nil, ErrForbidden
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE members SET left_at = now() WHERE conversation_id = $1 AND user_id = $2`, conv, target); err != nil {
			return nil, err
		}
		out := &outcome{extra: []uuid.UUID{target}}
		ev, err := appendEvent(ctx, tx, conv, eventSpec{Type: protocol.EventMemberLeave, Actor: &actor,
			Payload: protocol.MemberPayload{UserID: target, By: &actor, Reason: reason}})
		if err != nil {
			return nil, err
		}
		out.events = append(out.events, ev)

		if targetRole == RoleOwner {
			var heir uuid.UUID
			err := tx.QueryRow(ctx, `SELECT user_id FROM members WHERE conversation_id = $1 AND left_at IS NULL
				ORDER BY (role = 'admin') DESC, joined_at, user_id LIMIT 1`, conv).Scan(&heir)
			if err == nil {
				if _, err := tx.Exec(ctx, `UPDATE members SET role = 'owner' WHERE conversation_id = $1 AND user_id = $2`, conv, heir); err != nil {
					return nil, err
				}
				ev, err := appendEvent(ctx, tx, conv, eventSpec{Type: protocol.EventMemberRole, Actor: &actor,
					Payload: protocol.MemberPayload{UserID: heir, Role: RoleOwner, By: &actor}})
				if err != nil {
					return nil, err
				}
				out.events = append(out.events, ev)
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return nil, err
			}
		}
		return out, nil
	})
	return err
}

// SetRole changes target's role. Only the owner may do this. Setting
// role "owner" transfers ownership; the previous owner becomes an admin.
func (s *Service) SetRole(ctx context.Context, actor, conv, target uuid.UUID, role string) error {
	if !validRole(role) && role != RoleOwner {
		return badRequest("role must be 'owner', 'admin' or 'member'")
	}
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		actorRole, err := s.requireLive(ctx, tx, c, actor)
		if err != nil {
			return nil, err
		}
		if c.Type != TypeGroup {
			return nil, ErrNotGroup
		}
		if actorRole != RoleOwner {
			return nil, ErrForbidden
		}
		if actor == target {
			return nil, badRequest("the owner's role changes only by transferring ownership")
		}
		cur, err := activeRole(ctx, tx, conv, target)
		if err != nil {
			return nil, err
		}
		if cur == "" {
			return nil, httpx.NewError(http.StatusNotFound, protocol.ErrNotFound, "user is not a member")
		}
		if cur == role {
			return &outcome{}, nil
		}
		out := &outcome{}
		change := func(u uuid.UUID, r string) error {
			if _, err := tx.Exec(ctx, `UPDATE members SET role = $3 WHERE conversation_id = $1 AND user_id = $2`, conv, u, r); err != nil {
				return err
			}
			ev, err := appendEvent(ctx, tx, conv, eventSpec{Type: protocol.EventMemberRole, Actor: &actor,
				Payload: protocol.MemberPayload{UserID: u, Role: r, By: &actor}})
			out.events = append(out.events, ev)
			return err
		}
		if err := change(target, role); err != nil {
			return nil, err
		}
		if role == RoleOwner {
			if err := change(actor, RoleAdmin); err != nil {
				return nil, err
			}
		}
		return out, nil
	})
	return err
}

// DeleteConversation soft-deletes a group (owner only). Members' sync then
// returns "gone" and watermarks omit it.
func (s *Service) DeleteConversation(ctx context.Context, actor, conv uuid.UUID) error {
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		role, err := s.requireLive(ctx, tx, c, actor)
		if err != nil {
			return nil, err
		}
		if c.Type != TypeGroup {
			return nil, ErrNotGroup
		}
		if role != RoleOwner {
			return nil, ErrForbidden
		}
		_, err = tx.Exec(ctx, `UPDATE conversations SET deleted_at = now() WHERE id = $1`, conv)
		return nil, err
	})
	return err
}

func uuidStrings(ids []uuid.UUID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	return out
}

// ListConversations returns the user's live conversations with members.
func (s *Service) ListConversations(ctx context.Context, user uuid.UUID) ([]Conversation, error) {
	rows, err := s.pool.Query(ctx, `SELECT c.id, c.type, c.title, m.role, c.last_seq, c.created_at
		FROM members m JOIN conversations c ON c.id = m.conversation_id
		WHERE m.user_id = $1 AND m.left_at IS NULL AND c.deleted_at IS NULL
		ORDER BY c.created_at, c.id`, user)
	if err != nil {
		return nil, err
	}
	convs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Conversation, error) {
		var c Conversation
		err := r.Scan(&c.ID, &c.Type, &c.Title, &c.Role, &c.LastSeq, &c.CreatedAt)
		return c, err
	})
	if err != nil || len(convs) == 0 {
		return convs, err
	}
	ids := make([]uuid.UUID, len(convs))
	idx := make(map[uuid.UUID]int, len(convs))
	for i, c := range convs {
		ids[i] = c.ID
		idx[c.ID] = i
		convs[i].Members = []Member{}
	}
	mrows, err := s.pool.Query(ctx, `SELECT m.conversation_id, m.user_id, u.username, m.role, m.joined_at
		FROM members m JOIN users u ON u.id = m.user_id
		WHERE m.conversation_id = ANY($1::uuid[]) AND m.left_at IS NULL
		ORDER BY m.joined_at, m.user_id`, uuidStrings(ids))
	if err != nil {
		return nil, err
	}
	defer mrows.Close()
	for mrows.Next() {
		var cid uuid.UUID
		var m Member
		if err := mrows.Scan(&cid, &m.UserID, &m.Username, &m.Role, &m.JoinedAt); err != nil {
			return nil, err
		}
		i := idx[cid]
		convs[i].Members = append(convs[i].Members, m)
	}
	return convs, mrows.Err()
}

// GetConversation returns one conversation if user is an active member.
func (s *Service) GetConversation(ctx context.Context, user, conv uuid.UUID) (Conversation, error) {
	convs, err := s.ListConversations(ctx, user)
	if err != nil {
		return Conversation{}, err
	}
	for _, c := range convs {
		if c.ID == conv {
			return c, nil
		}
	}
	return Conversation{}, ErrNotAMember
}
