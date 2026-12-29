package chat

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"chatserver/internal/protocol"
)

// requireReadable returns nil if user is an active member of a live
// conversation, ErrGone if the conversation was deleted while they were a
// member, and ErrNotAMember otherwise (including unknown conversations, so
// existence is not leaked).
func (s *Service) requireReadable(ctx context.Context, user, conv uuid.UUID) error {
	return requireReadable(ctx, s.pool, user, conv)
}

func requireReadable(ctx context.Context, q querier, user, conv uuid.UUID) error {
	var deleted, active bool
	err := q.QueryRow(ctx, `SELECT c.deleted_at IS NOT NULL, m.left_at IS NULL
		FROM conversations c JOIN members m ON m.conversation_id = c.id AND m.user_id = $2
		WHERE c.id = $1`, conv, user).Scan(&deleted, &active)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotAMember
	}
	if err != nil {
		return err
	}
	if !active {
		return ErrNotAMember
	}
	if deleted {
		return ErrGone
	}
	return nil
}

// IsMember reports whether user can currently read conv.
func (s *Service) IsMember(ctx context.Context, user, conv uuid.UUID) (bool, error) {
	err := s.requireReadable(ctx, user, conv)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrNotAMember) || errors.Is(err, ErrGone) {
		return false, nil
	}
	return false, err
}

// ActiveMembers lists the active members of a conversation.
func (s *Service) ActiveMembers(ctx context.Context, conv uuid.UUID) ([]uuid.UUID, error) {
	return activeMembers(ctx, s.pool, conv)
}

var tombstone = json.RawMessage(`{"deleted":true}`)

// render turns a stored event row into its client form. Content of deleted
// messages is replaced by a tombstone; the rest of the row is unchanged.
func render(ev protocol.Event, messageDeleted bool) protocol.Event {
	if !messageDeleted {
		return ev
	}
	switch ev.Type {
	case protocol.EventMessage:
		var p protocol.MessagePayload
		if json.Unmarshal(ev.Payload, &p) == nil {
			b, _ := json.Marshal(protocol.MessagePayload{SenderID: p.SenderID, ClientMsgID: p.ClientMsgID, Deleted: true})
			ev.Payload = b
		} else {
			ev.Payload = tombstone
		}
	case protocol.EventEdit:
		var p protocol.EditPayload
		if json.Unmarshal(ev.Payload, &p) == nil {
			b, _ := json.Marshal(protocol.EditPayload{EditedAt: p.EditedAt, Deleted: true})
			ev.Payload = b
		} else {
			ev.Payload = tombstone
		}
	}
	return ev
}

type SyncPage struct {
	Events  []protocol.Event
	HasMore bool
	LastSeq int64
}

// Sync returns events with seq > afterSeq in order, at most limit of them.
func (s *Service) Sync(ctx context.Context, user, conv uuid.UUID, afterSeq int64, limit int) (SyncPage, error) {
	if afterSeq < 0 {
		return SyncPage{}, badRequest("after_seq must be >= 0")
	}
	if limit <= 0 {
		limit = protocol.DefaultSyncPage
	}
	if limit > protocol.MaxSyncPage {
		limit = protocol.MaxSyncPage
	}
	var page SyncPage
	// One consistent snapshot for membership, last_seq and the page.
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := requireReadable(ctx, tx, user, conv); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT last_seq FROM conversations WHERE id = $1`, conv).Scan(&page.LastSeq); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT e.id, e.conversation_id, e.seq, e.type, e.actor_id, e.message_id, e.payload, e.created_at,
				COALESCE(m.deleted_at IS NOT NULL, false)
			FROM events e LEFT JOIN messages m ON m.id = e.message_id
			WHERE e.conversation_id = $1 AND e.seq > $2 ORDER BY e.seq LIMIT $3`, conv, afterSeq, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		page.Events = make([]protocol.Event, 0, limit)
		for rows.Next() {
			var ev protocol.Event
			var payload []byte
			var deleted bool
			if err := rows.Scan(&ev.EventID, &ev.ConversationID, &ev.Seq, &ev.Type, &ev.ActorID, &ev.MessageID, &payload, &ev.CreatedAt, &deleted); err != nil {
				return err
			}
			ev.Payload = json.RawMessage(payload)
			ev.CreatedAt = ev.CreatedAt.UTC()
			page.Events = append(page.Events, render(ev, deleted))
		}
		return rows.Err()
	})
	if err != nil {
		return SyncPage{}, err
	}
	if len(page.Events) > limit {
		page.Events = page.Events[:limit]
		page.HasMore = true
	}
	return page, nil
}

// Watermarks returns last_seq for every live conversation the user is an
// active member of, ordered by conversation id. It always reads Postgres;
// it never infers activity from broker traffic.
func (s *Service) Watermarks(ctx context.Context, user uuid.UUID) ([]protocol.Watermark, error) {
	rows, err := s.pool.Query(ctx, `SELECT c.id, c.last_seq FROM members m
		JOIN conversations c ON c.id = m.conversation_id
		WHERE m.user_id = $1 AND m.left_at IS NULL AND c.deleted_at IS NULL
		ORDER BY c.id`, user)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (protocol.Watermark, error) {
		var w protocol.Watermark
		err := r.Scan(&w.ConversationID, &w.LastSeq)
		return w, err
	})
}

// WatermarksForUsers is Watermarks for many users in one round trip. It
// lets one heartbeat per node serve every connection with a single query
// instead of one query per connection. Users without memberships are
// absent from the map.
func (s *Service) WatermarksForUsers(ctx context.Context, users []uuid.UUID) (map[uuid.UUID][]protocol.Watermark, error) {
	out := make(map[uuid.UUID][]protocol.Watermark, len(users))
	if len(users) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `SELECT m.user_id, c.id, c.last_seq FROM members m
		JOIN conversations c ON c.id = m.conversation_id
		WHERE m.user_id = ANY($1::uuid[]) AND m.left_at IS NULL AND c.deleted_at IS NULL
		ORDER BY m.user_id, c.id`, uuidStrings(users))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var u uuid.UUID
		var w protocol.Watermark
		if err := rows.Scan(&u, &w.ConversationID, &w.LastSeq); err != nil {
			return nil, err
		}
		out[u] = append(out[u], w)
	}
	return out, rows.Err()
}

// CoMembers returns every user who shares at least one live conversation
// with user (excluding user) and is not separated from them by a block in
// either direction. This is the presence audience. Membership requires the
// member's own consent (invitations), so nobody can make themselves part
// of someone else's audience.
func (s *Service) CoMembers(ctx context.Context, user uuid.UUID) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT o.user_id FROM members m
		JOIN conversations c ON c.id = m.conversation_id AND c.deleted_at IS NULL
		JOIN members o ON o.conversation_id = m.conversation_id AND o.left_at IS NULL
		WHERE m.user_id = $1 AND m.left_at IS NULL AND o.user_id <> $1
		  AND NOT EXISTS (SELECT 1 FROM blocks b
		      WHERE (b.blocker_id = $1 AND b.blocked_id = o.user_id)
		         OR (b.blocker_id = o.user_id AND b.blocked_id = $1))`, user)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}
