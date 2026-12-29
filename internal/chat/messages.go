package chat

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"chatserver/internal/fault"
	"chatserver/internal/protocol"
	"chatserver/internal/telemetry"
)

// ErrSimulatedCrash is returned only by fault-injection builds to model a
// process dying after commit but before publish: the caller must neither
// publish nor ACK.
var ErrSimulatedCrash = errors.New("chat: simulated crash after commit")

type SendResult struct {
	MessageID uuid.UUID
	EventID   uuid.UUID
	Seq       int64
	CreatedAt time.Time
	// Duplicate is true when this was a retry of an already-committed send;
	// the fields above are those of the original.
	Duplicate bool
}

// MutationResult describes the event an edit, delete or receipt produced.
type MutationResult struct {
	EventID *uuid.UUID
	Seq     int64
	Noop    bool
}

func (s *Service) validateBody(body string) error {
	if !utf8.ValidString(body) {
		return badRequest("body must be valid UTF-8")
	}
	if strings.TrimSpace(body) == "" {
		return badRequest("body must not be empty")
	}
	if utf8.RuneCountInString(body) > s.cfg.MaxBodyChars {
		return badRequest("body is too long")
	}
	return nil
}

func validClientMsgID(id string) bool {
	if len(id) < 1 || len(id) > 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

// Send commits a message and returns its ACK data. Order:
//
//	begin -> lock conversation -> idempotency check -> allocate seq ->
//	insert message + event -> commit -> publish
//
// Concurrent retries of the same client_msg_id serialize on the
// conversation lock, so the second one finds the first's row and returns
// its original seq instead of allocating a new one.
func (s *Service) Send(ctx context.Context, sender, conv uuid.UUID, clientMsgID, body string) (res SendResult, err error) {
	ctx, span := telemetry.Tracer().Start(ctx, "chat.send", trace.WithAttributes(
		attribute.String("conversation_id", conv.String()), attribute.String("client_msg_id", clientMsgID)))
	defer func() {
		span.SetAttributes(attribute.Int64("seq", res.Seq), attribute.Bool("duplicate", res.Duplicate))
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	if !validClientMsgID(clientMsgID) {
		return SendResult{}, badRequest("client_msg_id must be 1-64 printable ASCII characters")
	}
	if err := s.validateBody(body); err != nil {
		return SendResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return SendResult{}, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) // no-op after commit

	c, err := lockConv(ctx, tx, conv)
	if err != nil {
		return SendResult{}, err
	}

	var r SendResult
	err = tx.QueryRow(ctx, `SELECT m.id, m.seq, e.id, m.created_at FROM messages m
		JOIN events e ON e.conversation_id = m.conversation_id AND e.seq = m.seq
		WHERE m.conversation_id = $1 AND m.sender_id = $2 AND m.client_msg_id = $3`,
		conv, sender, clientMsgID).Scan(&r.MessageID, &r.Seq, &r.EventID, &r.CreatedAt)
	if err == nil {
		r.Duplicate = true
		r.CreatedAt = r.CreatedAt.UTC()
		return r, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return SendResult{}, err
	}

	if _, err := s.requireLive(ctx, tx, c, sender); err != nil {
		return SendResult{}, err
	}
	seq, err := nextSeq(ctx, tx, conv)
	if err != nil {
		return SendResult{}, err
	}
	if err := tx.QueryRow(ctx, `INSERT INTO messages (conversation_id, sender_id, client_msg_id, seq, body)
		VALUES ($1, $2, $3, $4, $5) RETURNING id`, conv, sender, clientMsgID, seq, body).Scan(&r.MessageID); err != nil {
		return SendResult{}, err
	}
	ev, err := insertEvent(ctx, tx, conv, seq, eventSpec{Type: protocol.EventMessage, Actor: &sender, MessageID: &r.MessageID,
		Payload: protocol.MessagePayload{Body: body, SenderID: sender, ClientMsgID: clientMsgID}})
	if err != nil {
		return SendResult{}, err
	}
	recipients, err := activeMembers(ctx, tx, conv)
	if err != nil {
		return SendResult{}, err
	}
	if err := fault.Hit(fault.SendBeforeCommit); err != nil {
		return SendResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return SendResult{}, err
	}
	// Committed: the message exists. A failure from here on must never lose
	// it; clients find it through watermarks and sync.
	if fault.Hit(fault.SendAfterCommit) != nil {
		// Simulated crash between commit and publish: no publish, no ACK.
		return SendResult{}, ErrSimulatedCrash
	}
	s.publish(ctx, []protocol.Event{ev}, recipients)

	r.EventID, r.Seq, r.CreatedAt = ev.EventID, ev.Seq, ev.CreatedAt
	return r, nil
}

type messageRow struct {
	SenderID uuid.UUID
	Seq      int64
	Body     string
	Deleted  bool
}

func lockMessage(ctx context.Context, tx pgx.Tx, conv, msg uuid.UUID) (messageRow, error) {
	var m messageRow
	err := tx.QueryRow(ctx, `SELECT sender_id, seq, body, deleted_at IS NOT NULL FROM messages
		WHERE id = $1 AND conversation_id = $2 FOR UPDATE`, msg, conv).Scan(&m.SenderID, &m.Seq, &m.Body, &m.Deleted)
	if errors.Is(err, pgx.ErrNoRows) {
		return m, ErrMessageNotFound
	}
	return m, err
}

// Edit replaces a message body. Only the author may edit; deleted messages
// cannot be edited. Editing to the current body is a no-op.
func (s *Service) Edit(ctx context.Context, actor, conv, msg uuid.UUID, body string) (MutationResult, error) {
	if err := s.validateBody(body); err != nil {
		return MutationResult{}, err
	}
	var res MutationResult
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		if _, err := s.requireLive(ctx, tx, c, actor); err != nil {
			return nil, err
		}
		m, err := lockMessage(ctx, tx, conv, msg)
		if err != nil {
			return nil, err
		}
		if m.SenderID != actor {
			return nil, ErrForbidden
		}
		if m.Deleted {
			return nil, ErrMessageDeleted
		}
		if m.Body == body {
			res.Noop = true
			return nil, nil
		}
		var editedAt time.Time
		if err := tx.QueryRow(ctx, `UPDATE messages SET body = $2, edited_at = now() WHERE id = $1 RETURNING edited_at`, msg, body).Scan(&editedAt); err != nil {
			return nil, err
		}
		ev, err := appendEvent(ctx, tx, conv, eventSpec{Type: protocol.EventEdit, Actor: &actor, MessageID: &msg,
			Payload: protocol.EditPayload{Body: body, EditedAt: editedAt.UTC()}})
		if err != nil {
			return nil, err
		}
		res.EventID, res.Seq = &ev.EventID, ev.Seq
		return &outcome{events: []protocol.Event{ev}}, nil
	})
	return res, err
}

// Delete soft-deletes a message. The author may delete their own messages;
// in groups, owners and admins may delete any message. The original body
// stays in the database but sync output renders it as a tombstone.
func (s *Service) Delete(ctx context.Context, actor, conv, msg uuid.UUID) (MutationResult, error) {
	var res MutationResult
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		role, err := s.requireLive(ctx, tx, c, actor)
		if err != nil {
			return nil, err
		}
		m, err := lockMessage(ctx, tx, conv, msg)
		if err != nil {
			return nil, err
		}
		moderator := c.Type == TypeGroup && (role == RoleOwner || role == RoleAdmin)
		if m.SenderID != actor && !moderator {
			return nil, ErrForbidden
		}
		if m.Deleted {
			res.Noop = true
			return nil, nil
		}
		if _, err := tx.Exec(ctx, `UPDATE messages SET deleted_at = now(), deleted_by = $2 WHERE id = $1`, msg, actor); err != nil {
			return nil, err
		}
		ev, err := appendEvent(ctx, tx, conv, eventSpec{Type: protocol.EventDelete, Actor: &actor, MessageID: &msg,
			Payload: protocol.DeletePayload{DeletedBy: actor}})
		if err != nil {
			return nil, err
		}
		res.EventID, res.Seq = &ev.EventID, ev.Seq
		return &outcome{events: []protocol.Event{ev}}, nil
	})
	return res, err
}
