// Package chat owns conversations, membership, messages, receipts and sync.
//
// Every state change that clients must learn about is written as a row in
// the events table, with a per-conversation sequence number allocated while
// holding the conversation row lock. Live fan-out happens only after commit,
// is built from the committed row, and is best-effort: sync recovers
// anything it misses.
package chat

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/httpx"
	"chatserver/internal/protocol"
)

var (
	ErrNotAMember      = httpx.NewError(http.StatusNotFound, protocol.ErrNotAMember, "conversation not found or not a member")
	ErrGone            = httpx.NewError(http.StatusGone, protocol.ErrGone, "conversation was deleted")
	ErrForbidden       = httpx.NewError(http.StatusForbidden, protocol.ErrForbidden, "not allowed")
	ErrMessageNotFound = httpx.NewError(http.StatusNotFound, protocol.ErrNotFound, "message not found")
	ErrMessageDeleted  = httpx.NewError(http.StatusConflict, protocol.ErrMessageDeleted, "message was deleted")
	ErrUserNotFound    = httpx.NewError(http.StatusNotFound, protocol.ErrNotFound, "user not found")
)

func badRequest(msg string) error {
	return httpx.NewError(http.StatusBadRequest, protocol.ErrBadRequest, msg)
}

// Delivery is one committed event and the users it should reach live.
type Delivery struct {
	Event      protocol.Event
	Recipients []uuid.UUID
}

// Publisher delivers committed events live. It is called strictly after
// commit; an error only delays delivery until the client's next sync.
type Publisher interface {
	Publish(ctx context.Context, d Delivery) error
}

type Config struct {
	MaxBodyChars    int
	MaxGroupMembers int
}

type Service struct {
	pool *pgxpool.Pool
	pub  Publisher
	log  *slog.Logger
	cfg  Config

	// Notifier delivers invitation notices (optional).
	Notifier Notifier

	// OnPublishError is called when live delivery fails (metrics hook).
	OnPublishError func()
}

func NewService(pool *pgxpool.Pool, pub Publisher, log *slog.Logger, cfg Config) *Service {
	if cfg.MaxBodyChars <= 0 {
		cfg.MaxBodyChars = 4000
	}
	if cfg.MaxGroupMembers <= 0 {
		cfg.MaxGroupMembers = 256
	}
	return &Service{pool: pool, pub: pub, log: log, cfg: cfg}
}

func (s *Service) Pool() *pgxpool.Pool { return s.pool }

// publish delivers events after commit. It is detached from the caller's
// context so a disconnecting client cannot cancel delivery to others.
func (s *Service) publish(ctx context.Context, events []protocol.Event, recipients []uuid.UUID) {
	if len(events) == 0 || len(recipients) == 0 {
		return
	}
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for _, ev := range events {
		if err := s.pub.Publish(pctx, Delivery{Event: ev, Recipients: recipients}); err != nil {
			s.log.Warn("live publish failed; clients will recover via sync",
				"conversation_id", ev.ConversationID, "seq", ev.Seq, "err", err)
			if s.OnPublishError != nil {
				s.OnPublishError()
			}
		}
	}
}

type convRow struct {
	ID      uuid.UUID
	Type    string
	LastSeq int64
	Deleted bool
}

// lockConv takes the conversation row lock. All writers that allocate a
// sequence number go through here first, so lock order is always
// conversation -> members/messages.
func lockConv(ctx context.Context, tx pgx.Tx, id uuid.UUID) (convRow, error) {
	c := convRow{ID: id}
	err := tx.QueryRow(ctx, `SELECT type, last_seq, deleted_at IS NOT NULL FROM conversations WHERE id = $1 FOR UPDATE`, id).
		Scan(&c.Type, &c.LastSeq, &c.Deleted)
	if errors.Is(err, pgx.ErrNoRows) {
		return c, ErrNotAMember
	}
	return c, err
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// activeRole returns the user's role, or "" if not an active member.
func activeRole(ctx context.Context, q querier, conv, user uuid.UUID) (string, error) {
	var role string
	err := q.QueryRow(ctx, `SELECT role FROM members WHERE conversation_id = $1 AND user_id = $2 AND left_at IS NULL`, conv, user).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return role, err
}

func activeMembers(ctx context.Context, q querier, conv uuid.UUID) ([]uuid.UUID, error) {
	rows, err := q.Query(ctx, `SELECT user_id FROM members WHERE conversation_id = $1 AND left_at IS NULL ORDER BY joined_at, user_id`, conv)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

// nextSeq advances the conversation counter. The caller must hold the row
// lock (lockConv); a rollback also rolls back the increment, so sequences
// stay gapless.
func nextSeq(ctx context.Context, tx pgx.Tx, conv uuid.UUID) (int64, error) {
	var seq int64
	err := tx.QueryRow(ctx, `UPDATE conversations SET last_seq = last_seq + 1 WHERE id = $1 RETURNING last_seq`, conv).Scan(&seq)
	return seq, err
}

type eventSpec struct {
	Type      string
	Actor     *uuid.UUID
	MessageID *uuid.UUID
	Payload   any
}

const eventColumns = `id, conversation_id, seq, type, actor_id, message_id, payload, created_at`

func scanEvent(row pgx.Row, ev *protocol.Event) error {
	var payload []byte
	if err := row.Scan(&ev.EventID, &ev.ConversationID, &ev.Seq, &ev.Type, &ev.ActorID, &ev.MessageID, &payload, &ev.CreatedAt); err != nil {
		return err
	}
	ev.Payload = json.RawMessage(payload)
	ev.CreatedAt = ev.CreatedAt.UTC()
	return nil
}

// insertEvent writes an event row with an already-allocated seq and returns
// the committed-to-be row as the client will see it.
func insertEvent(ctx context.Context, tx pgx.Tx, conv uuid.UUID, seq int64, spec eventSpec) (protocol.Event, error) {
	payload, err := json.Marshal(spec.Payload)
	if err != nil {
		return protocol.Event{}, err
	}
	var ev protocol.Event
	err = scanEvent(tx.QueryRow(ctx, `INSERT INTO events (conversation_id, seq, type, actor_id, message_id, payload)
		VALUES ($1, $2, $3, $4, $5, $6) RETURNING `+eventColumns, conv, seq, spec.Type, spec.Actor, spec.MessageID, payload), &ev)
	return ev, err
}

func appendEvent(ctx context.Context, tx pgx.Tx, conv uuid.UUID, spec eventSpec) (protocol.Event, error) {
	seq, err := nextSeq(ctx, tx, conv)
	if err != nil {
		return protocol.Event{}, err
	}
	return insertEvent(ctx, tx, conv, seq, spec)
}

// outcome is what a conversation mutation produced.
type outcome struct {
	events []protocol.Event
	// extra recipients beyond the active members after the change (e.g. a
	// removed member, who must learn about their own removal).
	extra []uuid.UUID
}

// mutateConv runs fn under the conversation lock, then publishes the
// resulting events to active members (plus extras) after commit.
func (s *Service) mutateConv(ctx context.Context, conv uuid.UUID, fn func(tx pgx.Tx, c convRow) (*outcome, error)) (*outcome, error) {
	var out *outcome
	var recipients []uuid.UUID
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		c, err := lockConv(ctx, tx, conv)
		if err != nil {
			return err
		}
		out, err = fn(tx, c)
		if err != nil || out == nil || len(out.events) == 0 {
			return err
		}
		recipients, err = activeMembers(ctx, tx, conv)
		if err != nil {
			return err
		}
		recipients = union(recipients, out.extra)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out != nil {
		s.publish(ctx, out.events, recipients)
	}
	return out, nil
}

func union(a, b []uuid.UUID) []uuid.UUID {
	seen := make(map[uuid.UUID]bool, len(a)+len(b))
	out := make([]uuid.UUID, 0, len(a)+len(b))
	for _, list := range [][]uuid.UUID{a, b} {
		for _, id := range list {
			if !seen[id] {
				seen[id] = true
				out = append(out, id)
			}
		}
	}
	return out
}

func ptr[T any](v T) *T { return &v }
