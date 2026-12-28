package chat

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"chatserver/internal/protocol"
)

const (
	ReceiptDelivered = "delivered"
	ReceiptRead      = "read"
)

// Receipt records that user has received ("delivered") or read ("read") a
// message. Receipts are monotonic per (message, user): read implies
// delivered, and a receipt that would not advance the state is a no-op, so
// duplicates and out-of-order arrivals produce no extra events.
func (s *Service) Receipt(ctx context.Context, user, conv, msg uuid.UUID, kind string) (MutationResult, error) {
	if kind != ReceiptDelivered && kind != ReceiptRead {
		return MutationResult{}, badRequest("kind must be 'delivered' or 'read'")
	}
	var res MutationResult
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		if _, err := s.requireLive(ctx, tx, c, user); err != nil {
			return nil, err
		}
		var sender uuid.UUID
		var msgSeq int64
		err := tx.QueryRow(ctx, `SELECT sender_id, seq FROM messages WHERE id = $1 AND conversation_id = $2`, msg, conv).Scan(&sender, &msgSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrMessageNotFound
		}
		if err != nil {
			return nil, err
		}
		if sender == user {
			return nil, badRequest("cannot send a receipt for your own message")
		}

		var delivered, read *time.Time
		err = tx.QueryRow(ctx, `SELECT delivered_at, read_at FROM receipts WHERE message_id = $1 AND user_id = $2`, msg, user).Scan(&delivered, &read)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, err
		}
		if read != nil || (kind == ReceiptDelivered && delivered != nil) {
			res.Noop = true
			return nil, nil
		}
		q := `INSERT INTO receipts (message_id, user_id, delivered_at) VALUES ($1, $2, now())
			ON CONFLICT (message_id, user_id) DO NOTHING`
		if kind == ReceiptRead {
			q = `INSERT INTO receipts (message_id, user_id, delivered_at, read_at) VALUES ($1, $2, now(), now())
				ON CONFLICT (message_id, user_id) DO UPDATE SET read_at = now(),
					delivered_at = COALESCE(receipts.delivered_at, now())`
		}
		if _, err := tx.Exec(ctx, q, msg, user); err != nil {
			return nil, err
		}
		p := protocol.ReceiptPayload{UserID: user, MessageSeq: msgSeq}
		if err := tx.QueryRow(ctx, `SELECT count(delivered_at), count(read_at) FROM receipts WHERE message_id = $1`, msg).
			Scan(&p.DeliveredCount, &p.ReadCount); err != nil {
			return nil, err
		}
		ev, err := appendEvent(ctx, tx, conv, eventSpec{Type: kind, Actor: &user, MessageID: &msg, Payload: p})
		if err != nil {
			return nil, err
		}
		res.EventID, res.Seq = &ev.EventID, ev.Seq
		return &outcome{events: []protocol.Event{ev}}, nil
	})
	return res, err
}

type UserReceipt struct {
	UserID      uuid.UUID  `json:"user_id"`
	DeliveredAt *time.Time `json:"delivered_at,omitempty"`
	ReadAt      *time.Time `json:"read_at,omitempty"`
}

type ReceiptSummary struct {
	MessageID      uuid.UUID     `json:"message_id"`
	DeliveredCount int           `json:"delivered_count"`
	ReadCount      int           `json:"read_count"`
	Receipts       []UserReceipt `json:"receipts"`
}

// Receipts aggregates receipts for one message (members only).
func (s *Service) Receipts(ctx context.Context, user, conv, msg uuid.UUID) (ReceiptSummary, error) {
	if err := s.requireReadable(ctx, user, conv); err != nil {
		return ReceiptSummary{}, err
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM messages WHERE id = $1 AND conversation_id = $2)`, msg, conv).Scan(&exists); err != nil {
		return ReceiptSummary{}, err
	}
	if !exists {
		return ReceiptSummary{}, ErrMessageNotFound
	}
	rows, err := s.pool.Query(ctx, `SELECT user_id, delivered_at, read_at FROM receipts WHERE message_id = $1 ORDER BY user_id`, msg)
	if err != nil {
		return ReceiptSummary{}, err
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (UserReceipt, error) {
		var u UserReceipt
		err := r.Scan(&u.UserID, &u.DeliveredAt, &u.ReadAt)
		return u, err
	})
	if err != nil {
		return ReceiptSummary{}, err
	}
	sum := ReceiptSummary{MessageID: msg, Receipts: list}
	for _, u := range list {
		if u.DeliveredAt != nil {
			sum.DeliveredCount++
		}
		if u.ReadAt != nil {
			sum.ReadCount++
		}
	}
	return sum, nil
}
