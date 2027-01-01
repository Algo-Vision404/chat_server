package chat

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"chatserver/internal/protocol"
)

const (
	ReceiptDelivered = "delivered"
	ReceiptRead      = "read"
)

// Receipt moves user's delivered or read marker in conv: "I have received
// (or read) every message from others up to seq upToSeq". If msg is set,
// its seq is the target instead.
//
// The target is clamped to the latest message from someone else at or
// below it, so marking "up to the newest event" (which may itself be a
// receipt) never creates another event. Markers only move forward: a
// receipt that would not advance them is a no-op. Read implies delivered.
//
// One event per advance replaces one event per message per reader: reading
// 50 new messages in a group is a single event, not 50.
func (s *Service) Receipt(ctx context.Context, user, conv uuid.UUID, kind string, upToSeq int64, msg uuid.UUID) (MutationResult, error) {
	if kind != ReceiptDelivered && kind != ReceiptRead {
		return MutationResult{}, badRequest("kind must be 'delivered' or 'read'")
	}
	if msg == uuid.Nil && upToSeq <= 0 {
		return MutationResult{}, badRequest("up_to_seq (or message_id) is required")
	}
	var res MutationResult
	_, err := s.mutateConv(ctx, conv, func(tx pgx.Tx, c convRow) (*outcome, error) {
		if _, err := s.requireLive(ctx, tx, c, user); err != nil {
			return nil, err
		}
		if msg != uuid.Nil {
			err := tx.QueryRow(ctx, `SELECT seq FROM messages WHERE id = $1 AND conversation_id = $2`, msg, conv).Scan(&upToSeq)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, ErrMessageNotFound
			}
			if err != nil {
				return nil, err
			}
		}
		var target int64
		err := tx.QueryRow(ctx, `SELECT seq FROM messages WHERE conversation_id = $1 AND seq <= $2 AND sender_id <> $3
			ORDER BY seq DESC LIMIT 1`, conv, upToSeq, user).Scan(&target)
		if errors.Is(err, pgx.ErrNoRows) {
			res.Noop = true // nothing from anyone else yet
			return nil, nil
		}
		if err != nil {
			return nil, err
		}

		var delivered, read int64
		if err := tx.QueryRow(ctx, `SELECT delivered_seq, read_seq FROM members WHERE conversation_id = $1 AND user_id = $2`,
			conv, user).Scan(&delivered, &read); err != nil {
			return nil, err
		}
		current := delivered
		if kind == ReceiptRead {
			current = read
		}
		if target <= current {
			res.Noop = true
			return nil, nil
		}
		q := `UPDATE members SET delivered_seq = $3 WHERE conversation_id = $1 AND user_id = $2`
		if kind == ReceiptRead {
			q = `UPDATE members SET read_seq = $3, delivered_seq = GREATEST(delivered_seq, $3) WHERE conversation_id = $1 AND user_id = $2`
		}
		if _, err := tx.Exec(ctx, q, conv, user, target); err != nil {
			return nil, err
		}
		ev, err := appendEvent(ctx, tx, conv, eventSpec{Type: kind, Actor: &user,
			Payload: protocol.ReceiptPayload{UserID: user, UpToSeq: target}})
		if err != nil {
			return nil, err
		}
		res.EventID, res.Seq = &ev.EventID, ev.Seq
		return &outcome{events: []protocol.Event{ev}}, nil
	})
	return res, err
}

type UserReceipt struct {
	UserID    uuid.UUID `json:"user_id"`
	Delivered bool      `json:"delivered"`
	Read      bool      `json:"read"`
}

type ReceiptSummary struct {
	MessageID      uuid.UUID     `json:"message_id"`
	DeliveredCount int           `json:"delivered_count"`
	ReadCount      int           `json:"read_count"`
	Receipts       []UserReceipt `json:"receipts"`
}

// Receipts reports, for one message, which current members other than the
// sender have received and read it (members only).
func (s *Service) Receipts(ctx context.Context, user, conv, msg uuid.UUID) (ReceiptSummary, error) {
	if err := s.requireReadable(ctx, user, conv); err != nil {
		return ReceiptSummary{}, err
	}
	var seq int64
	var sender uuid.UUID
	err := s.pool.QueryRow(ctx, `SELECT seq, sender_id FROM messages WHERE id = $1 AND conversation_id = $2`, msg, conv).Scan(&seq, &sender)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReceiptSummary{}, ErrMessageNotFound
	}
	if err != nil {
		return ReceiptSummary{}, err
	}
	rows, err := s.pool.Query(ctx, `SELECT user_id, delivered_seq >= $3, read_seq >= $3 FROM members
		WHERE conversation_id = $1 AND left_at IS NULL AND user_id <> $2 ORDER BY user_id`, conv, sender, seq)
	if err != nil {
		return ReceiptSummary{}, err
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (UserReceipt, error) {
		var u UserReceipt
		err := r.Scan(&u.UserID, &u.Delivered, &u.Read)
		return u, err
	})
	if err != nil {
		return ReceiptSummary{}, err
	}
	sum := ReceiptSummary{MessageID: msg, Receipts: list}
	if sum.Receipts == nil {
		sum.Receipts = []UserReceipt{}
	}
	for _, u := range list {
		if u.Delivered {
			sum.DeliveredCount++
		}
		if u.Read {
			sum.ReadCount++
		}
	}
	return sum, nil
}
