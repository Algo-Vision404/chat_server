package chat_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/chat"
	"chatserver/internal/testutil"
)

type recorder struct {
	mu         sync.Mutex
	deliveries []chat.Delivery
}

func (r *recorder) Publish(_ context.Context, d chat.Delivery) error {
	r.mu.Lock()
	r.deliveries = append(r.deliveries, d)
	r.mu.Unlock()
	return nil
}

func (r *recorder) all() []chat.Delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]chat.Delivery(nil), r.deliveries...)
}

type notes struct {
	mu   sync.Mutex
	sent map[uuid.UUID][][]byte
}

func (n *notes) Notify(_ context.Context, user uuid.UUID, frame []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.sent == nil {
		n.sent = map[uuid.UUID][][]byte{}
	}
	n.sent[user] = append(n.sent[user], frame)
}

func (n *notes) count(user uuid.UUID) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.sent[user])
}

type env struct {
	t     *testing.T
	svc   *chat.Service
	pool  *pgxpool.Pool
	pub   *recorder
	notes *notes
	ctx   context.Context
}

func newEnv(t *testing.T) *env {
	tdb := testutil.NewDB(t)
	pub := &recorder{}
	n := &notes{}
	svc := chat.NewService(tdb.Pool, pub, slog.Default(), chat.Config{})
	svc.Notifier = n
	return &env{t: t, svc: svc, pool: tdb.Pool, pub: pub, notes: n, ctx: context.Background()}
}

func newEnvWithPublisher(t *testing.T, pub chat.Publisher) *env {
	tdb := testutil.NewDB(t)
	return &env{t: t, svc: chat.NewService(tdb.Pool, pub, slog.Default(), chat.Config{}), pool: tdb.Pool, ctx: context.Background()}
}

func (e *env) user(name string) uuid.UUID {
	e.t.Helper()
	var id uuid.UUID
	if err := e.pool.QueryRow(e.ctx, `INSERT INTO users (username) VALUES ($1) RETURNING id`, name).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) group(owner uuid.UUID, members ...uuid.UUID) uuid.UUID {
	e.t.Helper()
	c, err := testutil.Group(e.ctx, e.svc, owner, "group", members)
	if err != nil {
		e.t.Fatal(err)
	}
	return c.ID
}

// assertGapless checks events for conv are exactly 1..last_seq.
func (e *env) assertGapless(conv uuid.UUID) int64 {
	e.t.Helper()
	var lastSeq, n, minSeq, maxSeq int64
	if err := e.pool.QueryRow(e.ctx, `SELECT last_seq FROM conversations WHERE id = $1`, conv).Scan(&lastSeq); err != nil {
		e.t.Fatal(err)
	}
	if err := e.pool.QueryRow(e.ctx, `SELECT count(*), COALESCE(min(seq),0), COALESCE(max(seq),0) FROM events WHERE conversation_id = $1`, conv).
		Scan(&n, &minSeq, &maxSeq); err != nil {
		e.t.Fatal(err)
	}
	if n != lastSeq || maxSeq != lastSeq || (n > 0 && minSeq != 1) {
		e.t.Fatalf("sequence not gapless: count=%d min=%d max=%d last_seq=%d", n, minSeq, maxSeq, lastSeq)
	}
	return lastSeq
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(e.ctx, sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func wantErr(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
}
