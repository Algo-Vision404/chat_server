package presence_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/broker"
	"chatserver/internal/chat"
	"chatserver/internal/presence"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

// recBroker records presence frames per topic. Publishing can be held
// behind a gate (to build a backlog) or made to fail (to force retries).
type recBroker struct {
	gate     chan struct{} // Publish waits until closed
	fail     atomic.Bool
	attempts atomic.Int64

	mu       sync.Mutex
	frames   map[string][]protocol.Presence
	failed   []protocol.Presence
	received chan struct{}
}

func newRecBroker() *recBroker {
	g := make(chan struct{})
	close(g)
	return &recBroker{gate: g, frames: map[string][]protocol.Presence{}, received: make(chan struct{}, 1)}
}

func (b *recBroker) Publish(_ context.Context, topic string, payload []byte) error {
	<-b.gate
	b.attempts.Add(1)
	var p protocol.Presence
	_ = json.Unmarshal(payload, &p)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fail.Load() {
		b.failed = append(b.failed, p)
		return errors.New("injected publish failure")
	}
	b.frames[topic] = append(b.frames[topic], p)
	select {
	case b.received <- struct{}{}:
	default:
	}
	return nil
}

func (b *recBroker) Subscribe(string, broker.Handler) func() { return func() {} }
func (b *recBroker) Close() error                            { return nil }

func (b *recBroker) seen(viewer uuid.UUID) []protocol.Presence {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]protocol.Presence(nil), b.frames[broker.UserTopic(viewer)]...)
}

func (b *recBroker) failedStatuses() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, len(b.failed))
	for i, p := range b.failed {
		out[i] = p.Status
	}
	return out
}

type nopPublisher struct{}

func (nopPublisher) Publish(context.Context, chat.Delivery) error { return nil }

type qenv struct {
	pool *pgxpool.Pool
	b    *recBroker
	svc  *presence.Service
}

func newQueueEnv(t *testing.T, cfg presence.Config) *qenv {
	t.Helper()
	tdb := testutil.NewDB(t)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	b := newRecBroker()
	svc := presence.New(tdb.Pool, chat.NewService(tdb.Pool, nopPublisher{}, quiet, chat.Config{}), b, quiet, cfg)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = svc.Close(ctx)
	})
	return &qenv{pool: tdb.Pool, b: b, svc: svc}
}

// pairs creates a watcher and n users, each sharing a DM with the watcher.
func (e *qenv) pairs(t *testing.T, n int) (uuid.UUID, []uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	var watcher uuid.UUID
	if err := e.pool.QueryRow(ctx, `INSERT INTO users (username) VALUES ('watcher') RETURNING id`).Scan(&watcher); err != nil {
		t.Fatal(err)
	}
	_, err := e.pool.Exec(ctx, `
		WITH u AS (
			INSERT INTO users (username) SELECT 'user' || i FROM generate_series(1, $1::int) AS i RETURNING id
		), c AS (
			INSERT INTO conversations (type, dm_key, created_by)
			SELECT 'dm', $2::text || ':' || u.id::text, u.id FROM u RETURNING id, created_by
		), m AS (
			INSERT INTO members (conversation_id, user_id, role) SELECT id, created_by, 'member' FROM c
		)
		INSERT INTO members (conversation_id, user_id, role) SELECT id, $2::uuid, 'member' FROM c`, n, watcher)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := e.pool.Query(ctx, `SELECT id FROM users WHERE username LIKE 'user%' ORDER BY username`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var users []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		_ = rows.Scan(&id)
		users = append(users, id)
	}
	if len(users) != n {
		t.Fatalf("created %d users, want %d", len(users), n)
	}
	return watcher, users
}

func statusesFrom(frames []protocol.Presence, user uuid.UUID) []string {
	var out []string
	for _, f := range frames {
		if f.UserID == user {
			out = append(out, f.Status)
		}
	}
	return out
}

// The old queue was a 4,096-entry channel that dropped updates when full.
// 4,500 users coming online while delivery is stalled must all be
// delivered once it resumes.
func TestNoPresenceUpdatesDroppedUnderBacklog(t *testing.T) {
	e := newQueueEnv(t, presence.Config{AwayAfter: time.Hour, Grace: time.Hour})
	const n = 4500
	watcher, users := e.pairs(t, n)

	e.b.gate = make(chan struct{}) // stall delivery
	for i, u := range users {
		e.svc.Connect(u, uint64(i+1))
	}
	close(e.b.gate)

	deadline := time.Now().Add(90 * time.Second)
	for {
		online := map[uuid.UUID]bool{}
		for _, f := range e.b.seen(watcher) {
			if f.Status == protocol.PresenceOnline {
				online[f.UserID] = true
			}
		}
		if len(online) == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("watcher saw %d of %d users come online", len(online), n)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Changes made while delivery is stalled collapse to the user's latest
// status: the audience gets the in-flight one and the final one, not every
// intermediate flap.
func TestFlappingUserCoalescesToLatestStatus(t *testing.T) {
	e := newQueueEnv(t, presence.Config{AwayAfter: time.Hour, Grace: 20 * time.Millisecond})
	watcher, users := e.pairs(t, 1)
	x := users[0]

	e.b.gate = make(chan struct{})
	e.svc.Connect(x, 1) // "online" is taken by the dispatcher and stalls
	time.Sleep(50 * time.Millisecond)
	for i := uint64(1); i <= 10; i++ {
		e.svc.Disconnect(x, i)
		time.Sleep(60 * time.Millisecond) // grace passes: offline
		e.svc.Connect(x, i+1)             // back online
	}
	e.svc.Disconnect(x, 11)
	time.Sleep(60 * time.Millisecond) // final status: offline
	close(e.b.gate)

	deadline := time.Now().Add(5 * time.Second)
	for {
		got := statusesFrom(e.b.seen(watcher), x)
		if len(got) >= 2 {
			time.Sleep(200 * time.Millisecond) // nothing else may follow
			got = statusesFrom(e.b.seen(watcher), x)
			if len(got) != 2 || got[0] != protocol.PresenceOnline || got[1] != protocol.PresenceOffline {
				t.Fatalf("watcher saw %v, want [online offline] (21 changes coalesced)", got)
			}
			if last := e.b.seen(watcher)[1]; last.LastSeen == nil {
				t.Fatal("final offline frame has no last_seen")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("watcher saw %v", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestFailedPresenceDeliveryIsRetried(t *testing.T) {
	e := newQueueEnv(t, presence.Config{AwayAfter: time.Hour, Grace: time.Hour, RetryBase: 20 * time.Millisecond, RetryMax: 100 * time.Millisecond})
	watcher, users := e.pairs(t, 1)

	e.b.fail.Store(true)
	e.svc.Connect(users[0], 1)
	for deadline := time.Now().Add(5 * time.Second); len(e.b.failedStatuses()) < 3; {
		if time.Now().After(deadline) {
			t.Fatalf("only %d delivery attempts while failing", len(e.b.failedStatuses()))
		}
		time.Sleep(10 * time.Millisecond)
	}
	e.b.fail.Store(false)
	select {
	case <-e.b.received:
	case <-time.After(2 * time.Second):
		t.Fatal("online was never delivered after the broker recovered")
	}
	if got := statusesFrom(e.b.seen(watcher), users[0]); len(got) != 1 || got[0] != protocol.PresenceOnline {
		t.Fatalf("watcher saw %v, want [online]", got)
	}
}

// A retry never delivers a status that a newer one has replaced.
func TestSupersededPresenceRetryIsNotDelivered(t *testing.T) {
	e := newQueueEnv(t, presence.Config{AwayAfter: time.Hour, Grace: 20 * time.Millisecond, RetryBase: 20 * time.Millisecond, RetryMax: 50 * time.Millisecond})
	watcher, users := e.pairs(t, 1)
	x := users[0]

	e.b.fail.Store(true)
	e.svc.Connect(x, 1) // online: fails, retrying
	time.Sleep(60 * time.Millisecond)
	e.svc.Disconnect(x, 1) // offline after the grace period: also fails
	for deadline := time.Now().Add(5 * time.Second); ; {
		failed := e.b.failedStatuses()
		if len(failed) > 0 && failed[len(failed)-1] == protocol.PresenceOffline {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("offline never attempted; failed attempts %v", failed)
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.b.fail.Store(false)
	time.Sleep(400 * time.Millisecond) // several retry periods

	got := statusesFrom(e.b.seen(watcher), x)
	if len(got) != 1 || got[0] != protocol.PresenceOffline {
		t.Fatalf("watcher saw %v, want only [offline]: the superseded online must not be delivered", got)
	}
}
