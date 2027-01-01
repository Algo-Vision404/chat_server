package client_test

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/app"
	"chatserver/internal/chat"
	"chatserver/internal/client"
	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
	"chatserver/internal/testutil"
)

type removal struct {
	conv uuid.UUID
	code string
}

type tclient struct {
	t       *testing.T
	c       *client.Client
	store   *client.MemoryStore
	mu      sync.Mutex
	events  []protocol.Event
	evCh    chan protocol.Event
	removed chan removal
	cancel  context.CancelFunc
	done    chan struct{}
}

func startClient(t *testing.T, url, token string, store *client.MemoryStore, mutate func(*client.Options)) *tclient {
	t.Helper()
	if store == nil {
		store = client.NewMemoryStore()
	}
	tc := &tclient{t: t, store: store, evCh: make(chan protocol.Event, 4096), removed: make(chan removal, 64), done: make(chan struct{})}
	opts := client.Options{
		URL: url, Token: client.StaticToken(token), Store: store,
		OnEvent: func(ev protocol.Event) {
			tc.mu.Lock()
			tc.events = append(tc.events, ev)
			tc.mu.Unlock()
			tc.evCh <- ev
		},
		OnRemoved:      func(conv uuid.UUID, code string) { tc.removed <- removal{conv, code} },
		RequestTimeout: 300 * time.Millisecond,
		MinBackoff:     20 * time.Millisecond,
		MaxBackoff:     200 * time.Millisecond,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if mutate != nil {
		mutate(&opts)
	}
	tc.c = client.New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	tc.cancel = cancel
	go func() { defer close(tc.done); _ = tc.c.Run(ctx) }()
	t.Cleanup(tc.stop)
	return tc
}

func (tc *tclient) stop() {
	tc.cancel()
	<-tc.done
}

func (tc *tclient) waitCursor(conv uuid.UUID, seq int64, timeout time.Duration) {
	tc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if tc.c.Cursor(conv) >= seq {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	tc.t.Fatalf("cursor for %s = %d, want %d", conv, tc.c.Cursor(conv), seq)
}

func (tc *tclient) waitStat(name string, get func(client.Stats) int64, want int64, timeout time.Duration) {
	tc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if get(tc.c.Stats()) >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	tc.t.Fatalf("%s = %d, want >= %d (stats %+v)", name, get(tc.c.Stats()), want, tc.c.Stats())
}

func (tc *tclient) seqs(conv uuid.UUID) []int64 {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	var out []int64
	for _, ev := range tc.events {
		if ev.ConversationID == conv {
			out = append(out, ev.Seq)
		}
	}
	return out
}

func (tc *tclient) waitRemoved(conv uuid.UUID, code string, timeout time.Duration) {
	tc.t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case r := <-tc.removed:
			if r.conv == conv {
				if r.code != code {
					tc.t.Fatalf("removed %s with code %q, want %q", conv, r.code, code)
				}
				if _, ok := tc.store.Get(conv); ok {
					tc.t.Fatal("cursor not dropped")
				}
				return
			}
		case <-deadline:
			tc.t.Fatalf("conversation %s never removed", conv)
		}
	}
}

type world struct {
	s    *testserver.Server
	fp   *chat.FaultyPublisher
	a, b testserver.User
	dm   uuid.UUID
}

func newWorld(t *testing.T, mutate func(*config.Config)) *world {
	t.Helper()
	w := &world{}
	w.s = testserver.Start(t, mutate, app.WithPublisherWrapper(func(next chat.Publisher) chat.Publisher {
		w.fp = chat.NewFaultyPublisher(next)
		return w.fp
	}))
	w.a, w.b = w.s.Signup("alice"), w.s.Signup("bob")
	dm, _, err := testutil.DM(context.Background(), w.s.App.Chat, w.a.ID, w.b.ID)
	if err != nil {
		t.Fatal(err)
	}
	w.dm = dm.ID
	return w
}

func (w *world) send(t *testing.T, id string) chat.SendResult {
	t.Helper()
	r, err := w.s.App.Chat.Send(context.Background(), w.a.ID, w.dm, id, "msg "+id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// GATE (Task 6): a publish dropped on a quiet conversation (no later event
// to reveal a gap) is recovered within one heartbeat interval, on the same
// connection.
func TestQuietConversationDroppedPublishRecoveredWithinHeartbeat(t *testing.T) {
	const interval = 500 * time.Millisecond
	w := newWorld(t, func(c *config.Config) {
		c.WatermarkInterval = interval
		c.SnapshotInterval = time.Hour // only incremental frames can help
	})
	bob := startClient(t, w.s.WSURL, w.b.Token, nil, nil)
	bob.waitCursor(w.dm, 2, 3*time.Second)

	for round := 1; round <= 3; round++ {
		w.fp.Set(chat.Drop, 1)
		r := w.send(t, "quiet-"+string(rune('0'+round)))
		committed := time.Now()
		if d := w.fp.Dropped(); len(d) != round || d[round-1].Seq != r.Seq {
			t.Fatalf("round %d: publish was not dropped: %+v", round, d)
		}
		bob.waitCursor(w.dm, r.Seq, interval+400*time.Millisecond)
		took := time.Since(committed)
		t.Logf("round %d: seq %d recovered %s after commit (interval %s)", round, r.Seq, took.Round(time.Millisecond), interval)
		if took > interval+250*time.Millisecond {
			t.Fatalf("recovery took %s, want within one heartbeat interval (%s) plus sync round trip", took, interval)
		}
	}
	st := bob.c.Stats()
	if st.Connects != 1 || st.StaleReconnects != 0 {
		t.Fatalf("recovery used a reconnect: %+v", st)
	}
	if got := bob.seqs(w.dm); len(got) != 5 {
		t.Fatalf("bob applied seqs %v, want 1..5 once each", got)
	}
}

func TestReconnectAfterMissedPublishRestoresViaReady(t *testing.T) {
	w := newWorld(t, func(c *config.Config) {
		c.WatermarkInterval = time.Hour // no heartbeats: only ready can help
		c.SnapshotInterval = time.Hour
	})
	store := client.NewMemoryStore()
	bob := startClient(t, w.s.WSURL, w.b.Token, store, func(o *client.Options) { o.StaleTimeout = time.Hour })
	bob.waitCursor(w.dm, 2, 3*time.Second)

	w.fp.Set(chat.Drop, 1)
	r := w.send(t, "missed")
	time.Sleep(300 * time.Millisecond)
	if got := bob.c.Cursor(w.dm); got != 2 {
		t.Fatalf("cursor = %d before reconnect; event should have been missed", got)
	}
	bob.c.ForceReconnect()
	bob.waitCursor(w.dm, r.Seq, 3*time.Second)
	if st := bob.c.Stats(); st.Readies != 2 {
		t.Fatalf("stats = %+v, want 2 readies", st)
	}

	// Offline client: stop it, miss several messages, restart with the
	// same cursor store. Each event is applied exactly once.
	bob.stop()
	var last int64
	for i := 0; i < 5; i++ {
		last = w.send(t, uuid.NewString()).Seq
	}
	bob2 := startClient(t, w.s.WSURL, w.b.Token, store, func(o *client.Options) { o.StaleTimeout = time.Hour })
	bob2.waitCursor(w.dm, last, 3*time.Second)
	got := bob2.seqs(w.dm)
	want := []int64{4, 5, 6, 7, 8}
	if len(got) != len(want) {
		t.Fatalf("restarted client applied %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("restarted client applied %v, want %v", got, want)
		}
	}
}

func TestLiveGapTriggersSyncAndEventsApplyInOrder(t *testing.T) {
	w := newWorld(t, func(c *config.Config) {
		c.WatermarkInterval = time.Hour
		c.SnapshotInterval = time.Hour
	})
	bob := startClient(t, w.s.WSURL, w.b.Token, nil, func(o *client.Options) { o.StaleTimeout = time.Hour })
	bob.waitCursor(w.dm, 2, 3*time.Second)

	w.fp.Set(chat.Drop, 1)
	w.send(t, "dropped") // seq 3, lost
	w.send(t, "arrives") // seq 4, live -> gap
	bob.waitCursor(w.dm, 4, 2*time.Second)
	got := bob.seqs(w.dm)
	if len(got) != 4 || got[2] != 3 || got[3] != 4 {
		t.Fatalf("applied %v, want 1,2,3,4", got)
	}
	if st := bob.c.Stats(); st.Gaps < 1 || st.Connects != 1 {
		t.Fatalf("stats = %+v, want a detected gap and no reconnect", st)
	}
}

func TestMultiPageWatermarks250Conversations(t *testing.T) {
	s := testserver.Start(t, nil)
	u := s.Signup("alice")
	_, err := s.DB.Pool.Exec(context.Background(), `
		WITH c AS (
			INSERT INTO conversations (type, title, created_by, last_seq)
			SELECT 'group', 'g' || i, $1::uuid, 1 FROM generate_series(1, $2::int) AS i RETURNING id
		), m AS (
			INSERT INTO members (conversation_id, user_id, role) SELECT id, $1::uuid, 'owner' FROM c
		)
		INSERT INTO events (conversation_id, seq, type, actor_id, payload)
		SELECT id, 1, 'member_join', $1::uuid, jsonb_build_object('user_id', $1::uuid, 'role', 'owner') FROM c`, u.ID, 250)
	if err != nil {
		t.Fatal(err)
	}
	c := startClient(t, s.WSURL, u.Token, nil, nil)
	deadline := time.Now().Add(10 * time.Second)
	for {
		all := c.store.All()
		synced := 0
		for _, seq := range all {
			if seq == 1 {
				synced++
			}
		}
		if synced == 250 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("synced %d of 250 conversations (stats %+v)", synced, c.c.Stats())
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Coalescing: ready (3 pages) plus periodic snapshots must not cause
	// more than one sync per conversation.
	time.Sleep(800 * time.Millisecond) // let a full snapshot pass
	if st := c.c.Stats(); st.SyncRequests != 250 || st.Applied != 250 {
		t.Fatalf("stats = %+v, want exactly 250 syncs and 250 applied events", st)
	}
}

func TestStaleConnectionTriggersReconnect(t *testing.T) {
	w := newWorld(t, nil) // 200ms heartbeat -> 500ms stale timeout
	proxy, url := w.s.NewProxy(t)
	bob := startClient(t, url, w.b.Token, nil, nil)
	bob.waitStat("readies", func(s client.Stats) int64 { return s.Readies }, 1, 3*time.Second)

	frozeAt := time.Now()
	proxy.FreezeAll()
	bob.waitStat("readies", func(s client.Stats) int64 { return s.Readies }, 2, 3*time.Second)
	took := time.Since(frozeAt)
	st := bob.c.Stats()
	if st.StaleReconnects != 1 {
		t.Fatalf("stats = %+v, want 1 stale reconnect", st)
	}
	stale := protocol.StaleTimeout(w.s.Cfg.WatermarkInterval)
	if took < stale || took > stale+time.Second {
		t.Fatalf("reconnected %s after freeze, want just over %s", took, stale)
	}
	// The new connection works.
	r := w.send(t, "after-reconnect")
	bob.waitCursor(w.dm, r.Seq, 2*time.Second)
}

func TestRemovedAndDeletedConversations(t *testing.T) {
	w := newWorld(t, nil) // full snapshot every 600ms
	ctx := context.Background()
	group := func(title string) uuid.UUID {
		g, err := testutil.Group(ctx, w.s.App.Chat, w.a.ID, title, []uuid.UUID{w.b.ID})
		if err != nil {
			t.Fatal(err)
		}
		return g.ID
	}
	removedLive, deleted, removedOffline := group("live"), group("deleted"), group("offline")
	store := client.NewMemoryStore()
	bob := startClient(t, w.s.WSURL, w.b.Token, store, nil)
	for _, g := range []uuid.UUID{removedLive, deleted, removedOffline} {
		bob.waitCursor(g, 2, 3*time.Second)
	}

	// Removed while connected: bob's own member_leave arrives live.
	if err := w.s.App.Chat.RemoveMember(ctx, w.a.ID, removedLive, w.b.ID); err != nil {
		t.Fatal(err)
	}
	bob.waitRemoved(removedLive, protocol.ErrNotAMember, 2*time.Second)

	// Deleted while connected: no event; the next full snapshot omits it,
	// the confirming sync answers "gone".
	if err := w.s.App.Chat.DeleteConversation(ctx, w.a.ID, deleted); err != nil {
		t.Fatal(err)
	}
	bob.waitRemoved(deleted, protocol.ErrGone, 3*time.Second)

	// Removed while offline: ready omits it, sync answers not_a_member.
	bob.stop()
	if err := w.s.App.Chat.RemoveMember(ctx, w.a.ID, removedOffline, w.b.ID); err != nil {
		t.Fatal(err)
	}
	bob2 := startClient(t, w.s.WSURL, w.b.Token, store, nil)
	bob2.waitRemoved(removedOffline, protocol.ErrNotAMember, 3*time.Second)

	all := store.All()
	if len(all) != 1 || all[w.dm] == 0 {
		t.Fatalf("remaining cursors = %v, want only the DM", all)
	}
}

func TestClientSendAckAndNonRetryableError(t *testing.T) {
	w := newWorld(t, nil)
	alice := startClient(t, w.s.WSURL, w.a.Token, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ack, err := alice.c.Send(ctx, w.dm, "hello")
	if err != nil || ack.Seq != 3 {
		t.Fatalf("send = %+v, %v", ack, err)
	}
	_, err = alice.c.Send(ctx, uuid.New(), "nowhere")
	if se, ok := err.(*client.ServerError); !ok || se.Code != protocol.ErrNotAMember {
		t.Fatalf("err = %v, want not_a_member", err)
	}
}
