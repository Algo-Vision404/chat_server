package typing_test

import (
	"chatserver/internal/testutil"
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
)

const (
	ttl      = 400 * time.Millisecond
	throttle = 200 * time.Millisecond
)

type fixture struct {
	s          *testserver.Server
	a, b, c    testserver.User
	ca, cb, cc *testserver.Conn
	g          uuid.UUID
}

func setup(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{}
	f.s = testserver.Start(t, func(c *config.Config) {
		c.TypingTTL, c.TypingThrottle = ttl, throttle
		c.WatermarkInterval, c.SnapshotInterval = time.Hour, time.Hour // keep sockets quiet
	})
	f.a, f.b, f.c = f.s.Signup("alice"), f.s.Signup("bob"), f.s.Signup("carol")
	g, err := testutil.Group(context.Background(), f.s.App.Chat, f.a.ID, "g", []uuid.UUID{f.b.ID, f.c.ID})
	if err != nil {
		t.Fatal(err)
	}
	f.g = g.ID
	f.ca, f.cb, f.cc = f.s.Dial(f.a.Token), f.s.Dial(f.b.Token), f.s.Dial(f.c.Token)
	for _, c := range []*testserver.Conn{f.ca, f.cb, f.cc} {
		c.NextOf(protocol.TypeReady, 2*time.Second)
	}
	return f
}

func (f *fixture) typing(c *testserver.Conn, state string) {
	c.Send(protocol.ClientFrame{Type: protocol.TypeTyping, ConversationID: f.g, State: state})
}

// collect returns typing frames received within d.
func collect(c *testserver.Conn, d time.Duration) []protocol.Typing {
	var out []protocol.Typing
	deadline := time.Now().Add(d)
	for {
		fr, err := c.TryNext(time.Until(deadline))
		if err != nil {
			return out
		}
		if fr.Type == protocol.TypeTyping {
			var ty protocol.Typing
			fr.Decode(&ty)
			out = append(out, ty)
		}
	}
}

func next(t *testing.T, c *testserver.Conn, timeout time.Duration) (protocol.Typing, time.Time) {
	t.Helper()
	var ty protocol.Typing
	c.NextOf(protocol.TypeTyping, timeout).Decode(&ty)
	return ty, time.Now()
}

func TestTypingStartReachesOtherMembersAndExpires(t *testing.T) {
	f := setup(t)
	f.typing(f.ca, "start")
	sent := time.Now()
	for _, c := range []*testserver.Conn{f.cb, f.cc} {
		ty, _ := next(t, c, time.Second)
		if ty.State != "start" || ty.UserID != f.a.ID || ty.ConversationID != f.g || ty.TTLMS != ttl.Milliseconds() {
			t.Fatalf("start frame = %+v", ty)
		}
	}
	// Without a refresh, the server sends stop after the TTL.
	ty, at := next(t, f.cb, 2*time.Second)
	if ty.State != "stop" || ty.UserID != f.a.ID {
		t.Fatalf("expiry frame = %+v", ty)
	}
	if took := at.Sub(sent); took < ttl || took > ttl+300*time.Millisecond {
		t.Fatalf("stop after %s, want ~%s", took, ttl)
	}
	// The typist never receives their own indicator.
	if got := collect(f.ca, 200*time.Millisecond); len(got) != 0 {
		t.Fatalf("typist received %+v", got)
	}
	if n := f.s.App.Typing.Active(); n != 0 {
		t.Fatalf("active entries = %d after expiry", n)
	}
}

func TestTypingThrottleAndRefresh(t *testing.T) {
	f := setup(t)
	// Keystrokes every 50ms for 700ms: starts are forwarded at most once
	// per 200ms window, and expiry keeps being pushed back.
	start := time.Now()
	for time.Since(start) < 700*time.Millisecond {
		f.typing(f.ca, "start")
		time.Sleep(50 * time.Millisecond)
	}
	got := collect(f.cb, ttl+400*time.Millisecond)
	var starts, stops int
	for _, ty := range got {
		switch ty.State {
		case "start":
			starts++
		case "stop":
			stops++
		}
	}
	// ~14 keystrokes in 700ms -> 3 or 4 forwarded starts, not 14.
	if starts < 3 || starts > 5 {
		t.Fatalf("forwarded %d starts for ~14 keystrokes, want 3-5", starts)
	}
	if stops != 1 || got[len(got)-1].State != "stop" {
		t.Fatalf("frames = %+v, want exactly one trailing stop", got)
	}
}

func TestTypingExplicitStop(t *testing.T) {
	f := setup(t)
	f.typing(f.ca, "start")
	if ty, _ := next(t, f.cb, time.Second); ty.State != "start" {
		t.Fatalf("got %+v", ty)
	}
	f.typing(f.ca, "stop")
	ty, at := next(t, f.cb, time.Second)
	if ty.State != "stop" {
		t.Fatalf("got %+v", ty)
	}
	// No second stop when the TTL would have lapsed.
	if extra := collect(f.cb, ttl+100*time.Millisecond); len(extra) != 0 {
		t.Fatalf("extra frames after explicit stop: %+v (stop at %s)", extra, at)
	}
	// A stop without a preceding start is a silent no-op.
	f.typing(f.ca, "stop")
	if extra := collect(f.cb, 150*time.Millisecond); len(extra) != 0 {
		t.Fatalf("stray stop forwarded: %+v", extra)
	}
}

// dbFingerprint hashes the full contents of every application table.
func dbFingerprint(t *testing.T, s *testserver.Server) map[string]string {
	t.Helper()
	ctx := context.Background()
	rows, err := s.DB.Pool.Query(ctx, `SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var n string
		_ = rows.Scan(&n)
		tables = append(tables, n)
	}
	rows.Close()
	out := map[string]string{}
	for _, tbl := range tables {
		var h string
		q := `SELECT md5(COALESCE(string_agg(x::text, '|' ORDER BY x::text), '')) FROM ` + pgx.Identifier{tbl}.Sanitize() + ` x`
		if err := s.DB.Pool.QueryRow(ctx, q).Scan(&h); err != nil {
			t.Fatal(err)
		}
		out[tbl] = h
	}
	return out
}

func TestTypingWritesNothingToDatabase(t *testing.T) {
	f := setup(t)
	before := dbFingerprint(t, f.s)
	for i := 0; i < 5; i++ {
		f.typing(f.ca, "start")
		f.typing(f.cb, "start")
		time.Sleep(60 * time.Millisecond)
	}
	f.typing(f.ca, "stop")
	collect(f.cc, ttl+300*time.Millisecond)

	after := dbFingerprint(t, f.s)
	if len(after) != len(before) || len(after) < 8 {
		t.Fatalf("tables: before %d, after %d", len(before), len(after))
	}
	for tbl, h := range before {
		if after[tbl] != h {
			t.Fatalf("typing changed table %s", tbl)
		}
	}
}

func TestTypingRejectsNonMembersAndBadState(t *testing.T) {
	f := setup(t)
	x := f.s.Signup("mallory")
	cx := f.s.Dial(x.Token)
	cx.NextOf(protocol.TypeReady, 2*time.Second)

	cx.Send(protocol.ClientFrame{Type: protocol.TypeTyping, ConversationID: f.g, State: "start"})
	var e protocol.Error
	cx.NextOf(protocol.TypeError, time.Second).Decode(&e)
	if e.Code != protocol.ErrNotAMember {
		t.Fatalf("non-member error = %+v", e)
	}
	if got := collect(f.cb, 200*time.Millisecond); len(got) != 0 {
		t.Fatalf("member received non-member typing: %+v", got)
	}

	f.typing(f.ca, "dancing")
	f.ca.NextOf(protocol.TypeError, time.Second).Decode(&e)
	if e.Code != protocol.ErrBadRequest {
		t.Fatalf("bad state error = %+v", e)
	}

	// After leaving, a former member is rejected too.
	if err := f.s.App.Chat.RemoveMember(context.Background(), f.c.ID, f.g, f.c.ID); err != nil {
		t.Fatal(err)
	}
	f.cc.Drain()
	f.typing(f.cc, "start")
	f.cc.NextOf(protocol.TypeError, time.Second).Decode(&e)
	if e.Code != protocol.ErrNotAMember {
		t.Fatalf("former member error = %+v", e)
	}
}
