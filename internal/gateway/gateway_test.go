package gateway_test

import (
	"chatserver/internal/testutil"
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
)

// bulkGroups creates n groups containing only owner, directly in SQL.
func bulkGroups(t *testing.T, s *testserver.Server, owner uuid.UUID, n int) {
	t.Helper()
	_, err := s.DB.Pool.Exec(context.Background(), `
		WITH c AS (
			INSERT INTO conversations (type, title, created_by, last_seq)
			SELECT 'group', 'g' || i, $1, i FROM generate_series(1, $2) AS i
			RETURNING id
		)
		INSERT INTO members (conversation_id, user_id, role) SELECT id, $1, 'owner' FROM c`, owner, n)
	if err != nil {
		t.Fatal(err)
	}
}

func dbWatermarks(t *testing.T, s *testserver.Server, user uuid.UUID) map[uuid.UUID]int64 {
	t.Helper()
	wms, err := s.App.Chat.Watermarks(context.Background(), user)
	if err != nil {
		t.Fatal(err)
	}
	out := map[uuid.UUID]int64{}
	for _, w := range wms {
		out[w.ConversationID] = w.LastSeq
	}
	return out
}

func flatten(pages []protocol.WatermarkFrame) map[uuid.UUID]int64 {
	out := map[uuid.UUID]int64{}
	for _, p := range pages {
		for _, w := range p.Watermarks {
			out[w.ConversationID] = w.LastSeq
		}
	}
	return out
}

func TestReadyIsFirstFrameAndMatchesDB(t *testing.T) {
	s := testserver.Start(t, nil)
	a, b := s.Signup("alice"), s.Signup("bob")
	if _, _, err := testutil.DM(context.Background(), s.App.Chat, a.ID, b.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := testutil.Group(context.Background(), s.App.Chat, a.ID, "team", []uuid.UUID{b.ID}); err != nil {
		t.Fatal(err)
	}

	c := s.Dial(a.Token)
	f := c.Next(2 * time.Second)
	if f.Type != protocol.TypeReady {
		t.Fatalf("first frame = %q, want ready", f.Type)
	}
	var wf protocol.WatermarkFrame
	f.Decode(&wf)
	if wf.UserID == nil || *wf.UserID != a.ID || !wf.Full || wf.HasMore || wf.Page != 0 || wf.SnapshotID == "" {
		t.Fatalf("ready = %+v", wf)
	}
	if wf.HeartbeatIntervalMS != s.Cfg.WatermarkInterval.Milliseconds() {
		t.Fatalf("heartbeat_interval_ms = %d", wf.HeartbeatIntervalMS)
	}
	got, want := flatten([]protocol.WatermarkFrame{wf}), dbWatermarks(t, s, a.ID)
	if len(got) != 2 || len(got) != len(want) {
		t.Fatalf("ready watermarks = %v, want %v", got, want)
	}
	for id, seq := range want {
		if got[id] != seq {
			t.Fatalf("conversation %s: ready last_seq %d, db %d", id, got[id], seq)
		}
	}
}

func TestWatermarkPagination250(t *testing.T) {
	s := testserver.Start(t, nil)
	a := s.Signup("alice")
	bulkGroups(t, s, a.ID, 250)

	c := s.Dial(a.Token)
	check := func(pages []protocol.WatermarkFrame) {
		t.Helper()
		if len(pages) != 3 {
			t.Fatalf("pages = %d, want 3", len(pages))
		}
		sizes := []int{100, 100, 50}
		for i, p := range pages {
			if p.Page != i || len(p.Watermarks) != sizes[i] || p.HasMore != (i < 2) || p.SnapshotID != pages[0].SnapshotID || !p.Full {
				t.Fatalf("page %d: page=%d n=%d has_more=%v snapshot=%s full=%v", i, p.Page, len(p.Watermarks), p.HasMore, p.SnapshotID, p.Full)
			}
		}
		if got := flatten(pages); len(got) != 250 {
			t.Fatalf("distinct conversations = %d, want 250", len(got))
		}
	}
	ready := c.Snapshot(protocol.TypeReady, 2*time.Second)
	check(ready)

	// The periodic full snapshot paginates the same way with a new id.
	for {
		pages := c.Snapshot(protocol.TypeWatermarks, 3*time.Second)
		if pages[0].Full {
			check(pages)
			if pages[0].SnapshotID == ready[0].SnapshotID {
				t.Fatal("snapshot id reused")
			}
			return
		}
	}
}

func TestEmptyWatermarkFramesEveryInterval(t *testing.T) {
	s := testserver.Start(t, nil)
	a, b := s.Signup("alice"), s.Signup("bob")
	if _, _, err := testutil.DM(context.Background(), s.App.Chat, a.ID, b.ID); err != nil {
		t.Fatal(err)
	}
	c := s.Dial(a.Token)
	c.Snapshot(protocol.TypeReady, 2*time.Second)

	start := time.Now()
	var empty, full int
	for i := 0; i < 6; i++ {
		var wf protocol.WatermarkFrame
		c.Next(2 * s.Cfg.WatermarkInterval).Decode(&wf) // must arrive within the interval (+slack)
		if wf.Type != protocol.TypeWatermarks {
			t.Fatalf("frame %d type %q", i, wf.Type)
		}
		if wf.Full {
			full++
			if len(wf.Watermarks) != 1 {
				t.Fatalf("full snapshot has %d watermarks, want 1", len(wf.Watermarks))
			}
		} else {
			empty++
			if wf.Watermarks == nil || len(wf.Watermarks) != 0 {
				t.Fatalf("quiet incremental frame = %s, want an empty array", f2s(wf))
			}
		}
	}
	elapsed := time.Since(start)
	// 6 frames at 200ms: roughly 1.2s; full every 600ms => 2 full, 4 empty.
	if full != 2 || empty != 4 {
		t.Fatalf("full=%d empty=%d, want 2 and 4", full, empty)
	}
	if elapsed < 1000*time.Millisecond || elapsed > 2000*time.Millisecond {
		t.Fatalf("6 frames took %s, want ~1.2s", elapsed)
	}
}

func f2s(wf protocol.WatermarkFrame) string { return strconv.Itoa(len(wf.Watermarks)) + " entries" }

func TestIncrementalWatermarksReadFromPostgres(t *testing.T) {
	s := testserver.Start(t, func(c *config.Config) { c.SnapshotInterval = time.Hour })
	a, b := s.Signup("alice"), s.Signup("bob")
	dm, _, err := testutil.DM(context.Background(), s.App.Chat, a.ID, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	other, err := testutil.Group(context.Background(), s.App.Chat, a.ID, "quiet", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := s.Dial(a.Token)
	c.Snapshot(protocol.TypeReady, 2*time.Second)

	// Bypass the broker entirely: write the event with SQL. The heartbeat
	// must still report it, because watermarks come from Postgres.
	_, err = s.DB.Pool.Exec(context.Background(), `
		WITH c AS (UPDATE conversations SET last_seq = last_seq + 1 WHERE id = $1 RETURNING last_seq)
		INSERT INTO events (conversation_id, seq, type, payload) SELECT $1, last_seq, 'member_role', '{}' FROM c`, dm.ID)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var wf protocol.WatermarkFrame
		c.NextOf(protocol.TypeWatermarks, time.Second).Decode(&wf)
		if len(wf.Watermarks) == 0 {
			continue
		}
		if len(wf.Watermarks) != 1 || wf.Watermarks[0].ConversationID != dm.ID || wf.Watermarks[0].LastSeq != 3 {
			t.Fatalf("incremental = %+v, want only dm at seq 3", wf.Watermarks)
		}
		for _, w := range wf.Watermarks {
			if w.ConversationID == other.ID {
				t.Fatal("unchanged conversation included in incremental frame")
			}
		}
		return
	}
	t.Fatal("change never reported")
}

func TestRemovedMembershipDisappearsFromWatermarks(t *testing.T) {
	s := testserver.Start(t, nil)
	owner, m := s.Signup("owner"), s.Signup("member")
	g, err := testutil.Group(context.Background(), s.App.Chat, owner.ID, "team", []uuid.UUID{m.ID})
	if err != nil {
		t.Fatal(err)
	}
	c := s.Dial(m.Token)
	if got := flatten(c.Snapshot(protocol.TypeReady, 2*time.Second)); len(got) != 1 {
		t.Fatalf("ready = %v", got)
	}
	if err := s.App.Chat.RemoveMember(context.Background(), owner.ID, g.ID, m.ID); err != nil {
		t.Fatal(err)
	}
	for {
		pages := c.Snapshot(protocol.TypeWatermarks, 2*time.Second)
		got := flatten(pages)
		// Watermarks use membership at send time, so neither incremental
		// nor full frames may mention the conversation after removal.
		if _, ok := got[g.ID]; ok {
			t.Fatalf("removed conversation still in watermarks (full=%v)", pages[0].Full)
		}
		if pages[0].Full {
			if len(got) != 0 {
				t.Fatalf("full snapshot = %v, want empty", got)
			}
			return
		}
	}
}

func TestUnauthenticatedHandshakeRejected(t *testing.T) {
	s := testserver.Start(t, nil)
	u := s.Signup("alice")

	cases := map[string]*websocket.DialOptions{
		"no token":  {Subprotocols: []string{protocol.Subprotocol}},
		"bad token": testserver.DialOptions("not-a-token"),
	}
	for name, opts := range cases {
		_, err := s.TryDial(opts)
		if err == nil {
			t.Fatalf("%s: handshake succeeded", name)
		}
		if !containsStatus(err, http.StatusUnauthorized) {
			t.Fatalf("%s: err = %v, want 401", name, err)
		}
	}

	// A revoked session is rejected too.
	p, err := s.App.Auth.Authenticate(context.Background(), u.Token)
	if err != nil {
		t.Fatal(err)
	}
	other := s.Signup("bob")
	if err := s.App.Auth.Logout(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TryDial(testserver.DialOptions(u.Token)); !containsStatus(err, http.StatusUnauthorized) {
		t.Fatalf("revoked: err = %v, want 401", err)
	}

	// Browsers authenticate with a bearer.<token> subprotocol; the server
	// selects chat.v1 and never echoes the token.
	c, err := s.TryDial(&websocket.DialOptions{Subprotocols: []string{protocol.Subprotocol, protocol.BearerPrefix + other.Token}})
	if err != nil {
		t.Fatalf("subprotocol auth: %v", err)
	}
	if c.WS.Subprotocol() != protocol.Subprotocol {
		t.Fatalf("selected subprotocol %q", c.WS.Subprotocol())
	}
	c.NextOf(protocol.TypeReady, 2*time.Second)

	// Cross-origin browser handshakes are refused.
	opts := testserver.DialOptions(other.Token)
	opts.HTTPHeader.Set("Origin", "https://evil.example")
	if _, err := s.TryDial(opts); !containsStatus(err, http.StatusForbidden) {
		t.Fatalf("cross-origin: err = %v, want 403", err)
	}

	// Without the chat.v1 subprotocol the connection is closed.
	nc, err := s.TryDial(&websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + other.Token}}})
	if err != nil {
		t.Fatal(err)
	}
	_, rerr := nc.TryNext(2 * time.Second)
	if websocket.CloseStatus(rerr) != websocket.StatusPolicyViolation {
		t.Fatalf("no subprotocol: err = %v, want policy violation close", rerr)
	}
}

func containsStatus(err error, code int) bool {
	return err != nil && strings.Contains(err.Error(), "status "+strconv.Itoa(code))
}

// coder/websocket's Ping writes only its own decimal correlation counter
// (required to match the pong); the server never puts application data in
// ping/pong frames.
func TestProtocolPingsCarryNoApplicationData(t *testing.T) {
	s := testserver.Start(t, func(c *config.Config) { c.PingInterval = 100 * time.Millisecond })
	u := s.Signup("alice")
	c := s.Dial(u.Token)
	// Reads must be running for control frames to be processed.
	go func() {
		for {
			if _, err := c.TryNext(5 * time.Second); err != nil {
				return
			}
		}
	}()
	for i := 0; i < 3; i++ {
		select {
		case p := <-c.Pings:
			if _, err := strconv.ParseUint(string(p), 10, 64); err != nil || len(p) > 20 {
				t.Fatalf("ping payload %q is not a bare correlation counter", p)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no protocol ping received")
		}
	}
}
