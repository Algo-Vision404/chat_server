package presence_test

import (
	"chatserver/internal/testutil"
	"context"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
)

const (
	awayAfter = 300 * time.Millisecond
	grace     = 250 * time.Millisecond
)

type fixture struct {
	s       *testserver.Server
	a, b, x testserver.User
	g       uuid.UUID
}

func setup(t *testing.T) *fixture { return setupAway(t, awayAfter) }

// setupAway lets tests that are not about idleness push away detection out
// of their time window.
func setupAway(t *testing.T, away time.Duration) *fixture {
	t.Helper()
	f := &fixture{}
	f.s = testserver.Start(t, func(c *config.Config) {
		c.AwayAfter, c.PresenceGrace = away, grace
		c.WatermarkInterval, c.SnapshotInterval = time.Hour, time.Hour
	})
	f.a, f.b, f.x = f.s.Signup("alice"), f.s.Signup("bob"), f.s.Signup("mallory")
	g, err := testutil.Group(context.Background(), f.s.App.Chat, f.a.ID, "g", []uuid.UUID{f.b.ID})
	if err != nil {
		t.Fatal(err)
	}
	f.g = g.ID
	return f
}

func (f *fixture) dial(t *testing.T, u testserver.User) *testserver.Conn {
	t.Helper()
	c := f.s.Dial(u.Token)
	c.NextOf(protocol.TypeReady, 2*time.Second)
	return c
}

// presenceOf returns presence frames about subject received within d.
func presenceOf(c *testserver.Conn, subject uuid.UUID, d time.Duration) []protocol.Presence {
	var out []protocol.Presence
	deadline := time.Now().Add(d)
	for {
		fr, err := c.TryNext(time.Until(deadline))
		if err != nil {
			return out
		}
		if fr.Type == protocol.TypePresence {
			var p protocol.Presence
			fr.Decode(&p)
			if p.UserID == subject {
				out = append(out, p)
			}
		}
	}
}

func next(t *testing.T, c *testserver.Conn, subject uuid.UUID, timeout time.Duration) (protocol.Presence, time.Time) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		fr, err := c.TryNext(time.Until(deadline))
		if err != nil {
			t.Fatalf("waiting for presence of %s: %v", subject, err)
		}
		if fr.Type == protocol.TypePresence {
			var p protocol.Presence
			fr.Decode(&p)
			if p.UserID == subject {
				return p, time.Now()
			}
		}
	}
}

func statuses(ps []protocol.Presence) []string {
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = p.Status
	}
	return out
}

func (f *fixture) lastSeen(t *testing.T, u uuid.UUID) *time.Time {
	t.Helper()
	var ls *time.Time
	if err := f.s.DB.Pool.QueryRow(context.Background(), `SELECT last_seen FROM users WHERE id = $1`, u).Scan(&ls); err != nil {
		t.Fatal(err)
	}
	return ls
}

func TestMultiDeviceAggregationAndLastSeen(t *testing.T) {
	f := setupAway(t, time.Hour)
	bob := f.dial(t, f.b)
	phone := f.dial(t, f.a)
	if p, _ := next(t, bob, f.a.ID, time.Second); p.Status != protocol.PresenceOnline || p.LastSeen != nil {
		t.Fatalf("first frame = %+v", p)
	}
	laptop := f.dial(t, f.a)
	// The second device does not produce another "online".
	if got := presenceOf(bob, f.a.ID, 200*time.Millisecond); len(got) != 0 {
		t.Fatalf("second device produced %v", statuses(got))
	}
	// Phone disconnects; the laptop keeps alice online past the grace.
	phone.WS.CloseNow()
	if got := presenceOf(bob, f.a.ID, grace+300*time.Millisecond); len(got) != 0 {
		t.Fatalf("closing one device produced %v", statuses(got))
	}
	if f.lastSeen(t, f.a.ID) != nil {
		t.Fatal("last_seen written while still online")
	}
	// Laptop disconnects: offline after the grace period, with last_seen.
	laptop.WS.CloseNow()
	closed := time.Now()
	p, at := next(t, bob, f.a.ID, 2*time.Second)
	if p.Status != protocol.PresenceOffline || p.LastSeen == nil {
		t.Fatalf("offline frame = %+v", p)
	}
	if took := at.Sub(closed); took < grace || took > grace+400*time.Millisecond {
		t.Fatalf("offline after %s, want ~%s grace", took, grace)
	}
	ls := f.lastSeen(t, f.a.ID)
	if ls == nil || !ls.Equal(*p.LastSeen) {
		t.Fatalf("db last_seen %v != frame %v", ls, p.LastSeen)
	}
}

func TestReconnectWithinGraceDoesNotFlicker(t *testing.T) {
	f := setupAway(t, time.Hour)
	bob := f.dial(t, f.b)
	a1 := f.dial(t, f.a)
	next(t, bob, f.a.ID, time.Second) // online
	a1.WS.CloseNow()
	time.Sleep(grace / 3)
	a2 := f.dial(t, f.a)
	if got := presenceOf(bob, f.a.ID, grace+300*time.Millisecond); len(got) != 0 {
		t.Fatalf("reconnect within grace produced %v", statuses(got))
	}
	if st := f.s.App.Presence.Status(f.a.ID); st != protocol.PresenceOnline {
		t.Fatalf("status = %s", st)
	}
	_ = a2
}

func TestAwayAndBackOnline(t *testing.T) {
	f := setup(t)
	bob := f.dial(t, f.b)
	alice := f.dial(t, f.a)
	next(t, bob, f.a.ID, time.Second) // online
	connected := time.Now()

	p, at := next(t, bob, f.a.ID, 2*time.Second)
	if p.Status != protocol.PresenceAway {
		t.Fatalf("frame = %+v, want away", p)
	}
	// connected is taken after the online frame arrives, slightly after the
	// server recorded the connection, hence the slack on the lower bound.
	if idle := at.Sub(connected); idle < awayAfter-50*time.Millisecond || idle > awayAfter+300*time.Millisecond {
		t.Fatalf("away after %s, want ~%s", idle, awayAfter)
	}
	alice.Send(protocol.ClientFrame{Type: protocol.TypeActivity})
	if p, _ := next(t, bob, f.a.ID, time.Second); p.Status != protocol.PresenceOnline {
		t.Fatalf("after activity = %+v", p)
	}
	// Sending a message counts as activity too.
	time.Sleep(awayAfter + 150*time.Millisecond)
	if p, _ := next(t, bob, f.a.ID, time.Second); p.Status != protocol.PresenceAway {
		t.Fatalf("want away again, got %+v", p)
	}
	alice.Send(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: f.g, ClientMsgID: "x", Body: "back"})
	if p, _ := next(t, bob, f.a.ID, time.Second); p.Status != protocol.PresenceOnline {
		t.Fatalf("after send = %+v", p)
	}
	// Away users still go offline normally, with no away->online blip.
	alice.WS.CloseNow()
	for _, p := range presenceOf(bob, f.a.ID, awayAfter+grace+400*time.Millisecond) {
		if p.Status == protocol.PresenceOnline {
			t.Fatal("online after disconnect")
		}
	}
}

func TestLastSeenPrivacy(t *testing.T) {
	f := setup(t)
	var out struct {
		LastSeenVisibility string `json:"last_seen_visibility"`
	}
	if code := f.s.Do("PUT", "/v1/me/settings", f.a.Token, map[string]string{"last_seen_visibility": "nobody"}, &out); code != 200 || out.LastSeenVisibility != "nobody" {
		t.Fatalf("PUT settings = %d %+v", code, out)
	}
	if code := f.s.Do("PUT", "/v1/me/settings", f.a.Token, map[string]string{"last_seen_visibility": "everyone"}, nil); code != 400 {
		t.Fatalf("invalid visibility = %d", code)
	}
	bob := f.dial(t, f.b)
	alice := f.dial(t, f.a)
	next(t, bob, f.a.ID, time.Second)
	alice.WS.CloseNow()
	p, _ := next(t, bob, f.a.ID, 2*time.Second)
	if p.Status != protocol.PresenceOffline || p.LastSeen != nil {
		t.Fatalf("offline frame = %+v, want no last_seen", p)
	}
	// Stored anyway (it is the user's own data), but hidden from others.
	if f.lastSeen(t, f.a.ID) == nil {
		t.Fatal("last_seen not persisted")
	}
	var snap struct {
		Presence []protocol.Presence `json:"presence"`
	}
	f.s.Do("GET", "/v1/presence", f.b.Token, nil, &snap)
	if len(snap.Presence) != 1 || snap.Presence[0].UserID != f.a.ID || snap.Presence[0].LastSeen != nil || snap.Presence[0].Status != protocol.PresenceOffline {
		t.Fatalf("snapshot = %+v", snap.Presence)
	}
	// Switching back reveals it in the snapshot.
	f.s.Do("PUT", "/v1/me/settings", f.a.Token, map[string]string{"last_seen_visibility": "members"}, nil)
	f.s.Do("GET", "/v1/presence", f.b.Token, nil, &snap)
	if snap.Presence[0].LastSeen == nil {
		t.Fatalf("snapshot after members = %+v", snap.Presence)
	}
}

func TestNoLeakToNonCoMembersAndStopsWhenMembershipEnds(t *testing.T) {
	f := setup(t)
	mallory := f.dial(t, f.x)
	bob := f.dial(t, f.b)
	alice := f.dial(t, f.a)
	next(t, bob, f.a.ID, time.Second)
	if got := presenceOf(mallory, f.a.ID, 200*time.Millisecond); len(got) != 0 {
		t.Fatalf("non-co-member received %v", statuses(got))
	}
	var snap struct {
		Presence []protocol.Presence `json:"presence"`
	}
	f.s.Do("GET", "/v1/presence", f.x.Token, nil, &snap)
	if len(snap.Presence) != 0 {
		t.Fatalf("non-co-member snapshot = %+v", snap.Presence)
	}
	f.s.Do("GET", "/v1/presence", f.b.Token, nil, &snap)
	if len(snap.Presence) != 1 || snap.Presence[0].Status != protocol.PresenceOnline {
		t.Fatalf("co-member snapshot = %+v", snap.Presence)
	}

	// Bob leaves their only shared conversation: no more updates.
	if err := f.s.App.Chat.RemoveMember(context.Background(), f.b.ID, f.g, f.b.ID); err != nil {
		t.Fatal(err)
	}
	bob.Drain()
	alice.WS.Close(websocket.StatusNormalClosure, "")
	if got := presenceOf(bob, f.a.ID, grace+400*time.Millisecond); len(got) != 0 {
		t.Fatalf("former co-member received %v", statuses(got))
	}
	f.s.Do("GET", "/v1/presence", f.b.Token, nil, &snap)
	if len(snap.Presence) != 0 {
		t.Fatalf("former co-member snapshot = %+v", snap.Presence)
	}
}

func TestShutdownPersistsLastSeen(t *testing.T) {
	f := setup(t)
	f.dial(t, f.a)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := f.s.App.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if f.lastSeen(t, f.a.ID) == nil {
		t.Fatal("last_seen not persisted on shutdown")
	}
}
