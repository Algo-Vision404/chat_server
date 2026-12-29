package auth_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"chatserver/internal/auth"
	"chatserver/internal/testutil"
)

var cheap = auth.ArgonParams{MemoryKiB: 1024, Time: 1, Threads: 1}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

func newSvc(t *testing.T) (*auth.Service, *clock) {
	tdb := testutil.NewDB(t)
	s, err := auth.NewService(tdb.Pool, auth.Config{AccessTTL: 15 * time.Minute, RefreshTTL: 24 * time.Hour, Argon: cheap})
	if err != nil {
		t.Fatal(err)
	}
	c := &clock{t: time.Now()}
	s.SetClock(c.now)
	return s, c
}

func TestPasswordHashRoundTrip(t *testing.T) {
	h, err := auth.HashPassword("correct horse", cheap)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(h, "$argon2id$v=19$m=1024,t=1,p=1$") {
		t.Fatalf("unexpected encoding %q", h)
	}
	if ok, err := auth.VerifyPassword("correct horse", h); !ok || err != nil {
		t.Fatalf("verify correct = %v, %v", ok, err)
	}
	if ok, _ := auth.VerifyPassword("wrong horse", h); ok {
		t.Fatal("wrong password verified")
	}
	if _, err := auth.VerifyPassword("x", "$bcrypt$nope"); err == nil {
		t.Fatal("malformed hash accepted")
	}
}

func TestSignupLoginAndWrongPassword(t *testing.T) {
	s, _ := newSvc(t)
	ctx := context.Background()
	tok, err := s.Signup(ctx, "alice", "password123")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Signup(ctx, "ALICE", "password123"); !errors.Is(err, auth.ErrUsernameTaken) {
		t.Fatalf("duplicate signup err = %v", err)
	}
	if _, err := s.Signup(ctx, "bo", "password123"); err == nil {
		t.Fatal("short username accepted")
	}
	if _, err := s.Signup(ctx, "bobby", "short"); err == nil {
		t.Fatal("short password accepted")
	}
	p, err := s.Authenticate(ctx, tok.AccessToken)
	if err != nil || p.UserID != tok.User.ID {
		t.Fatalf("authenticate = %+v, %v", p, err)
	}
	if _, err := s.Login(ctx, "alice", "wrongpassword"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("wrong password err = %v", err)
	}
	if _, err := s.Login(ctx, "nobody", "password123"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("unknown user err = %v", err)
	}
	if _, err := s.Login(ctx, "Alice", "password123"); err != nil {
		t.Fatalf("case-insensitive login: %v", err)
	}
	if _, err := s.Authenticate(ctx, "garbage"); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("garbage token err = %v", err)
	}
}

func TestExpiredTokens(t *testing.T) {
	s, c := newSvc(t)
	ctx := context.Background()
	tok, err := s.Signup(ctx, "alice", "password123")
	if err != nil {
		t.Fatal(err)
	}
	c.add(16 * time.Minute)
	if _, err := s.Authenticate(ctx, tok.AccessToken); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("expired access err = %v", err)
	}
	// Refresh still works within the refresh TTL.
	tok2, err := s.Refresh(ctx, tok.RefreshToken)
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	c.add(25 * time.Hour)
	if _, err := s.Refresh(ctx, tok2.RefreshToken); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("expired refresh err = %v", err)
	}
}

func TestRotationAndReuseDetection(t *testing.T) {
	s, _ := newSvc(t)
	ctx := context.Background()
	t1, err := s.Signup(ctx, "alice", "password123")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := s.Refresh(ctx, t1.RefreshToken)
	if err != nil {
		t.Fatal(err)
	}
	if t2.AccessToken == t1.AccessToken || t2.RefreshToken == t1.RefreshToken {
		t.Fatal("refresh did not rotate tokens")
	}
	// The rotated-away access token is no longer valid.
	if _, err := s.Authenticate(ctx, t1.AccessToken); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("old access after rotation err = %v", err)
	}
	if _, err := s.Authenticate(ctx, t2.AccessToken); err != nil {
		t.Fatalf("new access: %v", err)
	}
	// Reusing the first refresh token is theft: the family is revoked.
	if _, err := s.Refresh(ctx, t1.RefreshToken); !errors.Is(err, auth.ErrTokenReuse) {
		t.Fatalf("reuse err = %v", err)
	}
	if _, err := s.Authenticate(ctx, t2.AccessToken); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("access after family revocation err = %v", err)
	}
	if _, err := s.Refresh(ctx, t2.RefreshToken); err == nil {
		t.Fatal("refresh after family revocation succeeded")
	}

	// A separate login is a separate family and is unaffected.
	t3, err := s.Login(ctx, "alice", "password123")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Authenticate(ctx, t3.AccessToken); err != nil {
		t.Fatalf("other family: %v", err)
	}
}

func TestConcurrentRefreshOnlyOneWins(t *testing.T) {
	s, _ := newSvc(t)
	ctx := context.Background()
	t1, err := s.Signup(ctx, "alice", "password123")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok := 0
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.Refresh(ctx, t1.RefreshToken); err == nil {
				mu.Lock()
				ok++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if ok != 1 {
		t.Fatalf("%d concurrent refreshes succeeded, want 1", ok)
	}
}

func TestLogoutRevokes(t *testing.T) {
	s, _ := newSvc(t)
	ctx := context.Background()
	t1, err := s.Signup(ctx, "alice", "password123")
	if err != nil {
		t.Fatal(err)
	}
	p, err := s.Authenticate(ctx, t1.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Logout(ctx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Authenticate(ctx, t1.AccessToken); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("access after logout err = %v", err)
	}
	if _, err := s.Refresh(ctx, t1.RefreshToken); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("refresh after logout err = %v", err)
	}
	if active, _ := s.SessionActive(ctx, p.SessionID); active {
		t.Fatal("session still active after logout")
	}
}
