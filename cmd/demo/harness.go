package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/app"
	"chatserver/internal/client"
	"chatserver/internal/config"
	"chatserver/internal/db"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

// harness runs a full server in-process on a scratch database.
type harness struct {
	ctx   context.Context
	app   *app.App
	srv   *httptest.Server
	wsURL string
	start time.Time
	quiet *slog.Logger
	names map[uuid.UUID]string
	mu    sync.Mutex
	close []func()
}

func newHarness(mutate func(*config.Config)) (*harness, error) {
	ctx := context.Background()
	h := &harness{ctx: ctx, start: time.Now(), names: map[uuid.UUID]string{},
		quiet: slog.New(slog.NewTextHandler(io.Discard, nil))}
	dsn, _, drop, err := testutil.CreateDatabase(ctx)
	if err != nil {
		return nil, err
	}
	h.close = append(h.close, func() { _ = drop() })
	if err := db.MigrateUp(dsn); err != nil {
		h.Close()
		return nil, err
	}
	pool, err := db.Open(ctx, dsn)
	if err != nil {
		h.Close()
		return nil, err
	}
	h.close = append(h.close, pool.Close)
	cfg := config.Default()
	cfg.ArgonMemoryKiB, cfg.ArgonTime = 1024, 1
	if mutate != nil {
		mutate(&cfg)
	}
	h.app, err = app.New(cfg, pool, h.quiet)
	if err != nil {
		h.Close()
		return nil, err
	}
	h.srv = httptest.NewServer(h.app.Handler())
	h.close = append(h.close, h.srv.Close, func() { _ = h.app.Shutdown(ctx) })
	h.wsURL = "ws" + strings.TrimPrefix(h.srv.URL, "http") + "/v1/ws"
	return h, nil
}

func (h *harness) Close() {
	for i := len(h.close) - 1; i >= 0; i-- {
		h.close[i]()
	}
}

func (h *harness) logf(format string, args ...any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fmt.Printf("+%6.2fs  %s\n", time.Since(h.start).Seconds(), fmt.Sprintf(format, args...))
}

func (h *harness) name(id uuid.UUID) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n, ok := h.names[id]; ok {
		return n
	}
	return id.String()[:8]
}

type user struct {
	id    uuid.UUID
	name  string
	token string
	c     *client.Client
	stop  context.CancelFunc
	done  chan struct{}
	store *client.MemoryStore
	// onEvent lets a scenario react to events (e.g. auto-receipts).
	onEvent func(protocol.Event)
	onFrame func(string, []byte)
}

func (h *harness) signup(name string) (*user, error) {
	tok, err := h.app.Auth.Signup(h.ctx, name, "password123")
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.names[tok.User.ID] = name
	h.mu.Unlock()
	return &user{id: tok.User.ID, name: name, token: tok.AccessToken, store: client.NewMemoryStore()}, nil
}

// connect starts the user's client. Events and frames are forwarded to the
// user's callbacks, which run on the client's event loop.
func (h *harness) connect(u *user) {
	ready := make(chan struct{}, 1)
	u.c = client.New(client.Options{
		URL: h.wsURL, Token: client.StaticToken(u.token), Store: u.store, Logger: h.quiet,
		OnEvent: func(ev protocol.Event) {
			if u.onEvent != nil {
				u.onEvent(ev)
			}
		},
		OnFrame: func(typ string, raw []byte) {
			if u.onFrame != nil {
				u.onFrame(typ, raw)
			}
		},
		OnReady: func() {
			select {
			case ready <- struct{}{}:
			default:
			}
		},
	})
	ctx, cancel := context.WithCancel(h.ctx)
	u.stop, u.done = cancel, make(chan struct{})
	go func() { defer close(u.done); _ = u.c.Run(ctx) }()
	<-ready
	h.close = append(h.close, func() { u.disconnect() })
}

func (u *user) disconnect() {
	if u.stop != nil {
		u.stop()
		<-u.done
		u.stop = nil
	}
}

// waitCursor blocks until the user's client has applied seq.
func waitCursor(u *user, conv uuid.UUID, seq int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for u.c.Cursor(conv) < seq {
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: cursor %d, want %d", u.name, u.c.Cursor(conv), seq)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil
}

func decode[T any](raw json.RawMessage) T {
	var v T
	_ = json.Unmarshal(raw, &v)
	return v
}
