// Package app wires the server components into an http.Handler.
package app

import (
	"context"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/auth"
	"chatserver/internal/broker"
	"chatserver/internal/chat"
	"chatserver/internal/config"
	"chatserver/internal/httpx"
)

type App struct {
	cfg      config.Config
	pool     *pgxpool.Pool
	log      *slog.Logger
	handler  http.Handler
	draining atomic.Bool

	Broker broker.Broker
	Auth   *auth.Service
	Chat   *chat.Service
}

type options struct {
	wrapPublisher func(chat.Publisher) chat.Publisher
	broker        broker.Broker
}

type Option func(*options)

// WithPublisherWrapper decorates the live publisher (used by fault tests).
func WithPublisherWrapper(f func(chat.Publisher) chat.Publisher) Option {
	return func(o *options) { o.wrapPublisher = f }
}

// WithBroker replaces the default in-process broker.
func WithBroker(b broker.Broker) Option {
	return func(o *options) { o.broker = b }
}

func New(cfg config.Config, pool *pgxpool.Pool, log *slog.Logger, opts ...Option) (*App, error) {
	var o options
	for _, f := range opts {
		f(&o)
	}
	a := &App{cfg: cfg, pool: pool, log: log}

	authSvc, err := auth.NewService(pool, auth.Config{
		AccessTTL:  cfg.AccessTTL,
		RefreshTTL: cfg.RefreshTTL,
		Argon:      auth.ArgonParams{MemoryKiB: cfg.ArgonMemoryKiB, Time: cfg.ArgonTime, Threads: cfg.ArgonThreads},
	})
	if err != nil {
		return nil, err
	}
	a.Auth = authSvc

	a.Broker = o.broker
	if a.Broker == nil {
		a.Broker = broker.NewInProcess()
	}
	var pub chat.Publisher = chat.BrokerPublisher{Broker: a.Broker}
	if o.wrapPublisher != nil {
		pub = o.wrapPublisher(pub)
	}
	a.Chat = chat.NewService(pool, pub, log, chat.Config{MaxBodyChars: cfg.MaxBodyChars})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.healthz)
	mux.HandleFunc("GET /readyz", a.readyz)
	authSvc.Routes(mux, authSvc.Middleware)
	a.Chat.Routes(mux, authSvc.Middleware)
	a.handler = httpx.Middleware(log, mux)
	return a, nil
}

func (a *App) Handler() http.Handler { return a.handler }

// healthz reports process liveness only.
func (a *App) healthz(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyz reports whether the server should receive traffic: not draining and
// the database reachable.
func (a *App) readyz(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		httpx.WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.pool.Ping(ctx); err != nil {
		httpx.WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "db_unavailable"})
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// Shutdown marks the app as draining.
func (a *App) Shutdown(ctx context.Context) error {
	a.draining.Store(true)
	return nil
}
