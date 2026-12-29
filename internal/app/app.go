// Package app wires the server components into an http.Handler.
package app

import (
	"context"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/auth"
	"chatserver/internal/broker"
	"chatserver/internal/chat"
	"chatserver/internal/config"
	"chatserver/internal/gateway"
	"chatserver/internal/httpx"
	"chatserver/internal/metrics"
	"chatserver/internal/presence"
	"chatserver/internal/ratelimit"
	"chatserver/internal/typing"
	"chatserver/internal/web"
)

type App struct {
	cfg      config.Config
	pool     *pgxpool.Pool
	log      *slog.Logger
	handler  http.Handler
	draining atomic.Bool

	Broker   broker.Broker
	Auth     *auth.Service
	Chat     *chat.Service
	Gateway  *gateway.Gateway
	Metrics  *metrics.Metrics
	Typing   *typing.Service
	Presence *presence.Service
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
	a.Metrics = metrics.New()
	a.Chat = chat.NewService(pool, pub, log, chat.Config{MaxBodyChars: cfg.MaxBodyChars})
	a.Chat.OnPublishError = a.Metrics.PublishErrors.Inc
	a.Chat.Notifier = chat.BrokerNotifier{Broker: a.Broker}

	a.Gateway = gateway.New(gateway.Config{
		WatermarkInterval: cfg.WatermarkInterval,
		SnapshotInterval:  cfg.SnapshotInterval,
		PingInterval:      cfg.PingInterval,
		SessionCheck:      cfg.SessionCheck,
		MaxFrameBytes:     cfg.MaxFrameBytes,
		OutboundQueue:     cfg.OutboundQueue,
		WriteTimeout:      cfg.WriteTimeout,
		AllowedOrigins:    cfg.AllowedOrigins,
	}, authSvc, a.Chat, a.Broker, log, a.Metrics)
	a.Typing = typing.New(a.Chat, a.Broker, log, cfg.TypingTTL, cfg.TypingThrottle)
	a.Gateway.Typing = a.Typing
	a.Presence = presence.New(pool, a.Chat, a.Broker, log, presence.Config{AwayAfter: cfg.AwayAfter, Grace: cfg.PresenceGrace})
	a.Gateway.Presence = a.Presence

	// One per-user budget covers mutations over both REST and WebSocket.
	userLim := ratelimit.New(cfg.RateUserPerSec, cfg.RateUserBurst)
	a.Gateway.UserLimiter = userLim
	a.Gateway.SyncLimiter = ratelimit.New(cfg.RateSyncPerSec, cfg.RateSyncBurst)
	a.Gateway.TypingLimiter = ratelimit.New(cfg.RateTypingPerSec, cfg.RateTypingBurst)
	ipLim := ratelimit.New(cfg.RateIPPerSec, cfg.RateIPBurst)
	authLim := ratelimit.New(cfg.RateAuthPerSec, cfg.RateAuthBurst)
	protect := func(h http.Handler) http.Handler {
		return authSvc.Middleware(limitUser(userLim, a.Metrics, h))
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.healthz)
	mux.HandleFunc("GET /readyz", a.readyz)
	if cfg.MetricsEnabled {
		mux.Handle("GET /metrics", a.Metrics.Handler())
	}
	mux.Handle("GET /v1/ws", a.Gateway)
	web.Routes(mux)
	authSvc.Routes(mux, protect)
	a.Chat.Routes(mux, protect)
	a.Presence.Routes(mux, protect, func(r *http.Request) (uuid.UUID, bool) {
		p, ok := auth.FromContext(r.Context())
		return p.UserID, ok
	})
	a.handler = httpx.Middleware(log, limitIP(ipLim, authLim, a.Metrics, mux))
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

// MarkDraining makes /readyz report 503 before the listener closes.
func (a *App) MarkDraining() { a.draining.Store(true) }

// Shutdown marks the app as draining, then drains WebSocket connections:
// in-flight frame handlers finish and their ACKs are flushed before each
// connection is closed.
func (a *App) Shutdown(ctx context.Context) error {
	a.draining.Store(true)
	err := a.Gateway.Shutdown(ctx)
	a.Typing.Close()
	if perr := a.Presence.Close(ctx); perr != nil {
		a.log.Warn("presence close", "err", perr)
	}
	_ = a.Broker.Close()
	return err
}
