// Command chatserver runs the chat backend.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"chatserver/internal/app"
	"chatserver/internal/broker/redisbroker"
	"chatserver/internal/config"
	"chatserver/internal/db"
	"chatserver/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "chatserver:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.FromEnv()
	if err != nil {
		return err
	}
	log := newLogger(cfg.LogLevel)
	slog.SetDefault(log)

	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "migrate-up":
			return db.MigrateUp(cfg.DatabaseURL)
		case "migrate-down":
			return db.MigrateDown(cfg.DatabaseURL)
		default:
			return fmt.Errorf("unknown command %q (want migrate-up or migrate-down)", os.Args[1])
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var flushTraces func(context.Context) error
	if cfg.OTelStdout {
		// Spans go to stdout; logs stay on stderr.
		if flushTraces, err = telemetry.SetupStdout(os.Stdout); err != nil {
			return err
		}
	}

	if cfg.AutoMigrate {
		if err := db.MigrateUp(cfg.DatabaseURL); err != nil {
			return err
		}
	}
	pool, err := db.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	var opts []app.Option
	if cfg.Broker == "redis" {
		rb, err := redisbroker.New(ctx, cfg.RedisURL, log)
		if err != nil {
			return fmt.Errorf("redis broker: %w", err)
		}
		opts = append(opts, app.WithBroker(rb)) // closed by a.Shutdown
		log.Info("using redis broker", "url", redactURL(cfg.RedisURL))
	}
	a, err := app.New(cfg, pool, log, opts...)
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           a.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	// The harness in test/crash parses this line to find the port.
	log.Info("listening", "addr", ln.Addr().String())

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down", "timeout", cfg.ShutdownTimeout)
	sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	// 1. Report not-ready so load balancers stop routing here.
	// 2. Stop accepting HTTP connections and finish in-flight REST calls.
	// 3. Drain WebSockets: in-flight frames finish, their ACKs are flushed,
	//    then each connection closes with 4002 so clients reconnect.
	// 4. Persist presence, close the broker, flush traces, close the pool.
	a.MarkDraining()
	if err := srv.Shutdown(sctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		log.Warn("http shutdown", "err", err)
	}
	if err := a.Shutdown(sctx); err != nil {
		log.Warn("app shutdown", "err", err)
	}
	if flushTraces != nil {
		_ = flushTraces(sctx)
	}
	log.Info("shutdown complete")
	return nil
}

// redactURL hides credentials before logging a connection URL.
func redactURL(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return "(unparseable)"
	}
	return u.Redacted()
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	switch strings.ToLower(level) {
	case "debug":
		l = slog.LevelDebug
	case "warn":
		l = slog.LevelWarn
	case "error":
		l = slog.LevelError
	default:
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}
