package redisbroker_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"chatserver/internal/broker"
	"chatserver/internal/broker/brokertest"
	"chatserver/internal/broker/redisbroker"
)

func RedisURL() string {
	if v := os.Getenv("CHAT_TEST_REDIS_URL"); v != "" {
		return v
	}
	return "redis://localhost:56379/0"
}

func TestRedisContract(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	probe, err := redisbroker.New(ctx, RedisURL(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Skipf("redis not available at %s (docker compose up -d redis): %v", RedisURL(), err)
	}
	probe.Close()
	brokertest.Run(t, func(t *testing.T) broker.Broker {
		b, err := redisbroker.New(context.Background(), RedisURL(), slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { b.Close() })
		return b
	}, 100*time.Millisecond)
}
