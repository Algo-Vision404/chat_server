// Package redisbroker implements broker.Broker on Redis Pub/Sub so several
// server nodes can fan out live frames to each other's connections.
//
// Redis Pub/Sub is fire-and-forget, which matches the broker contract:
// anything lost (no subscriber yet, a Redis restart, a node reconnecting)
// is recovered by clients through watermarks and sync from Postgres.
package redisbroker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/redis/go-redis/v9"

	"chatserver/internal/broker"
)

type Broker struct {
	client *redis.Client
	ps     *redis.PubSub
	log    *slog.Logger

	mu     sync.Mutex
	subs   map[string]map[uint64]broker.Handler
	nextID uint64
	closed atomic.Bool
	done   chan struct{}
}

// New connects to Redis (e.g. "redis://localhost:56379/0") and starts the
// receive loop.
func New(ctx context.Context, url string, log *slog.Logger) (*Broker, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	client := redis.NewClient(opts)
	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, err
	}
	b := &Broker{client: client, ps: client.Subscribe(ctx), log: log,
		subs: map[string]map[uint64]broker.Handler{}, done: make(chan struct{})}
	go b.receive()
	return b, nil
}

// receive dispatches messages in arrival order. Handlers must not block
// (the gateway's handler only enqueues onto bounded per-connection queues).
func (b *Broker) receive() {
	defer close(b.done)
	for msg := range b.ps.Channel(redis.WithChannelSize(10000)) {
		b.mu.Lock()
		hs := make([]broker.Handler, 0, len(b.subs[msg.Channel]))
		for _, h := range b.subs[msg.Channel] {
			hs = append(hs, h)
		}
		b.mu.Unlock()
		payload := []byte(msg.Payload)
		for _, h := range hs {
			h(payload)
		}
	}
}

func (b *Broker) Publish(ctx context.Context, topic string, payload []byte) error {
	if b.closed.Load() {
		return broker.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.client.Publish(ctx, topic, payload).Err()
}

// PublishMany sends one payload to many topics in a single pipelined round
// trip, so fan-out to a group costs one RTT instead of one per member.
func (b *Broker) PublishMany(ctx context.Context, topics []string, payload []byte) error {
	if b.closed.Load() {
		return broker.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := b.client.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, t := range topics {
			p.Publish(ctx, t, payload)
		}
		return nil
	})
	return err
}

func (b *Broker) Subscribe(topic string, h broker.Handler) func() {
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	first := len(b.subs[topic]) == 0
	if first {
		b.subs[topic] = map[uint64]broker.Handler{}
	}
	b.subs[topic][id] = h
	b.mu.Unlock()
	if first {
		if err := b.ps.Subscribe(context.Background(), topic); err != nil && !b.closed.Load() {
			b.log.Warn("redis subscribe failed; live delivery degraded to sync", "topic", topic, "err", err)
		}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.subs[topic], id)
			last := len(b.subs[topic]) == 0
			if last {
				delete(b.subs, topic)
			}
			b.mu.Unlock()
			if last && !b.closed.Load() {
				_ = b.ps.Unsubscribe(context.Background(), topic)
			}
		})
	}
}

func (b *Broker) Close() error {
	if b.closed.Swap(true) {
		return nil
	}
	err := b.ps.Close()
	<-b.done
	return errors.Join(err, b.client.Close())
}
