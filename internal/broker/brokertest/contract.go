// Package brokertest is the contract every broker implementation must pass.
package brokertest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"chatserver/internal/broker"
)

type collector struct {
	mu   sync.Mutex
	got  [][]byte
	note chan struct{}
}

func newCollector() *collector { return &collector{note: make(chan struct{}, 1024)} }

func (c *collector) handler(p []byte) {
	c.mu.Lock()
	c.got = append(c.got, append([]byte(nil), p...))
	c.mu.Unlock()
	select {
	case c.note <- struct{}{}:
	default:
	}
}

func (c *collector) waitN(t *testing.T, n int) [][]byte {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		c.mu.Lock()
		if len(c.got) >= n {
			out := c.got
			c.mu.Unlock()
			return out
		}
		c.mu.Unlock()
		select {
		case <-c.note:
		case <-deadline:
			t.Fatalf("timed out waiting for %d messages", n)
		}
	}
}

func (c *collector) count() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.got) }

// Run exercises the broker contract. newBroker must return a fresh broker.
// settle is how long to wait for asynchronous implementations to deliver or
// apply subscription changes (0 for the in-process broker).
func Run(t *testing.T, newBroker func(t *testing.T) broker.Broker, settle time.Duration) {
	ctx := context.Background()

	t.Run("DeliversToAllSubscribersOfTopic", func(t *testing.T) {
		b := newBroker(t)
		a, c := newCollector(), newCollector()
		defer b.Subscribe("t1", a.handler)()
		defer b.Subscribe("t1", c.handler)()
		time.Sleep(settle)
		if err := b.Publish(ctx, "t1", []byte("hello")); err != nil {
			t.Fatal(err)
		}
		if string(a.waitN(t, 1)[0]) != "hello" || string(c.waitN(t, 1)[0]) != "hello" {
			t.Fatal("payload mismatch")
		}
	})

	t.Run("TopicIsolation", func(t *testing.T) {
		b := newBroker(t)
		a := newCollector()
		defer b.Subscribe("t1", a.handler)()
		time.Sleep(settle)
		_ = b.Publish(ctx, "t2", []byte("other"))
		_ = b.Publish(ctx, "t1", []byte("mine"))
		got := a.waitN(t, 1)
		time.Sleep(settle + 20*time.Millisecond)
		if a.count() != 1 || string(got[0]) != "mine" {
			t.Fatalf("got %d messages, want only 'mine'", a.count())
		}
	})

	t.Run("PerPublisherOrderWithinTopic", func(t *testing.T) {
		b := newBroker(t)
		a := newCollector()
		defer b.Subscribe("t1", a.handler)()
		time.Sleep(settle)
		for i := 0; i < 100; i++ {
			_ = b.Publish(ctx, "t1", []byte{byte(i)})
		}
		got := a.waitN(t, 100)
		for i, p := range got {
			if p[0] != byte(i) {
				t.Fatalf("message %d out of order", i)
			}
		}
	})

	t.Run("UnsubscribeStopsDelivery", func(t *testing.T) {
		b := newBroker(t)
		a := newCollector()
		unsub := b.Subscribe("t1", a.handler)
		time.Sleep(settle)
		unsub()
		unsub() // idempotent
		time.Sleep(settle)
		_ = b.Publish(ctx, "t1", []byte("x"))
		time.Sleep(settle + 20*time.Millisecond)
		if a.count() != 0 {
			t.Fatal("delivered after unsubscribe")
		}
	})

	t.Run("PublishWithoutSubscribersSucceeds", func(t *testing.T) {
		b := newBroker(t)
		if err := b.Publish(ctx, "nobody", []byte("x")); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("CancelledContextFails", func(t *testing.T) {
		b := newBroker(t)
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if err := b.Publish(cctx, "t1", []byte("x")); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("PublishManyIfSupported", func(t *testing.T) {
		b := newBroker(t)
		mp, ok := b.(broker.MultiPublisher)
		if !ok {
			t.Skip("broker does not implement MultiPublisher")
		}
		x, y, z := newCollector(), newCollector(), newCollector()
		defer b.Subscribe("m1", x.handler)()
		defer b.Subscribe("m2", y.handler)()
		defer b.Subscribe("m3", z.handler)()
		time.Sleep(settle)
		if err := mp.PublishMany(ctx, []string{"m1", "m2"}, []byte("fan")); err != nil {
			t.Fatal(err)
		}
		if string(x.waitN(t, 1)[0]) != "fan" || string(y.waitN(t, 1)[0]) != "fan" {
			t.Fatal("payload mismatch")
		}
		time.Sleep(settle + 20*time.Millisecond)
		if z.count() != 0 {
			t.Fatal("delivered to a topic not in the list")
		}
	})

	t.Run("PublishAfterCloseFails", func(t *testing.T) {
		b := newBroker(t)
		_ = b.Close()
		if err := b.Publish(ctx, "t1", []byte("x")); err == nil {
			t.Fatal("publish after close succeeded")
		}
	})
}
