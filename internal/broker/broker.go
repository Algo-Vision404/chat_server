// Package broker abstracts live message distribution between server nodes.
//
// The broker is best-effort: Postgres is the source of truth and clients
// recover anything the broker drops through sync. A Redis or NATS
// implementation must satisfy the same contract (see brokertest).
package broker

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

// Handler receives a published payload. It is called synchronously from
// Publish on the in-process broker, so it must not block.
type Handler func(payload []byte)

type Broker interface {
	Publish(ctx context.Context, topic string, payload []byte) error
	// Subscribe registers h for topic and returns a function that removes it.
	Subscribe(topic string, h Handler) (unsubscribe func())
	Close() error
}

// MultiPublisher is implemented by brokers that can publish one payload to
// many topics in a single round trip (e.g. a Redis pipeline).
type MultiPublisher interface {
	PublishMany(ctx context.Context, topics []string, payload []byte) error
}

// UserTopic is the per-user topic: every frame for a user's connections on
// any node is published here.
func UserTopic(id uuid.UUID) string { return "user:" + id.String() }

// InProcess is a single-node broker.
type InProcess struct {
	mu     sync.RWMutex
	subs   map[string]map[uint64]Handler
	nextID uint64
	closed bool
}

func NewInProcess() *InProcess {
	return &InProcess{subs: map[string]map[uint64]Handler{}}
}

func (b *InProcess) Publish(ctx context.Context, topic string, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrClosed
	}
	hs := make([]Handler, 0, len(b.subs[topic]))
	for _, h := range b.subs[topic] {
		hs = append(hs, h)
	}
	b.mu.RUnlock()
	for _, h := range hs {
		h(payload)
	}
	return nil
}

func (b *InProcess) Subscribe(topic string, h Handler) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextID++
	id := b.nextID
	if b.subs[topic] == nil {
		b.subs[topic] = map[uint64]Handler{}
	}
	b.subs[topic][id] = h
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			delete(b.subs[topic], id)
			if len(b.subs[topic]) == 0 {
				delete(b.subs, topic)
			}
		})
	}
}

func (b *InProcess) Close() error {
	b.mu.Lock()
	b.closed = true
	b.subs = map[string]map[uint64]Handler{}
	b.mu.Unlock()
	return nil
}

type closedErr struct{}

func (closedErr) Error() string { return "broker: closed" }

var ErrClosed error = closedErr{}
