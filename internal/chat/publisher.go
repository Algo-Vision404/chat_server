package chat

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/broker"
	"chatserver/internal/protocol"
)

// BrokerPublisher encodes the event frame once and publishes it to each
// recipient's user topic.
type BrokerPublisher struct {
	Broker broker.Broker
}

func (p BrokerPublisher) Publish(ctx context.Context, d Delivery) error {
	frame, err := json.Marshal(protocol.EventFrame{Type: protocol.TypeEvent, Event: d.Event})
	if err != nil {
		return err
	}
	if mp, ok := p.Broker.(broker.MultiPublisher); ok {
		topics := make([]string, len(d.Recipients))
		for i, r := range d.Recipients {
			topics[i] = broker.UserTopic(r)
		}
		return mp.PublishMany(ctx, topics, frame)
	}
	var errs []error
	for _, r := range d.Recipients {
		if err := p.Broker.Publish(ctx, broker.UserTopic(r), frame); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// BrokerNotifier publishes ephemeral frames to a user's topic.
type BrokerNotifier struct {
	Broker broker.Broker
}

func (n BrokerNotifier) Notify(ctx context.Context, user uuid.UUID, frame []byte) {
	_ = n.Broker.Publish(ctx, broker.UserTopic(user), frame)
}

// FaultMode controls FaultyPublisher.
type FaultMode int32

const (
	PassThrough FaultMode = iota
	Drop                  // silently lose the publish (returns nil)
	Fail                  // return an error without publishing
	Delay                 // publish after Delay elapses
)

var ErrPublishInjected = errors.New("publish: injected failure")

// FaultyPublisher is a test decorator that can drop, fail or delay live
// delivery. It never affects what was committed.
type FaultyPublisher struct {
	Next  Publisher
	mode  atomic.Int32
	left  atomic.Int64 // number of publishes the mode applies to; <0 = all
	delay atomic.Int64

	mu      sync.Mutex
	dropped []protocol.Event
	wg      sync.WaitGroup
}

func NewFaultyPublisher(next Publisher) *FaultyPublisher {
	f := &FaultyPublisher{Next: next}
	f.left.Store(-1)
	return f
}

// Set applies mode to the next n publishes (n < 0: until changed).
func (f *FaultyPublisher) Set(mode FaultMode, n int) {
	f.left.Store(int64(n))
	f.mode.Store(int32(mode))
}

func (f *FaultyPublisher) SetDelay(d time.Duration) { f.delay.Store(int64(d)) }

// Dropped returns events that were dropped or failed.
func (f *FaultyPublisher) Dropped() []protocol.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]protocol.Event(nil), f.dropped...)
}

// Wait blocks until delayed publishes have been delivered.
func (f *FaultyPublisher) Wait() { f.wg.Wait() }

func (f *FaultyPublisher) current() FaultMode {
	mode := FaultMode(f.mode.Load())
	if mode == PassThrough {
		return mode
	}
	left := f.left.Load()
	if left < 0 {
		return mode
	}
	if left == 0 || f.left.Add(-1) < 0 {
		return PassThrough
	}
	return mode
}

func (f *FaultyPublisher) Publish(ctx context.Context, d Delivery) error {
	switch f.current() {
	case Drop:
		f.record(d.Event)
		return nil
	case Fail:
		f.record(d.Event)
		return ErrPublishInjected
	case Delay:
		f.wg.Add(1)
		go func() {
			defer f.wg.Done()
			time.Sleep(time.Duration(f.delay.Load()))
			_ = f.Next.Publish(context.Background(), d)
		}()
		return nil
	}
	return f.Next.Publish(ctx, d)
}

func (f *FaultyPublisher) record(ev protocol.Event) {
	f.mu.Lock()
	f.dropped = append(f.dropped, ev)
	f.mu.Unlock()
}
