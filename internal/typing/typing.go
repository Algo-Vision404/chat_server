// Package typing relays ephemeral typing indicators. Nothing is persisted:
// state lives in memory and expires after a TTL.
//
// Rules:
//   - Only active members may signal; other members receive the frame,
//     the typist does not.
//   - "start" is forwarded at most once per throttle window per
//     (user, conversation). Starts inside the window only extend expiry.
//   - Recipients get ttl_ms with each start and may expire it locally; the
//     server also sends "stop" when no start arrives within the TTL, or
//     when the client sends "stop" explicitly.
package typing

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/broker"
	"chatserver/internal/chat"
	"chatserver/internal/httpx"
	"chatserver/internal/protocol"
)

const (
	StateStart = "start"
	StateStop  = "stop"
)

type key struct{ user, conv uuid.UUID }

type entry struct {
	lastSent time.Time
	timer    *time.Timer
	gen      uint64
}

type Service struct {
	chat     *chat.Service
	broker   broker.Broker
	log      *slog.Logger
	ttl      time.Duration
	throttle time.Duration
	now      func() time.Time

	mu      sync.Mutex
	entries map[key]*entry
	gen     uint64
}

func New(c *chat.Service, b broker.Broker, log *slog.Logger, ttl, throttle time.Duration) *Service {
	if ttl <= 0 {
		ttl = 5 * time.Second
	}
	if throttle <= 0 || throttle > ttl {
		throttle = ttl / 2
	}
	return &Service{chat: c, broker: b, log: log, ttl: ttl, throttle: throttle, now: time.Now, entries: map[key]*entry{}}
}

// Active reports how many (user, conversation) pairs are currently typing.
func (s *Service) Active() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

func (s *Service) Handle(ctx context.Context, user, conv uuid.UUID, state string) error {
	if state != StateStart && state != StateStop {
		return httpx.NewError(http.StatusBadRequest, protocol.ErrBadRequest, "state must be 'start' or 'stop'")
	}
	ok, err := s.chat.IsMember(ctx, user, conv)
	if err != nil {
		return err
	}
	if !ok {
		return chat.ErrNotAMember
	}
	k := key{user, conv}

	s.mu.Lock()
	e := s.entries[k]
	if state == StateStop {
		if e == nil {
			s.mu.Unlock()
			return nil
		}
		e.timer.Stop()
		delete(s.entries, k)
		s.mu.Unlock()
		s.publish(ctx, user, conv, StateStop)
		return nil
	}

	now := s.now()
	send := e == nil || now.Sub(e.lastSent) >= s.throttle
	if e == nil {
		e = &entry{}
		s.entries[k] = e
	} else {
		e.timer.Stop()
	}
	if send {
		e.lastSent = now
	}
	s.gen++
	gen := s.gen
	e.gen = gen
	e.timer = time.AfterFunc(s.ttl, func() { s.expire(k, gen) })
	s.mu.Unlock()

	if send {
		s.publish(ctx, user, conv, StateStart)
	}
	return nil
}

func (s *Service) expire(k key, gen uint64) {
	s.mu.Lock()
	e := s.entries[k]
	if e == nil || e.gen != gen {
		s.mu.Unlock()
		return // refreshed or stopped since this timer was set
	}
	delete(s.entries, k)
	s.mu.Unlock()
	s.publish(context.Background(), k.user, k.conv, StateStop)
}

func (s *Service) publish(ctx context.Context, user, conv uuid.UUID, state string) {
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	members, err := s.chat.ActiveMembers(pctx, conv)
	if err != nil {
		s.log.Warn("typing: load members", "err", err)
		return
	}
	f := protocol.Typing{Type: protocol.TypeTyping, ConversationID: conv, UserID: user, State: state}
	if state == StateStart {
		f.TTLMS = s.ttl.Milliseconds()
	}
	b, _ := json.Marshal(f)
	for _, m := range members {
		if m == user {
			continue
		}
		_ = s.broker.Publish(pctx, broker.UserTopic(m), b)
	}
}

// Close stops all timers without sending stops.
func (s *Service) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, e := range s.entries {
		e.timer.Stop()
		delete(s.entries, k)
	}
}
