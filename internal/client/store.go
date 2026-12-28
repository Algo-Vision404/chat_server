package client

import (
	"sync"

	"github.com/google/uuid"
)

// CursorStore persists, per conversation, the seq of the last event the
// application has fully processed. The client calls Set only after OnEvent
// returns, so a crash never skips an event.
type CursorStore interface {
	Get(conv uuid.UUID) (seq int64, ok bool)
	Set(conv uuid.UUID, seq int64)
	Delete(conv uuid.UUID)
	All() map[uuid.UUID]int64
}

// MemoryStore is a goroutine-safe in-memory CursorStore.
type MemoryStore struct {
	mu sync.Mutex
	m  map[uuid.UUID]int64
}

func NewMemoryStore() *MemoryStore { return &MemoryStore{m: map[uuid.UUID]int64{}} }

func (s *MemoryStore) Get(conv uuid.UUID) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[conv]
	return v, ok
}

func (s *MemoryStore) Set(conv uuid.UUID, seq int64) {
	s.mu.Lock()
	s.m[conv] = seq
	s.mu.Unlock()
}

func (s *MemoryStore) Delete(conv uuid.UUID) {
	s.mu.Lock()
	delete(s.m, conv)
	s.mu.Unlock()
}

func (s *MemoryStore) All() map[uuid.UUID]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uuid.UUID]int64, len(s.m))
	for k, v := range s.m {
		out[k] = v
	}
	return out
}
