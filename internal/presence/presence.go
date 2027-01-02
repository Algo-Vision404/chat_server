// Package presence tracks online/away/offline status and persists
// last_seen.
//
// Status is ephemeral and aggregated across a user's connections on this
// node: online while any connection is active, away when none has reported
// activity for AwayAfter, offline once the last connection has been closed
// for longer than the grace period (so a quick reconnect does not flicker).
// The transition to offline writes users.last_seen.
//
// Updates go only to users who currently share a conversation with the
// subject; the audience is recomputed from Postgres for every change, so
// updates stop as soon as membership ends. last_seen is included only when
// the subject's privacy setting allows it.
//
// Multi-node note: the tracker is per node. With several nodes, connection
// sets must be aggregated in a shared store (e.g. Redis) before deciding a
// transition; the Service API stays the same.
package presence

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/broker"
	"chatserver/internal/chat"
	"chatserver/internal/httpx"
	"chatserver/internal/protocol"
)

const (
	VisibilityMembers = "members"
	VisibilityNobody  = "nobody"
)

type Config struct {
	AwayAfter time.Duration
	Grace     time.Duration
	// Failed deliveries are retried with exponential backoff from
	// RetryBase up to RetryMax, until they succeed or a newer status for
	// the same user supersedes them.
	RetryBase time.Duration
	RetryMax  time.Duration
}

type userState struct {
	conns    map[uint64]time.Time // conn id -> last activity
	status   string
	graceGen uint64
	grace    *time.Timer
}

type change struct {
	id     uint64 // increases with every emitted change
	user   uuid.UUID
	status string
	at     time.Time
	tries  int
}

type Service struct {
	pool   *pgxpool.Pool
	chat   *chat.Service
	broker broker.Broker
	log    *slog.Logger
	cfg    Config

	mu    sync.Mutex
	users map[uuid.UUID]*userState
	gen   uint64

	// Delivery queue. Only a user's latest status matters, so the queue
	// holds at most one pending change per user: a newer change replaces
	// an older one instead of queueing behind it. Nothing is dropped, and
	// memory is bounded by the number of users, not the number of changes.
	qmu     sync.Mutex
	pending map[uuid.UUID]*change
	order   []uuid.UUID          // users with a pending change, FIFO
	latest  map[uuid.UUID]uint64 // id of each user's newest undelivered change
	nextID  uint64
	wake    chan struct{}

	stop   chan struct{}
	wg     sync.WaitGroup
	closed bool
}

func New(pool *pgxpool.Pool, c *chat.Service, b broker.Broker, log *slog.Logger, cfg Config) *Service {
	if cfg.AwayAfter <= 0 {
		cfg.AwayAfter = 5 * time.Minute
	}
	if cfg.Grace <= 0 {
		cfg.Grace = 10 * time.Second
	}
	if cfg.RetryBase <= 0 {
		cfg.RetryBase = 200 * time.Millisecond
	}
	if cfg.RetryMax < cfg.RetryBase {
		cfg.RetryMax = 30 * time.Second
	}
	s := &Service{pool: pool, chat: c, broker: b, log: log, cfg: cfg,
		users: map[uuid.UUID]*userState{}, pending: map[uuid.UUID]*change{}, latest: map[uuid.UUID]uint64{},
		wake: make(chan struct{}, 1), stop: make(chan struct{})}
	s.wg.Add(2)
	go s.dispatchLoop()
	go s.awayLoop()
	return s
}

// emitLocked queues a status change; the caller holds s.mu, which keeps
// changes for a user in transition order.
func (s *Service) emitLocked(user uuid.UUID, status string) {
	if s.closed {
		return
	}
	// Postgres timestamps have microsecond precision; truncate so the live
	// frame, the stored value and the REST snapshot agree exactly.
	s.enqueue(&change{user: user, status: status, at: time.Now().UTC().Truncate(time.Microsecond)}, true)
}

// enqueue adds ch to the queue, replacing any pending change for the same
// user. A retry (fresh=false) is discarded if a newer change for the user
// has been emitted since, so an old status never overwrites a new one.
func (s *Service) enqueue(ch *change, fresh bool) {
	s.qmu.Lock()
	if fresh {
		s.nextID++
		ch.id = s.nextID
		s.latest[ch.user] = ch.id
	} else if s.latest[ch.user] != ch.id {
		s.qmu.Unlock()
		return
	}
	if _, queued := s.pending[ch.user]; !queued {
		s.order = append(s.order, ch.user)
	}
	s.pending[ch.user] = ch
	s.qmu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// take removes and returns every pending change, oldest user first.
func (s *Service) take() []*change {
	s.qmu.Lock()
	defer s.qmu.Unlock()
	out := make([]*change, 0, len(s.order))
	for _, u := range s.order {
		out = append(out, s.pending[u])
		delete(s.pending, u)
	}
	s.order = s.order[:0]
	return out
}

// delivered forgets a user's change once it is the newest one delivered.
func (s *Service) delivered(ch *change) {
	s.qmu.Lock()
	if s.latest[ch.user] == ch.id {
		delete(s.latest, ch.user)
	}
	s.qmu.Unlock()
}

// retry schedules another attempt with exponential backoff.
func (s *Service) retry(ch *change, err error) {
	ch.tries++
	wait := s.cfg.RetryBase << min(ch.tries-1, 16)
	if wait > s.cfg.RetryMax || wait <= 0 {
		wait = s.cfg.RetryMax
	}
	s.log.Warn("presence: delivery failed; will retry", "user_id", ch.user, "status", ch.status,
		"attempt", ch.tries, "retry_in", wait, "err", err)
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	time.AfterFunc(wait, func() { s.enqueue(ch, false) })
}

func (s *Service) Connect(user uuid.UUID, connID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.users[user]
	if st == nil {
		st = &userState{conns: map[uint64]time.Time{}, status: protocol.PresenceOffline}
		s.users[user] = st
	}
	if st.grace != nil {
		st.grace.Stop()
		st.grace = nil
	}
	st.conns[connID] = time.Now()
	if st.status != protocol.PresenceOnline {
		st.status = protocol.PresenceOnline
		s.emitLocked(user, st.status)
	}
}

func (s *Service) Activity(user uuid.UUID, connID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.users[user]
	if st == nil {
		return
	}
	if _, ok := st.conns[connID]; !ok {
		return
	}
	st.conns[connID] = time.Now()
	if st.status == protocol.PresenceAway {
		st.status = protocol.PresenceOnline
		s.emitLocked(user, st.status)
	}
}

func (s *Service) Disconnect(user uuid.UUID, connID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.users[user]
	if st == nil {
		return
	}
	delete(st.conns, connID)
	if len(st.conns) > 0 || st.grace != nil {
		return
	}
	s.gen++
	gen := s.gen
	st.graceGen = gen
	st.grace = time.AfterFunc(s.cfg.Grace, func() { s.goOffline(user, gen) })
}

func (s *Service) goOffline(user uuid.UUID, gen uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.users[user]
	if st == nil || st.graceGen != gen || len(st.conns) > 0 {
		return // reconnected during the grace period
	}
	delete(s.users, user)
	s.emitLocked(user, protocol.PresenceOffline)
}

// awayLoop marks users away when none of their connections is active.
func (s *Service) awayLoop() {
	defer s.wg.Done()
	every := s.cfg.AwayAfter / 5
	if every < 10*time.Millisecond {
		every = 10 * time.Millisecond
	}
	if every > 30*time.Second {
		every = 30 * time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case now := <-t.C:
			s.mu.Lock()
			for user, st := range s.users {
				if st.status != protocol.PresenceOnline || len(st.conns) == 0 {
					continue
				}
				var latest time.Time
				for _, at := range st.conns {
					if at.After(latest) {
						latest = at
					}
				}
				if now.Sub(latest) >= s.cfg.AwayAfter {
					st.status = protocol.PresenceAway
					s.emitLocked(user, st.status)
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *Service) dispatchLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.wake:
		case <-s.stop:
			// Deliver what is already queued once, without retries.
			for _, ch := range s.take() {
				_ = s.dispatch(ch)
			}
			return
		}
		for _, ch := range s.take() {
			if err := s.dispatch(ch); err != nil {
				s.retry(ch, err)
			} else {
				s.delivered(ch)
			}
		}
	}
}

// dispatch persists last_seen (for offline) and publishes the status to
// the user's current audience. Any failure is returned so the change is
// retried; repeating a delivery is harmless (clients just set the status,
// and last_seen is written with the same value).
func (s *Service) dispatch(ch *change) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := protocol.Presence{Type: protocol.TypePresence, UserID: ch.user, Status: ch.status}
	if ch.status == protocol.PresenceOffline {
		if _, err := s.pool.Exec(ctx, `UPDATE users SET last_seen = $2 WHERE id = $1`, ch.user, ch.at); err != nil {
			return fmt.Errorf("persist last_seen: %w", err)
		}
		vis, err := s.visibility(ctx, ch.user)
		if err != nil {
			return fmt.Errorf("read visibility: %w", err)
		}
		if vis == VisibilityMembers {
			at := ch.at
			f.LastSeen = &at
		}
	}
	audience, err := s.chat.CoMembers(ctx, ch.user)
	if err != nil {
		return fmt.Errorf("load audience: %w", err)
	}
	if len(audience) == 0 {
		return nil
	}
	b, _ := json.Marshal(f)
	topics := make([]string, len(audience))
	for i, u := range audience {
		topics[i] = broker.UserTopic(u)
	}
	if mp, ok := s.broker.(broker.MultiPublisher); ok {
		return mp.PublishMany(ctx, topics, b)
	}
	var errs []error
	for _, t := range topics {
		if err := s.broker.Publish(ctx, t, b); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (s *Service) visibility(ctx context.Context, user uuid.UUID) (string, error) {
	var v string
	err := s.pool.QueryRow(ctx, `SELECT last_seen_visibility FROM user_settings WHERE user_id = $1`, user).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return VisibilityMembers, nil
	}
	return v, err
}

// Status returns the current in-memory status (offline if unknown).
func (s *Service) Status(user uuid.UUID) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.users[user]; st != nil {
		return st.status
	}
	return protocol.PresenceOffline
}

// Snapshot returns presence for every co-member of viewer.
func (s *Service) Snapshot(ctx context.Context, viewer uuid.UUID) ([]protocol.Presence, error) {
	ids, err := s.chat.CoMembers(ctx, viewer)
	if err != nil {
		return nil, err
	}
	out := make([]protocol.Presence, 0, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	strs := make([]string, len(ids))
	for i, id := range ids {
		strs[i] = id.String()
	}
	rows, err := s.pool.Query(ctx, `SELECT u.id, u.last_seen, COALESCE(us.last_seen_visibility, 'members')
		FROM users u LEFT JOIN user_settings us ON us.user_id = u.id
		WHERE u.id = ANY($1::uuid[]) ORDER BY u.id`, strs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var p protocol.Presence
		var last *time.Time
		var vis string
		if err := rows.Scan(&p.UserID, &last, &vis); err != nil {
			return nil, err
		}
		p.Type = protocol.TypePresence
		p.Status = s.Status(p.UserID)
		if p.Status == protocol.PresenceOffline && vis == VisibilityMembers && last != nil {
			t := last.UTC()
			p.LastSeen = &t
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// Close persists last_seen for everyone still tracked (graceful shutdown)
// and stops background work. No offline broadcast is sent: connections are
// being closed and clients will reconnect elsewhere.
func (s *Service) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	users := make([]string, 0, len(s.users))
	for u, st := range s.users {
		if st.grace != nil {
			st.grace.Stop()
		}
		users = append(users, u.String())
	}
	s.users = map[uuid.UUID]*userState{}
	close(s.stop)
	s.mu.Unlock()
	s.wg.Wait()
	if len(users) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `UPDATE users SET last_seen = now() WHERE id = ANY($1::uuid[])`, users)
	return err
}

// Routes registers presence and settings endpoints.
func (s *Service) Routes(mux *http.ServeMux, protect func(http.Handler) http.Handler, principal func(*http.Request) (uuid.UUID, bool)) {
	mux.Handle("GET /v1/presence", protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, _ := principal(r)
		list, err := s.Snapshot(r.Context(), user)
		if err != nil {
			httpx.WriteError(w, r, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"presence": list})
	})))
	mux.Handle("GET /v1/me/settings", protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, _ := principal(r)
		v, err := s.visibility(r.Context(), user)
		if err != nil {
			httpx.WriteError(w, r, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"last_seen_visibility": v})
	})))
	mux.Handle("PUT /v1/me/settings", protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, _ := principal(r)
		var req struct {
			LastSeenVisibility string `json:"last_seen_visibility"`
		}
		if err := httpx.DecodeJSON(w, r, &req); err != nil {
			httpx.WriteError(w, r, err)
			return
		}
		if req.LastSeenVisibility != VisibilityMembers && req.LastSeenVisibility != VisibilityNobody {
			httpx.WriteError(w, r, httpx.NewError(http.StatusBadRequest, protocol.ErrBadRequest, "last_seen_visibility must be 'members' or 'nobody'"))
			return
		}
		if _, err := s.pool.Exec(r.Context(), `INSERT INTO user_settings (user_id, last_seen_visibility) VALUES ($1, $2)
			ON CONFLICT (user_id) DO UPDATE SET last_seen_visibility = EXCLUDED.last_seen_visibility`, user, req.LastSeenVisibility); err != nil {
			httpx.WriteError(w, r, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"last_seen_visibility": req.LastSeenVisibility})
	})))
}
