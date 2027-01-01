// Command loadgen drives many simultaneous client-library connections with
// mixed traffic (messages, typing, read receipts) and reports throughput,
// ACK and end-to-end delivery latency, connections held, and whether every
// client converged on Postgres afterwards.
//
// Self-hosted (default): starts the server in-process on a scratch
// database, optionally as two nodes sharing Redis:
//
//	go run ./cmd/loadgen -users 500 -duration 60s
//	go run ./cmd/loadgen -users 500 -duration 60s -nodes 2
//
// Against an external server (configure its rate limits for the load):
//
//	go run ./cmd/loadgen -base http://127.0.0.1:8080 -users 200
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/app"
	"chatserver/internal/broker/redisbroker"
	"chatserver/internal/client"
	"chatserver/internal/config"
	"chatserver/internal/db"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

type options struct {
	base      string
	users     int
	groupSize int
	rate      float64
	duration  time.Duration
	ramp      float64
	nodes     int
	redisURL  string
	typingPct float64
	readPct   float64
	dbPool    int
}

func main() {
	var o options
	flag.StringVar(&o.base, "base", "", "external server base URL (empty: self-host)")
	flag.IntVar(&o.users, "users", 500, "simulated users (one connection each)")
	flag.IntVar(&o.groupSize, "group-size", 5, "members per group conversation")
	flag.Float64Var(&o.rate, "rate", 0.5, "messages per second per user")
	flag.DurationVar(&o.duration, "duration", 60*time.Second, "traffic duration")
	flag.Float64Var(&o.ramp, "ramp", 100, "new connections per second during ramp-up")
	flag.IntVar(&o.nodes, "nodes", 1, "self-hosted nodes (2 uses the Redis broker)")
	flag.StringVar(&o.redisURL, "redis", "redis://localhost:56379/0", "Redis URL for -nodes 2")
	flag.Float64Var(&o.typingPct, "typing", 0.2, "fraction of sends preceded by a typing indicator")
	flag.Float64Var(&o.readPct, "read", 0.1, "fraction of received messages answered with a read receipt")
	flag.IntVar(&o.dbPool, "db-pool", 0, "self-host: pgx pool_max_conns per node (0: pgx default, max(4, CPUs))")
	flag.Parse()
	if err := run(o); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

// ---- self-hosting ----

type cluster struct {
	bases []string
	pool  *pgxpool.Pool
	apps  []*app.App
	close []func()
}

func (c *cluster) Close() {
	for i := len(c.close) - 1; i >= 0; i-- {
		c.close[i]()
	}
}

func selfHost(o options) (*cluster, error) {
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := &cluster{}
	dsn, _, drop, err := testutil.CreateDatabase(ctx)
	if err != nil {
		return nil, err
	}
	c.close = append(c.close, func() { _ = drop() })
	if err := db.MigrateUp(dsn); err != nil {
		c.Close()
		return nil, err
	}
	if o.dbPool > 0 {
		dsn += "&pool_max_conns=" + strconv.Itoa(o.dbPool)
	}
	cfg := config.Default()
	cfg.DatabaseURL = dsn
	// Load comes from one IP and far faster than people type: lift the
	// abuse limits. Password hashing is made cheap so setup is quick; it
	// is not on the measured path.
	cfg.RateIPPerSec, cfg.RateIPBurst = 1e6, 1e6
	cfg.RateAuthPerSec, cfg.RateAuthBurst = 1e6, 1e6
	cfg.RateUserPerSec, cfg.RateUserBurst = 1e6, 1e6
	cfg.ArgonMemoryKiB, cfg.ArgonTime = 1024, 1
	for i := 0; i < o.nodes; i++ {
		pool, err := db.Open(ctx, dsn)
		if err != nil {
			c.Close()
			return nil, err
		}
		c.close = append(c.close, pool.Close)
		if c.pool == nil {
			c.pool = pool
		}
		var opts []app.Option
		if o.nodes > 1 {
			rb, err := redisbroker.New(ctx, o.redisURL, quiet)
			if err != nil {
				c.Close()
				return nil, fmt.Errorf("redis (docker compose up -d redis): %w", err)
			}
			opts = append(opts, app.WithBroker(rb))
		}
		a, err := app.New(cfg, pool, quiet, opts...)
		if err != nil {
			c.Close()
			return nil, err
		}
		srv := httptest.NewServer(a.Handler())
		c.apps = append(c.apps, a)
		c.bases = append(c.bases, srv.URL)
		c.close = append(c.close, srv.Close, func() {
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = a.Shutdown(sctx)
		})
	}
	return c, nil
}

// ---- HTTP setup ----

var httpClient = &http.Client{Timeout: 30 * time.Second}

func post(base, path, token string, body, out any) error {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest("POST", base+path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("POST %s: %d %s", path, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

type user struct {
	idx   int
	id    uuid.UUID
	token string
	base  string
	conv  uuid.UUID
	c     *client.Client
}

// ---- measurements ----

type samples struct {
	mu sync.Mutex
	d  []time.Duration
}

func (s *samples) add(d time.Duration) { s.mu.Lock(); s.d = append(s.d, d); s.mu.Unlock() }

func (s *samples) summary() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.d) == 0 {
		return "n=0"
	}
	slices.Sort(s.d)
	q := func(p float64) time.Duration {
		i := int(math.Ceil(p*float64(len(s.d)))) - 1
		return s.d[max(0, min(i, len(s.d)-1))]
	}
	r := func(d time.Duration) string { return fmt.Sprintf("%.1fms", float64(d.Microseconds())/1000) }
	return fmt.Sprintf("n=%d p50=%s p95=%s p99=%s max=%s", len(s.d), r(q(.5)), r(q(.95)), r(q(.99)), r(s.d[len(s.d)-1]))
}

func (s *samples) count() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.d) }

func run(o options) error {
	if o.users < 2 || o.groupSize < 2 {
		return errors.New("need -users >= 2 and -group-size >= 2")
	}
	var bases []string
	var cl *cluster
	if o.base == "" {
		var err error
		cl, err = selfHost(o)
		if err != nil {
			return err
		}
		defer cl.Close()
		bases = cl.bases
	} else {
		bases = []string{strings.TrimRight(o.base, "/")}
	}
	fmt.Printf("target: %s (%d node(s))\n", strings.Join(bases, ", "), len(bases))
	fmt.Printf("load: %d users, groups of %d, %.2f msg/s per user (%.0f msg/s offered), %s\n",
		o.users, o.groupSize, o.rate, o.rate*float64(o.users), o.duration)

	// Accounts and groups.
	run := strconv.FormatInt(time.Now().Unix()%1e6, 36)
	users := make([]*user, o.users)
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	var setupErr atomic.Value
	start := time.Now()
	for i := range users {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			base := bases[i%len(bases)]
			var tok struct {
				AccessToken string `json:"access_token"`
				User        struct {
					ID uuid.UUID `json:"id"`
				} `json:"user"`
			}
			if err := post(base, "/v1/auth/signup", "", map[string]string{"username": fmt.Sprintf("lg%s_%d", run, i), "password": "password123"}, &tok); err != nil {
				setupErr.Store(err)
				return
			}
			users[i] = &user{idx: i, id: tok.User.ID, token: tok.AccessToken, base: base}
		}(i)
	}
	wg.Wait()
	if err, _ := setupErr.Load().(error); err != nil {
		return fmt.Errorf("signup: %w", err)
	}
	groups := map[uuid.UUID][]*user{}
	for g := 0; g*o.groupSize < len(users); g++ {
		members := users[g*o.groupSize : min((g+1)*o.groupSize, len(users))]
		if len(members) < 2 {
			members = append(members, users[0])
		}
		ids := make([]uuid.UUID, 0, len(members)-1)
		for _, m := range members[1:] {
			ids = append(ids, m.id)
		}
		var conv struct {
			ID uuid.UUID `json:"id"`
		}
		if err := post(members[0].base, "/v1/conversations/groups", members[0].token, map[string]any{"title": "load", "member_ids": ids}, &conv); err != nil {
			return fmt.Errorf("create group: %w", err)
		}
		// Membership needs consent: each invitee accepts.
		for _, m := range members[1:] {
			if err := post(m.base, "/v1/invitations/"+conv.ID.String()+"/accept", m.token, map[string]any{}, nil); err != nil {
				return fmt.Errorf("accept invitation: %w", err)
			}
		}
		for _, m := range members {
			if m.conv == uuid.Nil {
				m.conv = conv.ID
			}
		}
		groups[conv.ID] = members
	}
	fmt.Printf("setup: %d accounts, %d groups in %s\n", len(users), len(groups), time.Since(start).Round(time.Millisecond))

	// Connections, ramped.
	var ackLat, delLat samples
	var sent, sendErrs, delivered, receipts, typing atomic.Int64
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var runWG sync.WaitGroup
	ready := make(chan struct{}, len(users))
	start = time.Now()
	for _, u := range users {
		u := u
		wsURL := "ws" + strings.TrimPrefix(u.base, "http") + "/v1/ws"
		var once sync.Once
		u.c = client.New(client.Options{
			URL: wsURL, Token: client.StaticToken(u.token), Logger: quiet,
			OnReady: func() { once.Do(func() { ready <- struct{}{} }) },
			OnEvent: func(ev protocol.Event) {
				if ev.Type != protocol.EventMessage || ev.ActorID == nil || *ev.ActorID == u.id {
					return
				}
				var p protocol.MessagePayload
				if json.Unmarshal(ev.Payload, &p) == nil {
					if ts, ok := strings.CutPrefix(p.Body, "t="); ok {
						if i := strings.IndexByte(ts, '|'); i > 0 {
							if n, err := strconv.ParseInt(ts[:i], 10, 64); err == nil {
								delLat.add(time.Since(time.Unix(0, n)))
								delivered.Add(1)
							}
						}
					}
				}
				if rand.Float64() < o.readPct && ctx.Err() == nil {
					conv, seq := ev.ConversationID, ev.Seq
					go func() {
						rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
						defer rcancel()
						if ack, err := u.c.MarkRead(rctx, conv, seq); err == nil && !ack.Noop {
							receipts.Add(1)
						}
					}()
				}
			},
			OnFrame: func(string, []byte) {},
		})
		runWG.Add(1)
		go func() { defer runWG.Done(); _ = u.c.Run(ctx) }()
		if o.ramp > 0 {
			time.Sleep(time.Duration(float64(time.Second) / o.ramp))
		}
	}
	for range users {
		select {
		case <-ready:
		case <-time.After(60 * time.Second):
			return errors.New("not all clients became ready within 60s")
		}
	}
	held := len(users)
	fmt.Printf("connected: %d connections in %s\n", held, time.Since(start).Round(time.Millisecond))

	// Traffic.
	stop := make(chan struct{})
	var sendWG sync.WaitGroup
	trafficStart := time.Now()
	for _, u := range users {
		u := u
		sendWG.Add(1)
		go func() {
			defer sendWG.Done()
			for {
				wait := time.Duration(rand.ExpFloat64() / o.rate * float64(time.Second))
				select {
				case <-stop:
					return
				case <-time.After(wait):
				}
				if rand.Float64() < o.typingPct {
					u.c.Typing(u.conv, "start")
					typing.Add(1)
				}
				body := fmt.Sprintf("t=%d|load message from user %d", time.Now().UnixNano(), u.idx)
				sctx, scancel := context.WithTimeout(ctx, 30*time.Second)
				t0 := time.Now()
				_, err := u.c.Send(sctx, u.conv, body)
				scancel()
				if err != nil {
					sendErrs.Add(1)
					continue
				}
				ackLat.add(time.Since(t0))
				sent.Add(1)
			}
		}()
	}
	progress := time.NewTicker(10 * time.Second)
	deadline := time.After(o.duration)
loop:
	for {
		select {
		case <-progress.C:
			fmt.Printf("  +%3.0fs  acked=%d delivered=%d\n", time.Since(trafficStart).Seconds(), sent.Load(), delivered.Load())
		case <-deadline:
			break loop
		}
	}
	progress.Stop()
	close(stop)
	sendWG.Wait()
	elapsed := time.Since(trafficStart)

	// Convergence: every client reaches its conversation's last_seq.
	convStart := time.Now()
	lastSeq := map[uuid.UUID]int64{}
	for conv, members := range groups {
		var detail struct {
			LastSeq int64 `json:"last_seq"`
		}
		req, _ := http.NewRequest("GET", members[0].base+"/v1/conversations/"+conv.String(), nil)
		req.Header.Set("Authorization", "Bearer "+members[0].token)
		resp, err := httpClient.Do(req)
		if err != nil {
			return err
		}
		_ = json.NewDecoder(resp.Body).Decode(&detail)
		resp.Body.Close()
		lastSeq[conv] = detail.LastSeq
	}
	time.Sleep(500 * time.Millisecond) // let in-flight receipts settle
	for conv, members := range groups {
		var d struct {
			LastSeq int64 `json:"last_seq"`
		}
		req, _ := http.NewRequest("GET", members[0].base+"/v1/conversations/"+conv.String(), nil)
		req.Header.Set("Authorization", "Bearer "+members[0].token)
		if resp, err := httpClient.Do(req); err == nil {
			_ = json.NewDecoder(resp.Body).Decode(&d)
			resp.Body.Close()
			lastSeq[conv] = d.LastSeq
		}
	}
	converged := true
	for conv, members := range groups {
		for _, m := range members {
			if m.conv != conv {
				continue
			}
			for wait := time.Now().Add(30 * time.Second); m.c.Cursor(conv) < lastSeq[conv]; {
				if time.Now().After(wait) {
					converged = false
					fmt.Printf("  NOT CONVERGED: user %d cursor %d < %d\n", m.idx, m.c.Cursor(conv), lastSeq[conv])
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
	}
	convTook := time.Since(convStart)

	var reconnects, gaps, syncs int64
	for _, u := range users {
		st := u.c.Stats()
		reconnects += st.Connects - 1
		gaps += st.Gaps
		syncs += st.SyncRequests
	}
	fmt.Println()
	fmt.Println("## Results")
	fmt.Printf("connections held      %d (reconnects during run: %d)\n", held, reconnects)
	fmt.Printf("messages acked        %d in %s = %.1f msg/s (send errors: %d)\n", sent.Load(), elapsed.Round(time.Second), float64(sent.Load())/elapsed.Seconds(), sendErrs.Load())
	fmt.Printf("live deliveries       %d = %.1f/s\n", delivered.Load(), float64(delivered.Load())/elapsed.Seconds())
	fmt.Printf("read receipts acked   %d; typing frames sent %d\n", receipts.Load(), typing.Load())
	fmt.Printf("send -> ACK           %s\n", ackLat.summary())
	fmt.Printf("send -> recipient     %s\n", delLat.summary())
	fmt.Printf("client gaps / syncs   %d gaps detected, %d sync requests (includes initial history)\n", gaps, syncs)
	fmt.Printf("convergence           %v (all cursors == last_seq after %s)\n", converged, convTook.Round(time.Millisecond))
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fmt.Printf("process               %d goroutines, %.0f MiB heap in use (loadgen%s)\n", runtime.NumGoroutine(), float64(ms.HeapInuse)/(1<<20),
		map[bool]string{true: " + server", false: ""}[cl != nil])

	if cl != nil {
		ok, err := invariants(cl.pool)
		if err != nil {
			return err
		}
		fmt.Printf("postgres invariants   %s\n", ok)
		for i := range cl.apps {
			resp, err := http.Get(cl.bases[i] + "/metrics")
			if err == nil {
				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				var parts []string
				for _, line := range strings.Split(string(b), "\n") {
					for _, p := range []string{"chat_publish_errors_total ", "chat_slow_consumer_disconnects_total ", "chat_dropped_frames_total ",
						"chat_heartbeat_db_queries_total ", "chat_heartbeat_tick_seconds_sum ", "chat_heartbeat_tick_seconds_count "} {
						if strings.HasPrefix(line, p) {
							parts = append(parts, strings.TrimSpace(line))
						}
					}
				}
				fmt.Printf("node %d metrics        %s\n", i+1, strings.Join(parts, ", "))
			}
		}
	}
	cancel()
	runWG.Wait()
	if !converged || sendErrs.Load() > 0 {
		return errors.New("run did not meet its invariants")
	}
	return nil
}

// invariants checks gapless sequences and one copy per client_msg_id.
func invariants(pool *pgxpool.Pool) (string, error) {
	ctx := context.Background()
	var badSeq, dups, convs, events int64
	err := pool.QueryRow(ctx, `SELECT count(*) FROM conversations c
		WHERE c.last_seq <> (SELECT count(*) FROM events e WHERE e.conversation_id = c.id)
		   OR c.last_seq <> COALESCE((SELECT max(seq) FROM events e WHERE e.conversation_id = c.id), 0)`).Scan(&badSeq)
	if err != nil {
		return "", err
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT 1 FROM messages GROUP BY conversation_id, sender_id, client_msg_id HAVING count(*) > 1) d`).Scan(&dups); err != nil {
		return "", err
	}
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM conversations`).Scan(&convs)
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&events)
	status := "ok"
	if badSeq > 0 || dups > 0 {
		status = "VIOLATED"
	}
	return fmt.Sprintf("%s (%d conversations, %d events, %d with gaps, %d duplicated client_msg_ids)", status, convs, events, badSeq, dups), nil
}
