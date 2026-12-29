//go:build faultinject

// Package crash runs the server as a subprocess and kills it at the
// send-path failure points and at random moments under load, then checks
// the durability invariants after restart.
package crash

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/client"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

var serverBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "chatcrash")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	serverBin = filepath.Join(dir, "chatserver_fault.exe")
	root, err := moduleRoot()
	if err == nil {
		cmd := exec.Command("go", "build", "-tags", "faultinject", "-o", serverBin, "./cmd/chatserver")
		cmd.Dir = root
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		err = cmd.Run()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "build server:", err)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func moduleRoot() (string, error) {
	out, err := exec.Command("go", "env", "GOMOD").Output()
	if err != nil {
		return "", err
	}
	return filepath.Dir(strings.TrimSpace(string(out))), nil
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

// server is one subprocess lifetime.
type server struct {
	cmd    *exec.Cmd
	stderr *bytes.Buffer
	done   chan struct{}
	err    error
}

type cluster struct {
	t    *testing.T
	db   *testutil.TestDB
	addr string
	base string
	ws   string
	cur  *server
	logs []string
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	addr := freePort(t)
	c := &cluster{t: t, db: testutil.NewDB(t), addr: addr, base: "http://" + addr, ws: "ws://" + addr + "/v1/ws"}
	t.Cleanup(func() {
		if c.cur != nil {
			c.kill()
		}
		if t.Failed() {
			for i, l := range c.logs {
				t.Logf("--- server run %d stderr (tail) ---\n%s", i, tail(l, 3000))
			}
		}
	})
	return c
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

// start launches the server; faultKill is "" or "<point>[:<nth>]".
func (c *cluster) start(faultKill string) {
	c.t.Helper()
	cmd := exec.Command(serverBin)
	cmd.Env = append(os.Environ(),
		"CHAT_ADDR="+c.addr,
		"CHAT_DATABASE_URL="+c.db.DSN,
		"CHAT_LOG_LEVEL=info",
		"CHAT_WATERMARK_INTERVAL=300ms",
		"CHAT_SNAPSHOT_INTERVAL=900ms",
		"CHAT_PRESENCE_GRACE=500ms",
		"CHAT_SHUTDOWN_TIMEOUT=2s",
		"CHAT_RATE_USER_PER_SEC=100000", "CHAT_RATE_USER_BURST=100000",
		"CHAT_RATE_IP_PER_SEC=100000", "CHAT_RATE_IP_BURST=100000",
		"CHAT_RATE_AUTH_PER_SEC=100000", "CHAT_RATE_AUTH_BURST=100000",
		"CHAT_RATE_SYNC_PER_SEC=100000", "CHAT_RATE_SYNC_BURST=100000",
		"CHAT_FAULT_KILL="+faultKill,
	)
	s := &server{cmd: cmd, stderr: &bytes.Buffer{}, done: make(chan struct{})}
	cmd.Stderr = &lockedWriter{w: s.stderr}
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	go func() { s.err = cmd.Wait(); close(s.done) }()
	c.cur = s
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := http.Get(c.base + "/readyz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		select {
		case <-s.done:
			c.t.Fatalf("server exited during startup: %v\n%s", s.err, s.stderr.String())
		default:
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("server not ready\n%s", s.stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// waitExit waits for the fault-injected self-kill and returns its exit code.
func (c *cluster) waitExit(timeout time.Duration) int {
	c.t.Helper()
	select {
	case <-c.cur.done:
	case <-time.After(timeout):
		c.t.Fatalf("server did not die at the fault point\n%s", c.cur.stderr.String())
	}
	c.logs = append(c.logs, c.cur.stderr.String())
	code := -1
	var ee *exec.ExitError
	if errors.As(c.cur.err, &ee) {
		code = ee.ExitCode()
	}
	c.cur = nil
	return code
}

// kill terminates the process abruptly (TerminateProcess / SIGKILL).
func (c *cluster) kill() {
	if c.cur == nil {
		return
	}
	_ = c.cur.cmd.Process.Kill()
	<-c.cur.done
	c.logs = append(c.logs, c.cur.stderr.String())
	c.cur = nil
}

func (c *cluster) post(path, token string, body, out any) int {
	c.t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest("POST", c.base+path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		_ = json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}

type account struct {
	ID    uuid.UUID
	Token string
}

func (c *cluster) signup(name string) account {
	c.t.Helper()
	var tok struct {
		AccessToken string `json:"access_token"`
		User        struct {
			ID uuid.UUID `json:"id"`
		} `json:"user"`
	}
	if code := c.post("/v1/auth/signup", "", map[string]string{"username": name, "password": "password123"}, &tok); code != 201 {
		c.t.Fatalf("signup %s = %d", name, code)
	}
	return account{ID: tok.User.ID, Token: tok.AccessToken}
}

func (c *cluster) group(owner account, members ...account) uuid.UUID {
	c.t.Helper()
	ids := make([]uuid.UUID, len(members))
	for i, m := range members {
		ids[i] = m.ID
	}
	var conv struct {
		ID uuid.UUID `json:"id"`
	}
	if code := c.post("/v1/conversations/groups", owner.Token, map[string]any{"title": "crash", "member_ids": ids}, &conv); code != 201 {
		c.t.Fatalf("create group = %d", code)
	}
	// Membership needs consent: each invitee accepts.
	for _, m := range members {
		if code := c.post("/v1/invitations/"+conv.ID.String()+"/accept", m.Token, map[string]any{}, nil); code != 200 {
			c.t.Fatalf("accept invitation = %d", code)
		}
	}
	return conv.ID
}

// peer is a client-library user whose cursor store survives restarts.
type peer struct {
	c      *client.Client
	store  *client.MemoryStore
	mu     sync.Mutex
	seqs   map[uuid.UUID][]int64
	cancel context.CancelFunc
	done   chan struct{}
}

func (c *cluster) connect(a account) *peer {
	c.t.Helper()
	p := &peer{store: client.NewMemoryStore(), seqs: map[uuid.UUID][]int64{}, done: make(chan struct{})}
	ready := make(chan struct{}, 1)
	p.c = client.New(client.Options{
		URL: c.ws, Token: client.StaticToken(a.Token), Store: p.store,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		MinBackoff:     20 * time.Millisecond,
		MaxBackoff:     200 * time.Millisecond,
		RequestTimeout: time.Second,
		SyncTimeout:    2 * time.Second,
		OnEvent: func(ev protocol.Event) {
			p.mu.Lock()
			p.seqs[ev.ConversationID] = append(p.seqs[ev.ConversationID], ev.Seq)
			p.mu.Unlock()
		},
		OnReady: func() {
			select {
			case ready <- struct{}{}:
			default:
			}
		},
		OnFrame: func(string, []byte) {},
	})
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	go func() { defer close(p.done); _ = p.c.Run(ctx) }()
	c.t.Cleanup(func() { cancel(); <-p.done })
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		c.t.Fatal("client never became ready")
	}
	return p
}

func (p *peer) waitCursor(t *testing.T, conv uuid.UUID, seq int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for p.c.Cursor(conv) < seq {
		if time.Now().After(deadline) {
			t.Fatalf("cursor %d, want %d (stats %+v)", p.c.Cursor(conv), seq, p.c.Stats())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// appliedInOrder checks the peer applied 1..last exactly once, in order.
func (p *peer) appliedInOrder(t *testing.T, conv uuid.UUID, last int64) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	got := p.seqs[conv]
	if int64(len(got)) != last {
		t.Fatalf("applied %d events, want %d", len(got), last)
	}
	for i, s := range got {
		if s != int64(i+1) {
			t.Fatalf("applied seq %d at position %d", s, i)
		}
	}
}

// invariants checks Postgres after restart: gapless sequences, one message
// per client_msg_id, and every ACKed message present with its ACKed seq.
func (c *cluster) invariants(conv uuid.UUID, acked map[string]int64) int64 {
	c.t.Helper()
	ctx := context.Background()
	pool := c.db.Pool
	var last, n, max int64
	if err := pool.QueryRow(ctx, `SELECT last_seq FROM conversations WHERE id = $1`, conv).Scan(&last); err != nil {
		c.t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*), COALESCE(max(seq),0) FROM events WHERE conversation_id = $1`, conv).Scan(&n, &max); err != nil {
		c.t.Fatal(err)
	}
	if n != last || max != last {
		c.t.Fatalf("not gapless: events=%d max=%d last_seq=%d", n, max, last)
	}
	var dups int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT client_msg_id FROM messages WHERE conversation_id = $1
		GROUP BY sender_id, client_msg_id HAVING count(*) > 1) d`, conv).Scan(&dups); err != nil {
		c.t.Fatal(err)
	}
	if dups != 0 {
		c.t.Fatalf("%d duplicated client_msg_ids", dups)
	}
	for id, seq := range acked {
		var got int64
		if err := pool.QueryRow(ctx, `SELECT seq FROM messages WHERE conversation_id = $1 AND client_msg_id = $2`, conv, id).Scan(&got); err != nil {
			c.t.Fatalf("acked message %s missing: %v", id, err)
		}
		if got != seq {
			c.t.Fatalf("acked message %s: ack seq %d, stored seq %d", id, seq, got)
		}
	}
	return last
}

func (c *cluster) messageCount(conv uuid.UUID, clientMsgID string) int {
	c.t.Helper()
	var n int
	if err := c.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM messages WHERE conversation_id = $1 AND client_msg_id = $2`, conv, clientMsgID).Scan(&n); err != nil {
		c.t.Fatal(err)
	}
	return n
}

func (c *cluster) lastSeq(conv uuid.UUID) int64 {
	c.t.Helper()
	var n int64
	if err := c.db.Pool.QueryRow(context.Background(), `SELECT last_seq FROM conversations WHERE id = $1`, conv).Scan(&n); err != nil {
		c.t.Fatal(err)
	}
	return n
}
