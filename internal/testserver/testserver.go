// Package testserver starts a full in-process server on an isolated
// database, plus helpers for creating users and raw WebSocket connections.
package testserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"chatserver/internal/app"
	"chatserver/internal/auth"
	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

type Server struct {
	T     testing.TB
	App   *app.App
	HTTP  *httptest.Server
	DB    *testutil.TestDB
	Cfg   config.Config
	URL   string
	WSURL string
}

// Config returns defaults suitable for tests: cheap password hashing and
// short heartbeat intervals.
func Config() config.Config {
	c := config.Default()
	c.ArgonMemoryKiB, c.ArgonTime, c.ArgonThreads = 1024, 1, 1
	c.WatermarkInterval = 200 * time.Millisecond
	c.SnapshotInterval = 600 * time.Millisecond
	c.LogLevel = "error"
	// Tests drive traffic far faster than a person; rate-limit tests set
	// their own low limits.
	c.RateUserPerSec, c.RateUserBurst = 10000, 10000
	c.RateIPPerSec, c.RateIPBurst = 10000, 10000
	c.RateAuthPerSec, c.RateAuthBurst = 10000, 10000
	c.RateSyncPerSec, c.RateSyncBurst = 10000, 10000
	c.RateTypingPerSec, c.RateTypingBurst = 10000, 10000
	return c
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// Start launches a server on a fresh database. mutate may adjust the config.
func Start(t testing.TB, mutate func(*config.Config), opts ...app.Option) *Server {
	t.Helper()
	return StartOn(t, testutil.NewDB(t), mutate, opts...)
}

// StartOn launches a server on an existing database, so several nodes can
// share one (multi-node tests). The caller owns tdb.
func StartOn(t testing.TB, tdb *testutil.TestDB, mutate func(*config.Config), opts ...app.Option) *Server {
	t.Helper()
	cfg := Config()
	if mutate != nil {
		mutate(&cfg)
	}
	a, err := app.New(cfg, tdb.Pool, quietLogger(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(a.Handler())
	s := &Server{T: t, App: a, HTTP: hs, DB: tdb, Cfg: cfg, URL: hs.URL,
		WSURL: "ws" + strings.TrimPrefix(hs.URL, "http") + "/v1/ws"}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = a.Shutdown(ctx)
		hs.CloseClientConnections()
		hs.Close()
	})
	return s
}

// User is a signed-up account.
type User struct {
	ID       uuid.UUID
	Username string
	Token    string
	Tokens   *auth.Tokens
}

func (s *Server) Signup(name string) User {
	s.T.Helper()
	tok, err := s.App.Auth.Signup(context.Background(), name, "password123")
	if err != nil {
		s.T.Fatal(err)
	}
	return User{ID: tok.User.ID, Username: name, Token: tok.AccessToken, Tokens: tok}
}

// Do performs an authenticated JSON request and decodes the response into out.
func (s *Server) Do(method, path, token string, body, out any) int {
	s.T.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, s.URL+path, rd)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.T.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		_ = json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}

// Conn is a raw protocol connection for tests.
type Conn struct {
	T     testing.TB
	WS    *websocket.Conn
	Pings chan []byte
	ctx   context.Context

	frames  chan Frame
	done    chan struct{}
	readErr error
}

// DialOptions returns dial options authenticating with token.
func DialOptions(token string) *websocket.DialOptions {
	return &websocket.DialOptions{
		Subprotocols: []string{protocol.Subprotocol},
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + token}},
	}
}

func (s *Server) Dial(token string) *Conn {
	s.T.Helper()
	c, err := s.TryDial(DialOptions(token))
	if err != nil {
		s.T.Fatalf("dial: %v", err)
	}
	return c
}

// DialURL connects to an alternative endpoint (e.g. a Proxy).
func (s *Server) DialURL(url, token string) *Conn {
	s.T.Helper()
	c, err := s.tryDialURL(url, DialOptions(token))
	if err != nil {
		s.T.Fatalf("dial %s: %v", url, err)
	}
	return c
}

func (s *Server) TryDial(opts *websocket.DialOptions) (*Conn, error) {
	return s.tryDialURL(s.WSURL, opts)
}

func (s *Server) tryDialURL(url string, opts *websocket.DialOptions) (*Conn, error) {
	pings := make(chan []byte, 64)
	opts.OnPingReceived = func(_ context.Context, p []byte) bool {
		select {
		case pings <- append([]byte(nil), p...):
		default:
		}
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, resp, err := websocket.Dial(ctx, url, opts)
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("%w (status %d)", err, resp.StatusCode)
		}
		return nil, err
	}
	ws.SetReadLimit(1 << 22)
	c := &Conn{T: s.T, WS: ws, Pings: pings, ctx: context.Background(), frames: make(chan Frame, 4096), done: make(chan struct{})}
	// A single background reader: a timed-out Read would close the socket
	// in coder/websocket, so timeouts are applied to the channel instead.
	go func() {
		defer close(c.done)
		for {
			_, data, err := ws.Read(context.Background())
			if err != nil {
				c.readErr = err
				return
			}
			var f Frame
			if json.Unmarshal(data, &f) != nil {
				continue
			}
			f.Raw = data
			c.frames <- f
		}
	}()
	s.T.Cleanup(func() { ws.CloseNow() })
	return c, nil
}

// Frame is a decoded server frame with its raw bytes.
type Frame struct {
	Type string `json:"type"`
	Raw  []byte `json:"-"`
}

func (f Frame) Decode(v any) {
	if err := json.Unmarshal(f.Raw, v); err != nil {
		panic(err)
	}
}

// Next reads the next frame, failing the test after timeout.
func (c *Conn) Next(timeout time.Duration) Frame {
	c.T.Helper()
	f, err := c.TryNext(timeout)
	if err != nil {
		c.T.Fatalf("read frame: %v", err)
	}
	return f
}

// ErrTimeout is returned by TryNext when no frame arrived in time. The
// connection stays open.
var ErrTimeout = errors.New("testserver: timed out waiting for frame")

// TryNext returns the next frame. After the connection closes, buffered
// frames are drained first, then the read error (e.g. the close status)
// is returned.
func (c *Conn) TryNext(timeout time.Duration) (Frame, error) {
	if timeout <= 0 {
		timeout = time.Millisecond
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case f := <-c.frames:
		return f, nil
	case <-c.done:
		select {
		case f := <-c.frames:
			return f, nil
		default:
			return Frame{}, c.readErr
		}
	case <-t.C:
		return Frame{}, ErrTimeout
	}
}

// Closed is closed when the server side ends the connection.
func (c *Conn) Closed() <-chan struct{} { return c.done }

// Drain discards buffered frames.
func (c *Conn) Drain() {
	for {
		select {
		case <-c.frames:
		default:
			return
		}
	}
}

// NextOf skips frames until one of type typ arrives.
func (c *Conn) NextOf(typ string, timeout time.Duration) Frame {
	c.T.Helper()
	deadline := time.Now().Add(timeout)
	for {
		left := time.Until(deadline)
		if left <= 0 {
			c.T.Fatalf("timed out waiting for %q frame", typ)
		}
		f, err := c.TryNext(left)
		if err != nil {
			c.T.Fatalf("waiting for %q: %v", typ, err)
		}
		if f.Type == typ {
			return f
		}
	}
}

// Snapshot reads all pages of one watermark snapshot of type typ,
// skipping other frames.
func (c *Conn) Snapshot(typ string, timeout time.Duration) []protocol.WatermarkFrame {
	c.T.Helper()
	var pages []protocol.WatermarkFrame
	for {
		var wf protocol.WatermarkFrame
		c.NextOf(typ, timeout).Decode(&wf)
		if len(pages) > 0 && wf.SnapshotID != pages[0].SnapshotID {
			c.T.Fatalf("snapshot %s interleaved with %s", wf.SnapshotID, pages[0].SnapshotID)
		}
		pages = append(pages, wf)
		if !wf.HasMore {
			return pages
		}
	}
}

func (c *Conn) Send(v any) {
	c.T.Helper()
	b, _ := json.Marshal(v)
	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()
	if err := c.WS.Write(ctx, websocket.MessageText, b); err != nil {
		c.T.Fatalf("write: %v", err)
	}
}
