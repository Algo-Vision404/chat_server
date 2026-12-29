package web_test

import (
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
)

func get(t *testing.T, url string) (*http.Response, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

func TestPageServedWithSecurityHeaders(t *testing.T) {
	s := testserver.Start(t, nil)
	resp, body := get(t, s.URL+"/")
	if resp.StatusCode != 200 || !strings.Contains(body, `src="/static/app.js"`) {
		t.Fatalf("GET / = %d", resp.StatusCode)
	}
	csp := resp.Header.Get("Content-Security-Policy")
	for _, want := range []string{"default-src 'none'", "script-src 'self'", "connect-src 'self'", "frame-ancestors 'none'"} {
		if !strings.Contains(csp, want) {
			t.Fatalf("CSP %q missing %q", csp, want)
		}
	}
	if strings.Contains(csp, "unsafe-inline") || strings.Contains(body, "<script>") || strings.Contains(body, "style=") {
		t.Fatal("page relies on inline script or style")
	}
	if resp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("missing nosniff")
	}
	for _, f := range []string{"chat.js", "app.js", "style.css"} {
		r, b := get(t, s.URL+"/static/"+f)
		if r.StatusCode != 200 || len(b) == 0 {
			t.Fatalf("/static/%s = %d", f, r.StatusCode)
		}
		ct := r.Header.Get("Content-Type")
		if (strings.HasSuffix(f, ".js") && !strings.Contains(ct, "javascript")) || (strings.HasSuffix(f, ".css") && !strings.Contains(ct, "css")) {
			t.Fatalf("/static/%s content-type %q", f, ct)
		}
	}
	if r, _ := get(t, s.URL+"/nope"); r.StatusCode != 404 {
		t.Fatalf("unknown path = %d, want 404", r.StatusCode)
	}
	// The page never uses innerHTML for content.
	_, app := get(t, s.URL+"/static/app.js")
	if strings.Contains(app, "innerHTML") || strings.Contains(app, "insertAdjacentHTML") {
		t.Fatal("app.js writes HTML strings")
	}
}

// A browser on the page's origin can open the socket with the bearer
// subprotocol; a page on another origin cannot.
func TestBrowserStyleHandshake(t *testing.T) {
	s := testserver.Start(t, nil)
	u := s.Signup("alice")
	opts := testserver.DialOptions(u.Token)
	opts.HTTPHeader = http.Header{"Origin": {s.URL}}
	opts.Subprotocols = []string{protocol.Subprotocol, protocol.BearerPrefix + u.Token}
	c, err := s.TryDial(opts)
	if err != nil {
		t.Fatalf("same-origin handshake: %v", err)
	}
	c.NextOf(protocol.TypeReady, 2*time.Second)

	opts.HTTPHeader = http.Header{"Origin": {"http://evil.example"}}
	if _, err := s.TryDial(opts); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("cross-origin handshake: %v", err)
	}
}

func findBrowser() string {
	if p := os.Getenv("CHAT_BROWSER"); p != "" {
		return p
	}
	for _, name := range []string{"google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "chrome", "msedge"} {
		if p, err := exec.LookPath(name); err == nil {
			return p
		}
	}
	for _, p := range []string{
		`C:\Program Files\Google\Chrome\Application\chrome.exe`,
		`C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe`,
		`/Applications/Google Chrome.app/Contents/MacOS/Google Chrome`,
	} {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

// Drives the real page in two headless browser tabs: signup, DM, presence,
// typing, receipts, edit, delete, one tab leaving and resyncing on return.
func TestBrowserTwoTabs(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	browser := findBrowser()
	if browser == "" {
		t.Skip("no Chrome/Chromium/Edge found (set CHAT_BROWSER)")
	}
	s := testserver.Start(t, func(c *config.Config) {
		c.PresenceGrace = 500 * time.Millisecond
		c.WatermarkInterval, c.SnapshotInterval = time.Second, 3*time.Second
	})
	out, err := exec.Command(node, "smoke/browser.mjs", s.URL, browser).CombinedOutput()
	t.Logf("browser test output:\n%s", out)
	if err != nil || !strings.Contains(string(out), "PASS") {
		t.Fatalf("browser test failed: %v", err)
	}
}

// Runs the page's protocol module (static/chat.js) in Node against a live
// server.
func TestProtocolSmokeWithNode(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	s := testserver.Start(t, nil)
	cmd := exec.Command(node, "smoke/smoke.mjs", s.URL)
	out, err := cmd.CombinedOutput()
	t.Logf("node output:\n%s", out)
	if err != nil || !strings.Contains(string(out), "PASS") {
		t.Fatalf("smoke test failed: %v", err)
	}
}
