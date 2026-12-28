package app_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"chatserver/internal/app"
	"chatserver/internal/config"
	"chatserver/internal/testutil"
)

func TestHealthAndReady(t *testing.T) {
	tdb := testutil.NewDB(t)
	a, err := app.New(config.Default(), tdb.Pool, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(a.Handler())
	defer srv.Close()

	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s = %d, want 200", path, resp.StatusCode)
		}
		if resp.Header.Get("X-Request-ID") == "" {
			t.Fatalf("%s: missing X-Request-ID", path)
		}
	}
}
