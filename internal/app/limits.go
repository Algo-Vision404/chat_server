package app

import (
	"net/http"
	"strconv"
	"time"

	"chatserver/internal/auth"
	"chatserver/internal/httpx"
	"chatserver/internal/metrics"
	"chatserver/internal/protocol"
	"chatserver/internal/ratelimit"
)

func tooMany(w http.ResponseWriter, r *http.Request, retry time.Duration, msg string) {
	secs := int(retry/time.Second) + 1
	w.Header().Set("Retry-After", strconv.Itoa(secs))
	httpx.WriteJSON(w, http.StatusTooManyRequests, map[string]any{"error": map[string]any{
		"code": protocol.ErrRateLimited, "message": msg, "retry_after_ms": retry.Milliseconds(),
	}})
}

// limitIP applies a per-IP budget to every request except health checks
// and metrics, and a stricter per-IP budget to credential endpoints
// (signup, login, refresh) to slow down password guessing.
func limitIP(ip, authLim *ratelimit.Keyed, m *metrics.Metrics, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/readyz", "/metrics":
			next.ServeHTTP(w, r)
			return
		}
		addr := httpx.ClientIP(r)
		if ok, retry := ip.Allow(addr); !ok {
			m.RateLimited.WithLabelValues("http_ip").Inc()
			tooMany(w, r, retry, "too many requests")
			return
		}
		if r.Method == http.MethodPost {
			switch r.URL.Path {
			case "/v1/auth/signup", "/v1/auth/login", "/v1/auth/refresh":
				if ok, retry := authLim.Allow(addr); !ok {
					m.RateLimited.WithLabelValues("http_auth").Inc()
					tooMany(w, r, retry, "too many authentication attempts")
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

// limitUser applies the per-user mutation budget (shared with WebSocket
// sends) to authenticated non-GET requests. It must run after auth.
func limitUser(user *ratelimit.Keyed, m *metrics.Metrics, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			if p, ok := auth.FromContext(r.Context()); ok {
				if ok, retry := user.Allow(p.UserID.String()); !ok {
					m.RateLimited.WithLabelValues("http_user").Inc()
					tooMany(w, r, retry, "rate limit exceeded")
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}
