// Package ratelimit provides keyed token-bucket limiters.
package ratelimit

import (
	"math"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

type entry struct {
	lim  *rate.Limiter
	last time.Time
}

// Keyed holds one token bucket per key (user id, IP, ...). Idle buckets
// are evicted lazily, so memory stays bounded by recently active keys.
type Keyed struct {
	rate  rate.Limit
	burst int
	idle  time.Duration
	now   func() time.Time

	mu        sync.Mutex
	m         map[string]*entry
	lastSweep time.Time
}

// New allows perSec events per second per key with the given burst.
func New(perSec float64, burst int) *Keyed {
	if burst < 1 {
		burst = 1
	}
	return &Keyed{rate: rate.Limit(perSec), burst: burst, idle: 10 * time.Minute, now: time.Now,
		m: map[string]*entry{}, lastSweep: time.Now()}
}

// Allow consumes one token for key. When denied it reports how long until
// a token is available.
func (k *Keyed) Allow(key string) (bool, time.Duration) {
	now := k.now()
	k.mu.Lock()
	e := k.m[key]
	if e == nil {
		e = &entry{lim: rate.NewLimiter(k.rate, k.burst)}
		k.m[key] = e
	}
	e.last = now
	if now.Sub(k.lastSweep) > time.Minute {
		k.sweepLocked(now)
	}
	k.mu.Unlock()

	if e.lim.AllowN(now, 1) {
		return true, 0
	}
	tokens := e.lim.TokensAt(now)
	if k.rate <= 0 {
		return false, time.Duration(math.MaxInt64)
	}
	wait := time.Duration((1 - tokens) / float64(k.rate) * float64(time.Second))
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	return false, wait
}

func (k *Keyed) sweepLocked(now time.Time) {
	k.lastSweep = now
	for key, e := range k.m {
		if now.Sub(e.last) > k.idle {
			delete(k.m, key)
		}
	}
}

// Len reports the number of tracked keys.
func (k *Keyed) Len() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.m)
}

// SetClock overrides the clock (tests only).
func (k *Keyed) SetClock(now func() time.Time) { k.now = now }
