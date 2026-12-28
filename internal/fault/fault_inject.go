//go:build faultinject

package fault

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const Enabled = true

var ErrInjected = errors.New("fault: injected failure")

var (
	mu      sync.RWMutex
	actions = map[string]func() error{}
)

// Set installs an action for a point and returns a function restoring the
// previous one.
func Set(name string, action func() error) (restore func()) {
	mu.Lock()
	prev := actions[name]
	actions[name] = action
	mu.Unlock()
	return func() {
		mu.Lock()
		if prev == nil {
			delete(actions, name)
		} else {
			actions[name] = prev
		}
		mu.Unlock()
	}
}

// FailNext makes the next n hits of a point return ErrInjected.
func FailNext(name string, n int) (restore func()) {
	var left atomic.Int64
	left.Store(int64(n))
	return Set(name, func() error {
		if left.Add(-1) >= 0 {
			return ErrInjected
		}
		return nil
	})
}

func Hit(name string) error {
	mu.RLock()
	a := actions[name]
	mu.RUnlock()
	if a == nil {
		return nil
	}
	return a()
}

// CHAT_FAULT_KILL="<point>[:<nth>]" terminates the process abruptly on the
// nth hit (default 1). Exit skips deferred functions, so open transactions
// are never committed and buffered writes are never flushed: the database
// and peers see the same thing as a SIGKILL.
func init() {
	spec := os.Getenv("CHAT_FAULT_KILL")
	if spec == "" {
		return
	}
	name, nth := spec, int64(1)
	if i := strings.LastIndexByte(spec, ':'); i > 0 {
		if n, err := strconv.ParseInt(spec[i+1:], 10, 64); err == nil && n > 0 {
			name, nth = spec[:i], n
		}
	}
	var hits atomic.Int64
	Set(name, func() error {
		if hits.Add(1) == nth {
			fmt.Fprintf(os.Stderr, "FAULT_KILL point=%s hit=%d\n", name, nth)
			os.Exit(137)
		}
		return nil
	})
}
