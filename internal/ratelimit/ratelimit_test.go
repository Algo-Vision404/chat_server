package ratelimit

import (
	"testing"
	"time"
)

func TestKeyedBurstRefillAndIsolation(t *testing.T) {
	now := time.Unix(1000, 0)
	k := New(2, 3) // 2/s, burst 3
	k.SetClock(func() time.Time { return now })

	for i := 0; i < 3; i++ {
		if ok, _ := k.Allow("a"); !ok {
			t.Fatalf("burst token %d denied", i)
		}
	}
	ok, wait := k.Allow("a")
	if ok || wait < 490*time.Millisecond || wait > 510*time.Millisecond {
		t.Fatalf("4th = %v wait %s, want denied ~500ms", ok, wait)
	}
	if ok, _ := k.Allow("b"); !ok {
		t.Fatal("other key affected")
	}
	now = now.Add(500 * time.Millisecond)
	if ok, _ := k.Allow("a"); !ok {
		t.Fatal("not refilled after 500ms")
	}
	if ok, _ := k.Allow("a"); ok {
		t.Fatal("refilled more than one token")
	}
}

func TestKeyedEvictsIdleKeys(t *testing.T) {
	now := time.Unix(1000, 0)
	k := New(1, 1)
	k.SetClock(func() time.Time { return now })
	k.lastSweep = now
	k.Allow("a")
	k.Allow("b")
	now = now.Add(11 * time.Minute)
	k.Allow("c") // triggers sweep
	if k.Len() != 1 {
		t.Fatalf("keys = %d, want 1 after sweep", k.Len())
	}
}
