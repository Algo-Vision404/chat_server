package main

import (
	"encoding/json"
	"fmt"
	"time"

	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

// demoTyping: alice types for ~3 s (one keystroke every 150 ms) and stops
// without sending. Bob sees a single "typing" indicator that the server
// clears after the TTL; repeated keystrokes are throttled.
func demoTyping() error {
	h, err := newHarness(nil) // defaults: TTL 5s, throttle 2s
	if err != nil {
		return err
	}
	defer h.Close()
	alice, _ := h.signup("alice")
	bob, _ := h.signup("bob")
	dm, _, err := testutil.DM(h.ctx, h.app.Chat, alice.id, bob.id)
	if err != nil {
		return err
	}
	frames := make(chan protocol.Typing, 64)
	bob.onFrame = func(typ string, raw []byte) {
		if typ != protocol.TypeTyping {
			return
		}
		var ty protocol.Typing
		_ = json.Unmarshal(raw, &ty)
		if ty.State == "start" {
			h.logf("bob sees: %s is typing... (ttl %dms)", h.name(ty.UserID), ty.TTLMS)
		}
		frames <- ty
	}
	h.connect(alice)
	h.connect(bob)

	h.logf("alice starts typing (a keystroke every 150ms for 3s)")
	keystrokes := 0
	for start := time.Now(); time.Since(start) < 3*time.Second; keystrokes++ {
		alice.c.Typing(dm.ID, "start")
		time.Sleep(150 * time.Millisecond)
	}
	stoppedAt := time.Now()
	h.logf("alice stops typing after %d keystrokes and walks away", keystrokes)

	starts := 0
	for {
		select {
		case ty := <-frames:
			switch ty.State {
			case "start":
				starts++
			case "stop":
				h.logf("bob sees: %s stopped typing (%.1fs after the last keystroke)", h.name(ty.UserID), time.Since(stoppedAt).Seconds())
				h.logf("%d keystrokes were forwarded as %d start frames", keystrokes, starts)
				if starts < 1 || starts > 3 {
					return fmt.Errorf("throttling forwarded %d starts", starts)
				}
				return nil
			}
		case <-time.After(10 * time.Second):
			return fmt.Errorf("indicator never expired")
		}
	}
}
