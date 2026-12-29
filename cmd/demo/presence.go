package main

import (
	"chatserver/internal/testutil"
	"encoding/json"
	"fmt"
	"time"

	"chatserver/internal/config"
	"chatserver/internal/protocol"
)

// demoPresence: with a 3 s idle threshold and 2 s grace period, bob
// watches alice go online, away, back online (activity), connect a second
// device, close one device (still online), and finally go offline with a
// last_seen timestamp. Alice sees bob's presence the same way.
func demoPresence() error {
	h, err := newHarness(func(c *config.Config) {
		c.AwayAfter, c.PresenceGrace = 3*time.Second, 2*time.Second
	})
	if err != nil {
		return err
	}
	defer h.Close()
	alice, _ := h.signup("alice")
	bob, _ := h.signup("bob")
	if _, _, err := testutil.DM(h.ctx, h.app.Chat, alice.id, bob.id); err != nil {
		return err
	}

	seen := make(chan protocol.Presence, 32)
	watch := func(observer *user) func(string, []byte) {
		return func(typ string, raw []byte) {
			if typ != protocol.TypePresence {
				return
			}
			var p protocol.Presence
			_ = json.Unmarshal(raw, &p)
			extra := ""
			if p.LastSeen != nil {
				extra = " (last seen " + p.LastSeen.Format("15:04:05.000") + " UTC)"
			}
			h.logf("%s sees %s: %s%s", observer.name, h.name(p.UserID), p.Status, extra)
			if observer == bob {
				seen <- p
			}
		}
	}
	bob.onFrame = watch(bob)
	alice.onFrame = watch(alice)

	h.connect(bob)
	h.logf("bob is connected and watching")
	expect := func(status string, within time.Duration) (protocol.Presence, error) {
		select {
		case p := <-seen:
			if p.Status != status {
				return p, fmt.Errorf("got %s, want %s", p.Status, status)
			}
			return p, nil
		case <-time.After(within):
			return protocol.Presence{}, fmt.Errorf("no %s update within %s", status, within)
		}
	}

	h.connect(alice)
	h.logf("alice connects (phone)")
	if _, err := expect(protocol.PresenceOnline, 2*time.Second); err != nil {
		return err
	}
	h.logf("alice stays idle...")
	if _, err := expect(protocol.PresenceAway, 4*time.Second); err != nil {
		return err
	}
	h.logf("alice taps the screen")
	alice.c.Activity()
	if _, err := expect(protocol.PresenceOnline, 2*time.Second); err != nil {
		return err
	}

	laptop := &user{id: alice.id, name: "alice-laptop", token: alice.token, store: alice.store}
	h.connect(laptop)
	h.logf("alice also connects a laptop; phone disconnects")
	alice.disconnect()
	// Alice keeps using the laptop while the phone's grace period runs out.
	for i := 0; i < 3; i++ {
		laptop.c.Activity()
		select {
		case p := <-seen:
			return fmt.Errorf("closing one device changed presence to %s", p.Status)
		case <-time.After(time.Second):
		}
	}
	h.logf("(no update for 3s, past the 2s grace: the laptop keeps alice online)")

	h.logf("alice closes the laptop")
	closed := time.Now()
	laptop.disconnect()
	p, err := expect(protocol.PresenceOffline, 4*time.Second)
	if err != nil {
		return err
	}
	if p.LastSeen == nil {
		return fmt.Errorf("offline without last_seen")
	}
	h.logf("offline arrived %.1fs after the last device closed (grace period)", time.Since(closed).Seconds())
	return nil
}
