//go:build faultinject

package crash

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"chatserver/internal/fault"
	"chatserver/internal/protocol"
)

// TestCrashAtSendPoints kills the process at each failure point of the
// send path while alice sends one message, restarts it, and checks that
// the sender's retry and the receiver's sync converge on exactly one
// committed copy with gapless sequences.
func TestCrashAtSendPoints(t *testing.T) {
	cases := []struct {
		point     string
		committed bool // is the message in Postgres right after the kill?
	}{
		{fault.SendBeforeCommit, false},
		{fault.SendAfterCommit, true},
		{fault.SendBeforeAck, true},
		{fault.SendAfterAck, true},
	}
	for _, tc := range cases {
		t.Run(tc.point, func(t *testing.T) {
			c := newCluster(t)
			c.start("")
			alice, bob := c.signup("alice"), c.signup("bob")
			conv := c.group(alice, bob)
			c.kill()

			c.start(tc.point) // dies on the first message send
			ap, bp := c.connect(alice), c.connect(bob)
			bp.waitCursor(t, conv, 2, 5*time.Second)
			before := c.lastSeq(conv)

			ackCh := make(chan protocol.Ack, 1)
			errCh := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				ack, err := ap.c.SendWithID(ctx, conv, "crash-msg", "survive this")
				if err != nil {
					errCh <- err
					return
				}
				ackCh <- ack
			}()

			if code := c.waitExit(10 * time.Second); code != 137 {
				t.Fatalf("exit code %d, want 137 from the fault point", code)
			}
			n := c.messageCount(conv, "crash-msg")
			if tc.committed && n != 1 {
				t.Fatalf("after kill: %d copies, want the committed message", n)
			}
			if !tc.committed {
				if n != 0 {
					t.Fatalf("after kill: %d copies, want the transaction rolled back", n)
				}
				if got := c.lastSeq(conv); got != before {
					t.Fatalf("last_seq moved %d -> %d without a commit", before, got)
				}
			}

			c.start("") // restart clean; clients reconnect on their own
			var ack protocol.Ack
			select {
			case ack = <-ackCh:
			case err := <-errCh:
				t.Fatalf("send failed: %v", err)
			case <-time.After(30 * time.Second):
				t.Fatal("sender never got an ACK after restart")
			}
			if ack.Seq != before+1 {
				t.Fatalf("ack seq %d, want %d", ack.Seq, before+1)
			}
			// Before commit the retry is the first commit; at later points
			// it must be recognised as a duplicate of the committed copy
			// (except after_ack, where the original ACK may have arrived).
			switch tc.point {
			case fault.SendBeforeCommit:
				if ack.Duplicate {
					t.Fatal("retry after rollback flagged as duplicate")
				}
			case fault.SendAfterCommit, fault.SendBeforeAck:
				if !ack.Duplicate {
					t.Fatal("retry after commit was not deduplicated")
				}
			}
			last := c.invariants(conv, map[string]int64{"crash-msg": ack.Seq})
			bp.waitCursor(t, conv, last, 10*time.Second)
			bp.appliedInOrder(t, conv, last)
			ap.waitCursor(t, conv, last, 10*time.Second)
			// When the event went out live before the kill, the receiver
			// may already be current; it must still reconnect to the new
			// process and stay consistent.
			for deadline := time.Now().Add(10 * time.Second); bp.c.Stats().Readies < 2; {
				if time.Now().After(deadline) {
					t.Fatalf("receiver did not reconnect: %+v", bp.c.Stats())
				}
				time.Sleep(10 * time.Millisecond)
			}
			bp.appliedInOrder(t, conv, last)
			t.Logf("%s: committed after kill=%v, ack seq %d duplicate=%v, receiver recovered to seq %d",
				tc.point, n == 1, ack.Seq, ack.Duplicate, last)
		})
	}
}

// TestCrashKillLoopUnderLoad repeatedly SIGKILLs the server at random
// moments while several senders stream messages, then verifies that every
// ACKed message survived exactly once, sequences are gapless, and every
// receiver applied every event once, in order.
func TestCrashKillLoopUnderLoad(t *testing.T) {
	const (
		senders = 4
		kills   = 5
	)
	c := newCluster(t)
	c.start("")
	accts := make([]account, senders)
	for i := range accts {
		accts[i] = c.signup("user" + string(rune('a'+i)))
	}
	conv := c.group(accts[0], accts[1:]...)
	peers := make([]*peer, senders)
	for i, a := range accts {
		peers[i] = c.connect(a)
	}

	var mu sync.Mutex
	acked := map[string]int64{}
	var sent, retried atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < senders; i++ {
		wg.Add(1)
		go func(p *peer) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := uuid.NewString()
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				start := time.Now()
				ack, err := p.c.SendWithID(ctx, conv, id, "load message "+id)
				cancel()
				if err != nil {
					t.Errorf("send %s: %v", id, err)
					return
				}
				sent.Add(1)
				if time.Since(start) > 500*time.Millisecond {
					retried.Add(1)
				}
				mu.Lock()
				acked[id] = ack.Seq
				mu.Unlock()
				time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
			}
		}(peers[i])
	}

	for k := 1; k <= kills; k++ {
		time.Sleep(time.Duration(700+rand.IntN(800)) * time.Millisecond)
		mu.Lock()
		n := len(acked)
		mu.Unlock()
		c.kill()
		t.Logf("kill %d: SIGKILL with %d messages acked so far", k, n)
		time.Sleep(time.Duration(100+rand.IntN(300)) * time.Millisecond)
		c.start("")
	}
	time.Sleep(time.Second)
	close(stop)
	wg.Wait()

	last := c.invariants(conv, acked)
	for _, p := range peers {
		p.waitCursor(t, conv, last, 20*time.Second)
		p.appliedInOrder(t, conv, last)
	}
	var stored int
	_ = c.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM messages WHERE conversation_id = $1`, conv).Scan(&stored)
	t.Logf("%d kills; %d messages acked (%d took a retry across a restart); %d stored; last_seq %d; %d receivers applied 1..%d in order",
		kills, len(acked), retried.Load(), stored, last, len(peers), last)
	if len(acked) < 50 {
		t.Fatalf("only %d messages acked; load too light to be meaningful", len(acked))
	}
}
