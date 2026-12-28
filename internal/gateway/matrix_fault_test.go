//go:build faultinject

package gateway_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"chatserver/internal/fault"
	"chatserver/internal/protocol"
)

// TestFaultMatrix is the Task 5 crash-injection matrix. Each subtest is one
// row; scripts/faultmatrix.ps1 prints them as a pass/fail table.
func TestFaultMatrix(t *testing.T) {
	t.Run("1_failure_before_commit_rolls_back", func(t *testing.T) {
		p := newPair(t)
		before := p.gapless(t)
		defer fault.FailNext(fault.SendBeforeCommit, 1)()
		p.send(p.ca, "pre", "never committed")
		_, e := reply(t, p.ca, "pre", 2*time.Second)
		if e == nil {
			t.Fatal("client got an ACK for a rolled-back send")
		}
		if m, ev := p.counts(t, "pre"); m != 0 || ev != 0 {
			t.Fatalf("messages=%d events=%d, want 0 and 0", m, ev)
		}
		if after := p.gapless(t); after != before {
			t.Fatalf("last_seq moved %d -> %d on rollback", before, after)
		}
		// The client's retry succeeds and takes the next seq: no gap.
		p.send(p.ca, "pre", "never committed")
		ack, e := reply(t, p.ca, "pre", 2*time.Second)
		if e != nil || ack.Duplicate || ack.Seq != before+1 {
			t.Fatalf("retry ack=%+v err=%+v, want seq %d", ack, e, before+1)
		}
	})

	t.Run("2_failure_after_commit_before_publish_is_recoverable", func(t *testing.T) {
		p := newPair(t)
		restore := fault.FailNext(fault.SendAfterCommit, 1)
		p.send(p.ca, "mid", "committed but never published")
		noReply(t, p.ca, "mid", 300*time.Millisecond) // simulated crash: no ACK
		restore()
		noLiveEvent(t, p.cb, 3, 100*time.Millisecond)
		if m, ev := p.counts(t, "mid"); m != 1 || ev != 1 {
			t.Fatalf("event not in Postgres: messages=%d events=%d", m, ev)
		}
		// Recovery path (completed client-side in Task 6): the next
		// heartbeat carries last_seq=3, and sync returns the event.
		for {
			var wf protocol.WatermarkFrame
			p.cb.NextOf(protocol.TypeWatermarks, 2*time.Second).Decode(&wf)
			if flatten([]protocol.WatermarkFrame{wf})[p.conv] == 3 {
				break
			}
		}
		page := syncAfter(t, p.cb, p.conv, 2)
		if len(page.Events) != 1 || page.Events[0].Seq != 3 || page.Events[0].Type != protocol.EventMessage {
			t.Fatalf("sync = %+v", page)
		}
		// The sender never got an ACK, so it retries: same message, no new event.
		p.send(p.ca, "mid", "committed but never published")
		ack, e := reply(t, p.ca, "mid", 2*time.Second)
		if e != nil || !ack.Duplicate || ack.Seq != 3 || *ack.EventID != page.Events[0].EventID {
			t.Fatalf("retry ack=%+v err=%+v", ack, e)
		}
		if m, ev := p.counts(t, "mid"); m != 1 || ev != 1 {
			t.Fatalf("after retry: messages=%d events=%d", m, ev)
		}
		p.gapless(t)
	})

	t.Run("3_failure_after_publish_before_ack_retry_returns_original", func(t *testing.T) {
		p := newPair(t)
		restore := fault.FailNext(fault.SendBeforeAck, 1)
		p.send(p.ca, "late", "ack lost")
		live := liveEvent(t, p.cb, 3, 2*time.Second) // published
		noReply(t, p.ca, "late", 300*time.Millisecond)
		restore()
		p.send(p.ca, "late", "ack lost")
		ack, e := reply(t, p.ca, "late", 2*time.Second)
		if e != nil || !ack.Duplicate || ack.Seq != 3 || *ack.EventID != live.EventID {
			t.Fatalf("retry ack=%+v err=%+v, want original seq 3 event %s", ack, e, live.EventID)
		}
		noLiveEvent(t, p.cb, 4, 200*time.Millisecond) // retry published nothing new
		if m, ev := p.counts(t, "late"); m != 1 || ev != 1 {
			t.Fatalf("messages=%d events=%d", m, ev)
		}
		if last := p.gapless(t); last != 3 {
			t.Fatalf("last_seq = %d, want 3", last)
		}
	})

	t.Run("4_duplicate_client_msg_id_one_message_one_event", func(t *testing.T) {
		p := newPair(t)
		for i := 0; i < 3; i++ {
			p.send(p.ca, "dup", "hello")
			if ack, e := reply(t, p.ca, "dup", 2*time.Second); e != nil || ack.Seq != 3 || ack.Duplicate != (i > 0) {
				t.Fatalf("send %d: ack=%+v err=%+v", i, ack, e)
			}
		}
		if m, ev := p.counts(t, "dup"); m != 1 || ev != 1 {
			t.Fatalf("messages=%d events=%d", m, ev)
		}
	})

	t.Run("5_concurrent_retries_one_seq_no_gaps", func(t *testing.T) {
		p := newPair(t)
		var wg sync.WaitGroup
		seqs := make([]int64, 16)
		for i := range seqs {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				r, err := p.s.App.Chat.Send(context.Background(), p.a.ID, p.conv, "race", "x")
				if err != nil {
					t.Error(err)
				}
				seqs[i] = r.Seq
			}(i)
		}
		wg.Wait()
		for _, s := range seqs {
			if s != seqs[0] {
				t.Fatalf("seqs = %v", seqs)
			}
		}
		if m, ev := p.counts(t, "race"); m != 1 || ev != 1 {
			t.Fatalf("messages=%d events=%d", m, ev)
		}
		if last := p.gapless(t); last != 3 {
			t.Fatalf("last_seq = %d", last)
		}
	})
}
