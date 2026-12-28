//go:build faultinject

package client_test

import (
	"context"
	"testing"
	"time"

	"chatserver/internal/fault"
)

// Sender side of the matrix: when the ACK is lost (after commit and
// publish), the client library resends with the same client_msg_id and
// receives the original ACK. No duplicate message is created.
func TestClientRetriesLostAck(t *testing.T) {
	w := newWorld(t, nil)
	alice := startClient(t, w.s.WSURL, w.a.Token, nil, nil)
	alice.waitCursor(w.dm, 2, 3*time.Second)

	defer fault.FailNext(fault.SendBeforeAck, 1)()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ack, err := alice.c.SendWithID(ctx, w.dm, "lost-ack", "hello")
	if err != nil {
		t.Fatal(err)
	}
	if !ack.Duplicate || ack.Seq != 3 {
		t.Fatalf("ack = %+v, want duplicate of seq 3", ack)
	}
	if st := alice.c.Stats(); st.Resends < 1 {
		t.Fatalf("stats = %+v, want a resend", st)
	}
	var n int
	_ = w.s.DB.Pool.QueryRow(ctx, `SELECT count(*) FROM messages WHERE client_msg_id = 'lost-ack'`).Scan(&n)
	if n != 1 {
		t.Fatalf("messages = %d, want 1", n)
	}
}

// A failure before commit returns a retryable error; the client retries and
// the message is committed once.
func TestClientRetriesFailedCommit(t *testing.T) {
	w := newWorld(t, nil)
	alice := startClient(t, w.s.WSURL, w.a.Token, nil, nil)
	alice.waitCursor(w.dm, 2, 3*time.Second)

	defer fault.FailNext(fault.SendBeforeCommit, 2)()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ack, err := alice.c.SendWithID(ctx, w.dm, "retry-commit", "hello")
	if err != nil || ack.Duplicate || ack.Seq != 3 {
		t.Fatalf("ack = %+v err = %v, want fresh seq 3", ack, err)
	}
}
