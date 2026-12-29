package main

import (
	"bufio"
	"chatserver/internal/testutil"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// demoShutdown: four users chat continuously; we scrape /metrics while the
// traffic runs, then shut down gracefully mid-stream and check that every
// committed message's ACK reached its sender.
func demoShutdown() error {
	h, err := newHarness(nil)
	if err != nil {
		return err
	}
	defer h.Close()
	var users []*user
	var ids []uuid.UUID
	for _, n := range []string{"alice", "bob", "carol", "dave"} {
		u, err := h.signup(n)
		if err != nil {
			return err
		}
		users = append(users, u)
		ids = append(ids, u.id)
	}
	g, err := testutil.Group(h.ctx, h.app.Chat, users[0].id, "standup", ids[1:])
	if err != nil {
		return err
	}
	for _, u := range users {
		h.connect(u)
	}
	h.logf("4 users connected; starting continuous traffic")

	var mu sync.Mutex
	acked := map[string]bool{}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, u := range users {
		wg.Add(1)
		go func(u *user) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := uuid.NewString()
				ctx, cancel := context.WithTimeout(h.ctx, 2*time.Second)
				_, err := u.c.SendWithID(ctx, g.ID, id, "status update from "+u.name)
				cancel()
				if err != nil {
					return // server is going away
				}
				mu.Lock()
				acked[id] = true
				mu.Unlock()
			}
		}(u)
	}

	time.Sleep(1500 * time.Millisecond)
	h.logf("scraping /metrics during traffic:")
	resp, err := http.Get(h.srv.URL + "/metrics")
	if err != nil {
		return err
	}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		for _, p := range []string{"chat_ws_connections ", "chat_send_latency_seconds_count", "chat_send_latency_seconds_sum",
			"chat_publish_errors_total", "chat_slow_consumer_disconnects_total", `chat_ws_frames_in_total{type="send"}`,
			"chat_outbound_queue_depth_count"} {
			if strings.HasPrefix(line, p) {
				fmt.Printf("           %s\n", line)
			}
		}
	}
	resp.Body.Close()

	h.logf("SIGTERM: marking not-ready and draining")
	h.app.MarkDraining()
	if r, err := http.Get(h.srv.URL + "/readyz"); err == nil {
		h.logf("/readyz -> %d (load balancer stops routing here)", r.StatusCode)
		r.Body.Close()
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(h.ctx, 15*time.Second)
	err = h.app.Shutdown(ctx)
	cancel()
	if err != nil {
		return err
	}
	h.logf("gateway drained in %s (connections left: %d)", time.Since(start).Round(time.Millisecond), h.app.Gateway.ConnCount())
	close(stop)
	wg.Wait()

	var committed int
	missing := 0
	rows, err := h.app.Chat.Pool().Query(h.ctx, `SELECT client_msg_id FROM messages WHERE conversation_id = $1`, g.ID)
	if err != nil {
		return err
	}
	mu.Lock()
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		committed++
		if !acked[id] {
			missing++
		}
	}
	rows.Close()
	nAcked := len(acked)
	mu.Unlock()
	h.logf("%d messages committed, %d ACKs received by senders, %d committed without an ACK", committed, nAcked, missing)
	if missing != 0 || nAcked != committed {
		return fmt.Errorf("ACKs lost during shutdown")
	}
	return nil
}
