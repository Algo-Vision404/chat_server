package main

import (
	"chatserver/internal/testutil"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"chatserver/internal/config"
	"chatserver/internal/protocol"
	"chatserver/internal/testserver"
)

// demoLimits: in one group, mallory floods messages and is throttled to
// her per-user budget; bob's connection stalls (stops reading) and is
// disconnected as a slow consumer; alice keeps chatting with normal
// latency and carol receives everything.
func demoLimits() error {
	h, err := newHarness(func(c *config.Config) {
		c.RateUserPerSec, c.RateUserBurst = 5, 10
		c.OutboundQueue = 32
	})
	if err != nil {
		return err
	}
	defer h.Close()
	alice, _ := h.signup("alice")
	bob, _ := h.signup("bob")
	carol, _ := h.signup("carol")
	mallory, _ := h.signup("mallory")
	g, err := testutil.Group(h.ctx, h.app.Chat, alice.id, "busy", []uuid.UUID{bob.id, carol.id, mallory.id})
	if err != nil {
		return err
	}
	var carolGot atomic.Int64
	carol.onEvent = func(ev protocol.Event) {
		if ev.Type == protocol.EventMessage {
			carolGot.Add(1)
		}
	}
	h.connect(alice)
	h.connect(carol)

	// Bob connects through a proxy we can freeze.
	proxy, url, err := testserver.StartProxy(h.srv.URL)
	if err != nil {
		return err
	}
	defer proxy.Close()
	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	bws, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{
		Subprotocols: []string{protocol.Subprotocol},
		HTTPHeader:   map[string][]string{"Authorization": {"Bearer " + bob.token}},
	})
	cancel()
	if err != nil {
		return err
	}
	go func() {
		for {
			if _, _, err := bws.Read(h.ctx); err != nil {
				return
			}
		}
	}()
	h.logf("alice, carol and bob connected (rate limit 5/s, burst 10; outbound queue 32)")
	proxy.FreezeAll()
	h.logf("bob's network stalls: the server can no longer write to him")

	// Mallory floods with a raw connection, ignoring retry hints.
	mctx, mcancel := context.WithTimeout(h.ctx, 5*time.Second)
	mws, _, err := websocket.Dial(mctx, h.wsURL, &websocket.DialOptions{
		Subprotocols: []string{protocol.Subprotocol},
		HTTPHeader:   map[string][]string{"Authorization": {"Bearer " + mallory.token}},
	})
	mcancel()
	if err != nil {
		return err
	}
	defer mws.CloseNow()
	var mAcks, mLimited atomic.Int64
	go func() {
		for {
			_, data, err := mws.Read(h.ctx)
			if err != nil {
				return
			}
			var head struct {
				Type string `json:"type"`
				Code string `json:"code"`
			}
			_ = json.Unmarshal(data, &head)
			switch {
			case head.Type == protocol.TypeAck:
				mAcks.Add(1)
			case head.Type == protocol.TypeError && head.Code == protocol.ErrRateLimited:
				mLimited.Add(1)
			}
		}
	}()
	big := strings.Repeat("spam ", 700)
	floodStart := time.Now()
	for i := 0; i < 200; i++ {
		b, _ := json.Marshal(protocol.ClientFrame{Type: protocol.TypeSend, ConversationID: g.ID, ClientMsgID: uuid.NewString(), Body: big})
		wctx, wcancel := context.WithTimeout(h.ctx, time.Second)
		_ = mws.Write(wctx, websocket.MessageText, b)
		wcancel()
		time.Sleep(5 * time.Millisecond)
	}
	h.logf("mallory fires 200 sends in %.1fs", time.Since(floodStart).Seconds())

	// Meanwhile alice chats normally.
	var mu sync.Mutex
	var worst time.Duration
	for i := 0; i < 5; i++ {
		start := time.Now()
		sctx, scancel := context.WithTimeout(h.ctx, 5*time.Second)
		if _, err := alice.c.Send(sctx, g.ID, fmt.Sprintf("normal message %d", i)); err != nil {
			scancel()
			return err
		}
		scancel()
		mu.Lock()
		if d := time.Since(start); d > worst {
			worst = d
		}
		mu.Unlock()
		time.Sleep(200 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	h.logf("mallory: %d accepted, %d rejected with rate_limited", mAcks.Load(), mLimited.Load())
	h.logf("alice: 5 messages sent, slowest ACK %s", worst.Round(time.Millisecond))

	// A build bot posts a burst of large updates (server-side, not rate
	// limited): far more than bob's socket buffers and queue can hold.
	const botPosts = 400
	report := strings.Repeat("build log line ", 250)
	botStart := time.Now()
	for i := 0; i < botPosts; i++ {
		if _, err := h.app.Chat.Send(h.ctx, alice.id, g.ID, uuid.NewString(), report); err != nil {
			return err
		}
	}
	h.logf("bot posts %d x %d-byte updates in %.2fs (publishing never waits for bob)", botPosts, len(report), time.Since(botStart).Seconds())

	// Bob's side cannot see the close (his network is frozen), so watch
	// the server instead: alice, carol and mallory remain.
	for wait := time.Now().Add(5 * time.Second); h.app.Gateway.ConnCount() > 3 && time.Now().Before(wait); {
		time.Sleep(20 * time.Millisecond)
	}
	slow := promtest.ToFloat64(h.app.Metrics.SlowConsumers)
	h.logf("bob disconnected as slow consumer: %v (server connections now %d)", slow == 1, h.app.Gateway.ConnCount())

	want := mAcks.Load() + 5 + botPosts
	deadline := time.Now().Add(5 * time.Second)
	for carolGot.Load() < want && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	h.logf("carol received %d of %d accepted messages", carolGot.Load(), want)

	switch {
	case mLimited.Load() < 150:
		return fmt.Errorf("flood was not throttled")
	case worst > time.Second:
		return fmt.Errorf("alice was slowed down (%s)", worst)
	case slow != 1:
		return fmt.Errorf("stalled client not disconnected")
	case carolGot.Load() != want:
		return fmt.Errorf("carol missed messages")
	}
	return nil
}
