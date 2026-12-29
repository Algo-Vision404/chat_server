// Command demorecovery shows quiet-conversation recovery with production
// heartbeat settings (15 s watermarks): a live publish is dropped after
// commit, and the connected client recovers the event through the next
// watermarks frame and a sync, without reconnecting.
//
// Requires Postgres from docker compose. It creates and drops a scratch
// database.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"chatserver/internal/app"
	"chatserver/internal/chat"
	"chatserver/internal/client"
	"chatserver/internal/config"
	"chatserver/internal/db"
	"chatserver/internal/protocol"
	"chatserver/internal/testutil"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "demorecovery:", err)
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	dsn, _, drop, err := testutil.CreateDatabase(ctx)
	if err != nil {
		return err
	}
	defer drop()
	if err := db.MigrateUp(dsn); err != nil {
		return err
	}
	pool, err := db.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	cfg := config.Default() // 15 s watermarks, 60 s snapshots
	var fp *chat.FaultyPublisher
	a, err := app.New(cfg, pool, quiet, app.WithPublisherWrapper(func(next chat.Publisher) chat.Publisher {
		fp = chat.NewFaultyPublisher(next)
		return fp
	}))
	if err != nil {
		return err
	}
	srv := httptest.NewServer(a.Handler())
	defer srv.Close()
	defer a.Shutdown(ctx)

	alice, err := a.Auth.Signup(ctx, "alice", "password123")
	if err != nil {
		return err
	}
	bob, err := a.Auth.Signup(ctx, "bob", "password123")
	if err != nil {
		return err
	}
	dm, _, err := testutil.DM(ctx, a.Chat, alice.User.ID, bob.User.ID)
	if err != nil {
		return err
	}

	start := time.Now()
	stamp := func() string { return fmt.Sprintf("+%6.2fs", time.Since(start).Seconds()) }
	recovered := make(chan protocol.Event, 16)
	bc := client.New(client.Options{
		URL:    "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws",
		Token:  client.StaticToken(bob.AccessToken),
		Logger: quiet,
		OnEvent: func(ev protocol.Event) {
			if ev.Type == protocol.EventMessage {
				recovered <- ev
			}
		},
		OnFrame: func(string, []byte) {},
	})
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go bc.Run(cctx)
	for bc.Cursor(dm.ID) < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	fmt.Printf("%s bob connected; cursor=%d; heartbeat interval %s\n", stamp(), bc.Cursor(dm.ID), cfg.WatermarkInterval)

	fp.Set(chat.Drop, 1)
	r, err := a.Chat.Send(ctx, alice.User.ID, dm.ID, "demo-1", "hello bob (live delivery will be dropped)")
	if err != nil {
		return err
	}
	committed := time.Now()
	fmt.Printf("%s alice's message committed as seq %d; live publish dropped=%v\n", stamp(), r.Seq, len(fp.Dropped()) == 1)

	select {
	case ev := <-recovered:
		took := time.Since(committed)
		st := bc.Stats()
		fmt.Printf("%s bob applied seq %d via sync, %s after commit\n", stamp(), ev.Seq, took.Round(time.Millisecond))
		fmt.Printf("         connects=%d stale_reconnects=%d sync_requests=%d\n", st.Connects, st.StaleReconnects, st.SyncRequests)
		if ev.Seq != r.Seq || st.Connects != 1 || took > cfg.WatermarkInterval+time.Second {
			fmt.Println("RESULT: FAIL")
			return fmt.Errorf("recovery did not meet the contract")
		}
		fmt.Printf("RESULT: PASS (recovered within one %s heartbeat, no reconnect)\n", cfg.WatermarkInterval)
		return nil
	case <-time.After(cfg.WatermarkInterval + 5*time.Second):
		fmt.Println("RESULT: FAIL (not recovered)")
		return fmt.Errorf("timeout")
	}
}
