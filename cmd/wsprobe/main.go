// Command wsprobe connects to the gateway and prints ready/watermarks
// frames, checking the counts against GET /v1/conversations.
//
//	wsprobe -base http://127.0.0.1:8080 -user alice -password password123 -duration 40s
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/coder/websocket"

	"chatserver/internal/protocol"
)

func main() {
	base := flag.String("base", "http://127.0.0.1:8080", "server base URL")
	user := flag.String("user", "", "username (created if it does not exist)")
	pass := flag.String("password", "password123", "password")
	dur := flag.Duration("duration", 40*time.Second, "how long to listen")
	flag.Parse()
	if *user == "" {
		fmt.Fprintln(os.Stderr, "-user is required")
		os.Exit(2)
	}
	if err := run(*base, *user, *pass, *dur); err != nil {
		fmt.Fprintln(os.Stderr, "wsprobe:", err)
		os.Exit(1)
	}
}

func post(url string, body any, out any) (int, error) {
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, json.NewDecoder(resp.Body).Decode(out)
}

func run(base, user, pass string, dur time.Duration) error {
	var tok struct {
		AccessToken string `json:"access_token"`
	}
	creds := map[string]string{"username": user, "password": pass}
	if code, _ := post(base+"/v1/auth/login", creds, &tok); code != http.StatusOK {
		if code, err := post(base+"/v1/auth/signup", creds, &tok); code != http.StatusCreated {
			return fmt.Errorf("login and signup failed (status %d): %v", code, err)
		}
	}

	req, _ := http.NewRequest(http.MethodGet, base+"/v1/conversations", nil)
	req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	var list struct {
		Conversations []struct {
			ID      string `json:"id"`
			LastSeq int64  `json:"last_seq"`
		} `json:"conversations"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&list)
	resp.Body.Close()
	fmt.Printf("REST: %d conversations\n", len(list.Conversations))

	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()
	wsURL := "ws" + strings.TrimPrefix(base, "http") + "/v1/ws"
	ws, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		Subprotocols: []string{protocol.Subprotocol},
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + tok.AccessToken}},
	})
	if err != nil {
		return err
	}
	defer ws.CloseNow()
	ws.SetReadLimit(1 << 22)

	start := time.Now()
	seen := map[string]int{}
	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				fmt.Printf("done after %s\n", dur)
				return nil
			}
			return err
		}
		var wf protocol.WatermarkFrame
		if json.Unmarshal(data, &wf) != nil {
			continue
		}
		switch wf.Type {
		case protocol.TypeReady, protocol.TypeWatermarks:
			seen[wf.SnapshotID] += len(wf.Watermarks)
			status := ""
			if wf.Full && !wf.HasMore {
				total := seen[wf.SnapshotID]
				status = fmt.Sprintf(" total=%d match_db=%v", total, total == len(list.Conversations))
			}
			fmt.Printf("+%5.1fs %-10s snapshot=%s page=%d has_more=%-5v full=%-5v entries=%d%s\n",
				time.Since(start).Seconds(), wf.Type, wf.SnapshotID, wf.Page, wf.HasMore, wf.Full, len(wf.Watermarks), status)
		default:
			fmt.Printf("+%5.1fs %s\n", time.Since(start).Seconds(), wf.Type)
		}
	}
}
