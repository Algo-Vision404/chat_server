# Web test client

A deliberately minimal browser client served by the server at `/`. It exists to exercise the protocol by hand; the backend is the product.

- `internal/web/static/chat.js`: protocol client with no DOM code. It runs in browsers and in Node 22+ and follows the same recovery rules as the Go client (`internal/client`).
- `internal/web/static/app.js`: UI. All user text is rendered with `textContent`, so nothing is ever parsed as HTML.
- Served with a strict CSP (`default-src 'none'; script-src 'self'; connect-src 'self'; ...`), `nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`.
- Tokens are kept in `sessionStorage` (per tab, cleared when the tab closes). The WebSocket authenticates with the `bearer.<access token>` subprotocol, because browsers cannot set headers on WebSocket requests and query strings end up in logs.
- History is loaded by syncing each conversation from seq 0. Cursors are kept in memory, so a reload rebuilds the view from the event log.

## Run it

```powershell
docker compose up -d --wait
./tasks.ps1 run            # http://localhost:8080
```

Open two browser windows, or one normal and one private window. Each tab keeps its own session.

## Automated checks

| Test | What it covers |
|---|---|
| `TestPageServedWithSecurityHeaders` | Page and assets are served, CSP and headers are present, no inline script, no `innerHTML` |
| `TestBrowserStyleHandshake` | Same-origin handshake with the bearer subprotocol works; a cross-origin one gets 403 |
| `TestProtocolSmokeWithNode` | Runs `chat.js` in Node against a live server: auth, DM, history sync, presence, send, receipt, typing, edit, delete, offline catch-up, forced reconnect, bad token |
| `TestBrowserTwoTabs` | Drives the real page in two headless Chrome/Edge tabs over the DevTools protocol: signup, DM, presence, typing, receipts, edit, one tab leaving, offline sends and a delete, return and resync |

The Node and browser tests skip when `node` or a Chromium-based browser is missing. Set `CHAT_BROWSER` to the browser's executable to choose one.

## Manual checklist

Use two windows, A and B.

1. A: **Sign up** `alice`. B: **Sign up** `bob`. Both show the green `online` badge.
2. A: **New DM** with `bob`. A's header shows `bob (invited)`, with no presence. B gets an **Invitations** entry without a reload.
3. B: **Accept**. The DM opens in B, and A's header now shows `bob (online)`.
4. Type in A without sending. B shows "alice is typing…", which disappears about 5 s after the last keystroke.
5. A sends a message. It shows `sending…`, then `✓ sent`, then `✓✓ delivered`. Once B has the DM open, it shows `✓✓ read` in blue.
6. A: **edit** the message. B shows the new text with `(edited)`.
7. A: **delete** a message. Both windows show "message deleted".
8. Close B. After the presence grace period (10 s by default), A shows `bob (offline, last seen …)`.
9. A sends two more messages while B is closed.
10. Open B again and log in as bob. Both messages appear, and the deleted message's text never does. A shows bob online again.
11. Stop the server (Ctrl+C) with both windows open. The badges turn `connecting`. Start the server again: both reconnect on their own, and anything sent in the meantime appears.
12. A: **New group** with members `bob`. B gets an invitation and accepts it. A invites a third user with **Add**; that user is listed as `(invited)` until they accept. B: **Leave group**. The group disappears from B's sidebar, and A sees "bob left".
14. Sign up `eve` in a third window and open a DM with `bob`. In B, click **Block** on eve's invitation. eve's further DMs and invitations never reach bob, and eve is not told.
13. Wait 5 minutes without touching B (default `CHAT_AWAY_AFTER`). A shows bob as `away`. Moving the mouse in B brings bob back to `online`.
