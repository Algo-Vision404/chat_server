# chat_server

A chat backend in Go with WebSockets, presence, per-conversation message ordering and offline sync. It supports direct messages and groups, delivery and read receipts, typing indicators, edit and soft delete, and presence with `last_seen`. It runs as one node today, and runs as several nodes with Redis.

Stack: Go, [`coder/websocket`](https://github.com/coder/websocket), [`pgx`](https://github.com/jackc/pgx), [`golang-migrate`](https://github.com/golang-migrate/migrate), PostgreSQL, optional Redis, OpenTelemetry, Prometheus.

## Design in one paragraph

**Postgres determines what happened, WebSockets communicate it, and sync guarantees that clients eventually discover all of it.** Every client-visible change is a row in `events`, with a per-conversation `seq` allocated under the conversation row lock. Sequences are gapless because the increment rolls back with the transaction. The ACK is sent only after commit. Live fan-out is built from the committed row and is best-effort. Clients apply events strictly in `seq` order, and sync when they see a gap, or when a periodic **watermark** frame shows they are behind. Sync is the only recovery path: there is no outbox and no replay queue.

### Invariants

1. **Durability:** a message exists once its `messages` and `events` rows commit. The ACK is sent only after commit.
2. **Consistency:** live payloads are rendered from the committed row by the same code as sync.
3. **Persistence:** no client-visible durable state lives only in memory. Online, away and offline status and typing are ephemeral by design; `last_seen` is persisted.
4. **Single recovery path:** sync. The heartbeat contract below is therefore normative.

### Heartbeat and watermark contract

- `ready` is the first frame on every connection. It is a full snapshot of `{conversation_id, last_seq}` for the user's current memberships.
- A `watermarks` frame is sent every 15 s, **even when empty**, listing conversations whose `last_seq` changed. A full snapshot is sent every 60 s. Watermarks are read from Postgres, never inferred from broker traffic.
- Pages hold at most 100 entries and carry `snapshot_id`, a zero-based `page`, and `has_more`. Clients never combine pages from different snapshots.
- A client with no application frame for 2.5× the interval (37.5 s) treats the connection as stale and reconnects with exponential backoff and jitter.
- `server_last_seq > client_last_seq`, or a live `seq > cursor + 1`, triggers a sync. Syncs are coalesced and rate limited. An unknown conversation syncs from 0.
- `not_a_member` drops the local cursor, and `gone` means the conversation was deleted.
- WebSocket ping/pong is for liveness only.

## Quick start

```powershell
docker compose up -d --wait     # Postgres on :55432 (Redis on :56379, optional)
./tasks.ps1 run                 # or: make run   (http://localhost:8080)
```

Open http://localhost:8080 in two windows to use the [web test client](docs/web-client.md).

## Tasks

| Command (`./tasks.ps1 <x>` or `make <x>`) | What it does |
|---|---|
| `test` | Unit and integration tests against real Postgres |
| `test-fault` | Everything, plus fault-injection and process-kill tests (`-tags faultinject`) |
| `test-crash` | Only the subprocess kill tests (`test/crash`) |
| `matrix` | Prints the send-path crash-injection matrix as a pass/fail table |
| `demo-recovery` | A dropped live publish is recovered within one 15 s heartbeat, with no reconnect |
| `demo-receipts`, `demo-edits`, `demo-typing`, `demo-presence`, `demo-limits`, `demo-shutdown` | Scripted end-to-end scenarios |
| `loadtest` | 500 users for 60 s; see [load baseline](docs/load-baseline.md) |

Tests use isolated scratch databases. Redis tests skip if Redis is not running. The web tests use Node and headless Chrome or Edge when they are available.

## API

REST (JSON; `Authorization: Bearer <access token>`):

| Endpoint | |
|---|---|
| `POST /v1/auth/signup`, `/login`, `/refresh`, `/logout` | Argon2id passwords. Opaque tokens stored as SHA-256 hashes. Refresh rotation with reuse detection, which revokes the whole family. |
| `GET /v1/me`, `GET /v1/users/by-username/{u}` | |
| `GET /v1/conversations`, `GET /v1/conversations/{id}` | |
| `POST /v1/conversations/dm` `{user_id}` | One DM per user pair |
| `POST /v1/conversations/groups` `{title, member_ids}` | |
| `POST /v1/conversations/{id}/members`, `PATCH`/`DELETE .../members/{user_id}` | Owner, admin and member permissions |
| `DELETE /v1/conversations/{id}` | Owner only; sync then answers `gone` |
| `GET /v1/conversations/{id}/messages/{mid}/receipts` | |
| `GET /v1/presence`, `GET`/`PUT /v1/me/settings` | Presence of co-members; `last_seen_visibility: members \| nobody` |
| `GET /healthz`, `/readyz`, `/metrics` | |

WebSocket `GET /v1/ws` with subprotocol `chat.v1`. It authenticates with the `Authorization` header or a `bearer.<token>` subprotocol (for browsers). Frames are in `internal/protocol`:

- **Client to server:** `send {conversation_id, client_msg_id, body}`, `sync {conversation_id, after_seq, limit}`, `edit`, `delete`, `receipt {kind: delivered|read}`, `typing {state}`, `activity`.
- **Server to client:** `ready`, `watermarks`, `event`, `ack`, `sync_result`, `typing`, `presence`, `error {code, retry_after_ms}`.

Close codes: 4000 slow consumer, 4001 session expired or revoked, 4002 server shutting down. 1009 means the frame was too large.

## Reliability evidence

| Concern | Where it is tested |
|---|---|
| Duplicate and concurrent retries allocate one seq | `internal/gateway/send_test.go`, `internal/chat` |
| Failure before commit, after commit, before ACK | `internal/gateway/matrix_fault_test.go` (`./tasks.ps1 matrix`) |
| Quiet-conversation recovery within one heartbeat (Task 6 gate) | `internal/client/client_test.go`, `cmd/demorecovery` |
| Stale connection, removal, deletion, 250-conversation paging | `internal/client` |
| Process killed at each send point, and 5 random SIGKILLs under load | `test/crash` |
| Slow consumers, rate limits, oversized frames | `internal/gateway/limits_test.go` |
| Graceful shutdown keeps every committed message's ACK | `internal/app/observability_test.go` |
| Two nodes over Redis | `internal/broker/redisbroker/multinode_test.go` |
| Real browser, two tabs, offline and resync | `internal/web` (`TestBrowserTwoTabs`) |

## Configuration

Environment variables, with defaults in `internal/config`:

| Variable | Default | |
|---|---|---|
| `CHAT_ADDR` | `:8080` | |
| `CHAT_DATABASE_URL` | local compose DSN | Add `pool_max_conns=32` under load (see the baseline) |
| `CHAT_BROKER` / `CHAT_REDIS_URL` | `inprocess` | `redis` for multi-node; see [multi-node](docs/multi-node.md) |
| `CHAT_ACCESS_TTL` / `CHAT_REFRESH_TTL` | `15m` / `720h` | |
| `CHAT_WATERMARK_INTERVAL` / `CHAT_SNAPSHOT_INTERVAL` | `15s` / `60s` | Heartbeat contract |
| `CHAT_AWAY_AFTER` / `CHAT_PRESENCE_GRACE` | `5m` / `10s` | |
| `CHAT_TYPING_TTL` / `CHAT_TYPING_THROTTLE` | `5s` / `2s` | |
| `CHAT_RATE_USER_PER_SEC` / `_BURST` | `20` / `40` | Sends and mutations, shared by REST and WebSocket |
| `CHAT_RATE_SYNC_*`, `CHAT_RATE_TYPING_*` | `100/300`, `10/20` | |
| `CHAT_RATE_IP_*`, `CHAT_RATE_AUTH_*` | `50/100`, `1/10` | Per IP; the auth limit applies to signup, login and refresh |
| `CHAT_MAX_FRAME_BYTES`, `CHAT_MAX_BODY_CHARS`, `CHAT_OUTBOUND_QUEUE` | `65536`, `4000`, `256` | |
| `CHAT_ALLOWED_ORIGINS` | same origin | Extra WebSocket origins (comma-separated patterns) |
| `CHAT_OTEL_STDOUT` | `false` | Export trace spans to stdout |
| `CHAT_SHUTDOWN_TIMEOUT` | `15s` | |

## Known limitations

- Presence, typing timers and rate limits are per node; see [multi-node](docs/multi-node.md).
- `X-Forwarded-For` is not trusted yet; behind a proxy, IP rate limits apply to the proxy's address.
- `last_seen` is not updated if the process crashes rather than shutting down cleanly.
- Attachments and large-room fan-out are out of scope for v1.
