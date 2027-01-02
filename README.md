<div align="center">

# chat_server

**A chat backend in Go: WebSockets, presence, per-conversation ordering and offline sync, built so that a crash never loses a message.**

[![CI](https://github.com/Algo-Vision404/chat_server/actions/workflows/ci.yml/badge.svg)](https://github.com/Algo-Vision404/chat_server/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7_(optional)-DC382D?logo=redis&logoColor=white)
![WebSocket](https://img.shields.io/badge/WebSocket-coder%2Fwebsocket-010101)
![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-tracing-425CC7?logo=opentelemetry&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-metrics-E6522C?logo=prometheus&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-dev_stack-2496ED?logo=docker&logoColor=white)
<br>
![Race detector](https://img.shields.io/badge/tests-race--detector_clean-2ea44f)
![Crash tests](https://img.shields.io/badge/crash_tests-SIGKILL_under_load-2ea44f)
![Multi-node](https://img.shields.io/badge/multi--node-Redis_Pub%2FSub-6f42c1)

</div>

---

## Contents

- [Features](#features)
- [Tech stack](#tech-stack)
- [Architecture](#architecture)
- [Design](#design)
- [Project structure](#project-structure)
- [Getting started](#getting-started)
- [Configuration](#configuration)
- [API](#api)
- [Testing and reliability](#testing-and-reliability)
- [Performance](#performance)
- [Scaling to multiple nodes](#scaling-to-multiple-nodes)
- [Known limitations](#known-limitations)
- [Further reading](#further-reading)

---

## Features

| Area | What you get |
|---|---|
| **Conversations** | Direct messages (one per user pair) and groups with owner, admin and member roles; invite, remove, leave, transfer ownership, delete |
| **Consent and blocking** | Joining needs consent: adding someone creates an invitation they accept or decline (DMs work as message requests). Blocking drops the blocked user's invitations silently and hides presence both ways |
| **Messaging** | Text messages with at-least-once delivery, client-generated idempotency keys and a gapless server-assigned `seq` per conversation |
| **Message lifecycle** | Edit (author only) and soft delete (author, or group moderators); deleted content is tombstoned in sync |
| **Receipts** | Per-member `delivered` and `read` markers ("everything from others up to seq N"), persistent and monotonic; one event per marker move, so reading a burst of messages costs one event, not one per message |
| **Typing** | Ephemeral, throttled indicators with a server-side TTL; never written to the database |
| **Presence** | Online, away and offline status aggregated across devices, with a reconnect grace period; persisted `last_seen` with a privacy setting; visible only to users who share a conversation; updates are coalesced per user and retried until delivered or superseded, so none are dropped under load |
| **Offline sync** | Per-conversation cursors; periodic **watermarks** reveal missed events even on quiet conversations |
| **Auth** | Argon2id passwords; opaque access and refresh tokens stored hashed; refresh rotation with reuse detection |
| **Hardening** | Per-IP, per-user, sync and typing rate limits; bounded outbound queues; slow-consumer eviction; frame size limits; strict CSP on the web client |
| **Operations** | Prometheus metrics, OpenTelemetry tracing, structured logs with `request_id` and `trace_id`, graceful drain on SIGTERM |
| **Clients** | Reusable Go client library and a minimal browser test client |

## Tech stack

| Layer | Technology | Version | Role |
|---|---|---|---|
| Language | [Go](https://go.dev) | 1.26 | Server, client library, load generator, tests |
| Transport | [`coder/websocket`](https://github.com/coder/websocket) | v1.8.17 | WebSocket server and client, `chat.v1` subprotocol |
| HTTP | Go `net/http` (`ServeMux` patterns) | stdlib | REST API, health checks, static assets |
| Database | [PostgreSQL](https://www.postgresql.org) | 16 | Source of truth: users, sessions, conversations, messages, events, receipts |
| DB driver | [`jackc/pgx`](https://github.com/jackc/pgx) | v5.14 | Connection pool, transactions, row locks |
| Migrations | [`golang-migrate`](https://github.com/golang-migrate/migrate) | v4.20 | Embedded SQL migrations (`//go:embed`), applied on start |
| Live fan-out | In-process broker / [Redis](https://redis.io) Pub/Sub via [`go-redis`](https://github.com/redis/go-redis) | Redis 7, v9.24 | Best-effort delivery across connections and nodes |
| Password hashing | `golang.org/x/crypto/argon2` (Argon2id) | — | OWASP baseline parameters, PHC-encoded hashes |
| Rate limiting | `golang.org/x/time/rate` | — | Keyed token buckets with idle eviction |
| Metrics | [Prometheus client](https://github.com/prometheus/client_golang) | v1.25 | `/metrics`: connections, latency, sync size, drops |
| Tracing | [OpenTelemetry](https://opentelemetry.io) | v1.48 | Spans for HTTP, WebSocket frames and the send transaction; W3C `traceparent` |
| Logging | Go `log/slog` (JSON) | stdlib | Request-scoped logs with `request_id` and `trace_id` |
| Web client | Vanilla ES modules, no build step | — | `chat.js` protocol module (also runs in Node), `app.js` UI |
| Dev stack | Docker Compose | — | Postgres on `:55432`, Redis on `:56379` |
| CI | GitHub Actions | — | `gofmt`, `go vet`, race tests in normal and fault-injection builds |

## Architecture

```mermaid
flowchart LR
    subgraph Clients
        B[Browser<br/>app.js + chat.js]
        G[Go client library]
    end

    subgraph Node["Server node"]
        MW[HTTP middleware<br/>request id · tracing · rate limits]
        REST[REST API<br/>auth · conversations · presence]
        GW[WebSocket gateway<br/>registry · bounded queues · heartbeat]
        SVC[Chat service<br/>seq allocation · idempotency]
        PR[Presence and typing<br/>ephemeral state]
    end

    PG[(PostgreSQL<br/>source of truth)]
    BR{{Broker<br/>in-process / Redis}}

    B & G -- HTTPS --> MW --> REST
    B & G -- "WSS · chat.v1" --> GW
    REST --> SVC
    GW --> SVC
    SVC -- "transaction" --> PG
    SVC -- "after commit" --> BR
    PR --> BR
    BR --> GW
    GW -- "ready / watermarks (read from PG)" --> PG
```

**Postgres determines what happened, WebSockets communicate it, and sync guarantees that clients eventually discover all of it.** Live fan-out is an optimization layered over Postgres. Anything it drops is recovered through sync.

### Send path

```mermaid
sequenceDiagram
    autonumber
    participant A as Sender
    participant GW as Gateway
    participant DB as PostgreSQL
    participant BR as Broker
    participant R as Recipient

    A->>GW: send {conversation_id, client_msg_id, body}
    GW->>DB: BEGIN · SELECT … FOR UPDATE (conversation)
    GW->>DB: idempotency check (sender, client_msg_id)
    alt already committed
        DB-->>GW: original seq
        GW-->>A: ack {duplicate: true, seq}
    else new message
        GW->>DB: last_seq += 1 · INSERT message + event · COMMIT
        GW->>BR: publish committed event row
        BR-->>R: event {seq}
        GW-->>A: ack {seq}
    end
    Note over R: seq > cursor + 1 → gap → sync
    Note over R: watermark last_seq > cursor → sync
```

## Design

### Invariants

| # | Invariant | Enforced by |
|---|---|---|
| 1 | **Durability:** a message exists once its `messages` and `events` rows commit, and the ACK is sent only after commit | Send transaction order; crash tests |
| 2 | **Consistency:** live payloads are rendered from the committed row by the same code that serves sync | Shared rendering; byte-equality test |
| 3 | **Persistence:** no client-visible durable state lives only in memory (status and typing are ephemeral by design; `last_seen` is persisted) | Schema; typing "no table changes" test |
| 4 | **Single recovery path:** sync is the only recovery mechanism; there is no outbox and no replay queue | Heartbeat contract below |

Ordering and idempotency are enforced in the database:

- `UNIQUE (conversation_id, seq)` on `events`.
- `UNIQUE (conversation_id, sender_id, client_msg_id)` on `messages`.
- Sequence numbers are allocated only under the conversation row lock, after the idempotency check. Concurrent retries of the same send therefore never allocate two sequence numbers, and a rollback never leaves a gap.

### Heartbeat and watermark contract

| Item | Specification |
|---|---|
| `ready` | First frame on every connection: a full snapshot of `{conversation_id, last_seq}` for current memberships |
| `watermarks` | Every **15 s**, even when empty, listing conversations whose `last_seq` changed; a **full snapshot every 60 s** |
| Source | Always read from Postgres, never inferred from broker traffic. One node-wide loop reads every connected user's watermarks in batched queries (one per 1,000 users per tick), so idle connections do not add database round trips |
| Paging | At most **100** entries per frame, with `snapshot_id`, zero-based `page` and `has_more`; pages from different snapshots are never combined |
| Client check | `server_last_seq > cursor`, or a live `seq > cursor + 1`, triggers a sync (coalesced and rate limited); an unknown conversation syncs from 0 |
| Stale connection | No application frame for **2.5×** the interval (37.5 s) → reconnect with exponential backoff and jitter |
| Membership | `not_a_member` drops the local cursor; `gone` means the conversation was deleted |
| Ping/pong | WebSocket protocol pings are for liveness only and carry no application data |

## Project structure

```text
chat_server/
├── cmd/
│   ├── chatserver/        # Server entry point (config, migrations, graceful shutdown)
│   ├── demo/              # Scripted end-to-end scenarios (receipts, edits, typing, presence, limits, shutdown)
│   ├── demorecovery/      # Quiet-conversation recovery demo with production heartbeat settings
│   ├── loadgen/           # Load generator: 1 or 2 self-hosted nodes, or an external server
│   └── wsprobe/           # Prints ready/watermarks frames for a user
├── internal/
│   ├── app/               # Wiring: routes, middleware, limiters, shutdown order
│   ├── auth/              # Signup/login, Argon2id, opaque tokens, rotation and reuse detection
│   ├── broker/            # Broker interface + in-process broker
│   │   ├── brokertest/    # Contract every broker must pass
│   │   └── redisbroker/   # Redis Pub/Sub broker (pipelined fan-out) + two-node test
│   ├── chat/              # Conversations, membership, send/edit/delete, receipts, sync, watermarks
│   ├── client/            # Go client library: cursors, gap detection, retries, reconnect
│   ├── config/            # Environment configuration and validation
│   ├── db/                # pgx pool and embedded migrations
│   ├── fault/             # Named failure points (no-ops unless built with -tags faultinject)
│   ├── gateway/           # WebSocket endpoint, frame dispatch, heartbeat, backpressure
│   ├── httpx/             # JSON helpers, errors, request id and tracing middleware
│   ├── metrics/           # Prometheus metrics
│   ├── presence/          # Online/away/offline, last_seen, privacy
│   ├── protocol/          # Wire format shared by server and clients
│   ├── ratelimit/         # Keyed token buckets
│   ├── telemetry/         # OpenTelemetry setup
│   ├── typing/            # Ephemeral typing indicators
│   ├── web/               # Embedded browser client + Node and headless-browser tests
│   ├── testserver/        # In-process server, raw WS client and freezable TCP proxy for tests
│   └── testutil/          # Isolated scratch databases per test
├── migrations/            # SQL schema (embedded into the binary)
├── test/crash/            # Subprocess tests that kill the server at each send point and under load
├── docs/                  # Load baseline, multi-node guide, web client checklist
├── scripts/               # PowerShell demos (REST flow, fault matrix table)
├── docker-compose.yml     # Postgres 16 + Redis 7
├── Makefile, tasks.ps1    # Same targets for Unix shells and PowerShell
└── .github/workflows/     # CI
```

## Getting started

### Prerequisites

- Go 1.26+
- Docker (for Postgres and, optionally, Redis)
- Optional: Node 22+ and Chrome or Edge, for the web client tests

### Run

```powershell
docker compose up -d --wait   # Postgres :55432, Redis :56379
./tasks.ps1 run               # or: make run  →  http://localhost:8080
```

Open **http://localhost:8080** in two windows (for example, one normal and one private) and sign up two users. See [docs/web-client.md](docs/web-client.md) for a manual checklist.

### Common tasks

| `./tasks.ps1 <target>` / `make <target>` | Description |
|---|---|
| `run` / `build` | Run or build the server |
| `test` | Unit and integration tests against real Postgres |
| `test-fault` | Everything above, plus fault-injection and process-kill tests |
| `test-crash` | Only the subprocess SIGKILL tests |
| `matrix` | Send-path crash-injection matrix as a pass/fail table |
| `demo-recovery` | A dropped publish is recovered within one 15 s heartbeat, with no reconnect |
| `demo-receipts` · `demo-edits` · `demo-typing` · `demo-presence` · `demo-limits` · `demo-shutdown` | End-to-end scenarios |
| `loadtest` · `loadtest-2n` | 500 users for 60 s on one node, or two nodes over Redis |

## Configuration

All settings are environment variables. Defaults are in [`internal/config`](internal/config/config.go).

<details>
<summary><b>Core</b></summary>

| Variable | Default | Notes |
|---|---|---|
| `CHAT_ADDR` | `:8080` | Listen address |
| `CHAT_DATABASE_URL` | local compose DSN | Add `pool_max_conns=32` under load (see [Performance](#performance)) |
| `CHAT_AUTO_MIGRATE` | `true` | Apply migrations on start |
| `CHAT_BROKER` / `CHAT_REDIS_URL` | `inprocess` | `redis` for multi-node |
| `CHAT_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `CHAT_SHUTDOWN_TIMEOUT` | `15s` | Drain budget on SIGTERM |

</details>

<details>
<summary><b>Auth, heartbeat and presence</b></summary>

| Variable | Default |
|---|---|
| `CHAT_ACCESS_TTL` / `CHAT_REFRESH_TTL` | `15m` / `720h` |
| `CHAT_WATERMARK_INTERVAL` / `CHAT_SNAPSHOT_INTERVAL` | `15s` / `60s` |
| `CHAT_PING_INTERVAL` / `CHAT_SESSION_CHECK` | `20s` / `15s` |
| `CHAT_AWAY_AFTER` / `CHAT_PRESENCE_GRACE` | `5m` / `10s` |
| `CHAT_TYPING_TTL` / `CHAT_TYPING_THROTTLE` | `5s` / `2s` |

</details>

<details>
<summary><b>Limits and backpressure</b></summary>

| Variable | Default | Scope |
|---|---|---|
| `CHAT_RATE_USER_PER_SEC` / `_BURST` | `20` / `40` | Sends and mutations, shared by REST and WebSocket |
| `CHAT_RATE_SYNC_PER_SEC` / `_BURST` | `100` / `300` | Sync requests per user |
| `CHAT_RATE_TYPING_PER_SEC` / `_BURST` | `10` / `20` | Typing frames per user (excess dropped silently) |
| `CHAT_RATE_IP_PER_SEC` / `_BURST` | `50` / `100` | All HTTP per IP (health and metrics exempt) |
| `CHAT_RATE_AUTH_PER_SEC` / `_BURST` | `1` / `10` | Signup, login and refresh per IP |
| `CHAT_MAX_FRAME_BYTES` | `65536` | Larger frames close the connection with 1009 |
| `CHAT_MAX_BODY_CHARS` | `4000` | |
| `CHAT_OUTBOUND_QUEUE` | `256` | Frames per connection before slow-consumer eviction |
| `CHAT_WRITE_TIMEOUT` | `10s` | |
| `CHAT_ALLOWED_ORIGINS` | same origin | Extra WebSocket origin patterns (comma-separated) |

</details>

<details>
<summary><b>Observability</b></summary>

| Variable | Default |
|---|---|
| `CHAT_METRICS` | `true` (exposes `/metrics`) |
| `CHAT_OTEL_STDOUT` | `false` (export spans as JSON to stdout) |

</details>

## API

### REST

JSON bodies. Authenticated endpoints use `Authorization: Bearer <access token>`.

| Method and path | Description |
|---|---|
| `POST /v1/auth/signup` · `login` · `refresh` · `logout` | Tokens, rotation and family revocation |
| `GET /v1/me` · `GET /v1/users/by-username/{username}` | |
| `GET /v1/conversations` · `GET /v1/conversations/{id}` | Memberships with `last_seq` |
| `POST /v1/conversations/dm` `{user_id}` | One per user pair; the creator joins, the other user is invited (calling it back accepts) |
| `POST /v1/conversations/groups` `{title, member_ids}` | |
| `POST /v1/conversations/{id}/members` `{user_id, role}` | Owner or admin; creates an invitation |
| `PATCH /v1/conversations/{id}/members/{user_id}` `{role}` | Owner; `owner` transfers ownership |
| `DELETE /v1/conversations/{id}/members/{user_id}` | Remove, leave (your own id), or revoke a pending invitation |
| `GET /v1/invitations` | Your pending invitations |
| `POST /v1/invitations/{id}/accept` · `/decline` | Join (a `member_join` event) or refuse |
| `GET /v1/blocks` · `PUT`/`DELETE /v1/blocks/{user_id}` | Block or unblock a user |
| `DELETE /v1/conversations/{id}` | Owner; sync then answers `gone` |
| `GET /v1/conversations/{id}/messages/{message_id}/receipts` | Which members have received and read the message, computed from their markers |
| `GET /v1/presence` | Presence of everyone you share a conversation with |
| `GET` / `PUT /v1/me/settings` | `last_seen_visibility`: `members` or `nobody` |
| `GET /healthz` · `/readyz` · `/metrics` | Liveness · readiness (503 while draining) · Prometheus |

### WebSocket: `GET /v1/ws`, subprotocol `chat.v1`

Authenticate with the `Authorization` header, or, in browsers, with a second subprotocol `bearer.<access token>`. Frame types are defined in [`internal/protocol`](internal/protocol/protocol.go).

| Direction | Frames |
|---|---|
| Client → server | `send` · `sync` · `edit` · `delete` · `receipt {kind, up_to_seq}` · `typing` · `activity` |
| Server → client | `ready` · `watermarks` · `event` · `ack` · `sync_result` · `typing` · `presence` · `invitation` · `error` |

Event types (all consume a `seq`): `message` · `edit` · `delete` · `delivered` · `read` · `member_join` · `member_leave` · `member_role`.

| Close code | Meaning |
|---|---|
| `4000` | Slow consumer: the outbound queue was full; reconnect and sync |
| `4001` | Session expired or revoked |
| `4002` | Server shutting down; reconnect elsewhere |
| `1009` | Frame too large |

## Testing and reliability

All tests run against real Postgres, each on its own scratch database, and pass under `-race` in both the normal and `-tags faultinject` builds.

| Guarantee | Evidence |
|---|---|
| Duplicate and concurrent retries allocate one `seq` | `internal/gateway/send_test.go`, `internal/chat` |
| Failure before commit, after commit and before ACK | `internal/gateway/matrix_fault_test.go` → `./tasks.ps1 matrix` |
| Quiet-conversation recovery within one heartbeat | `internal/client/client_test.go`, `cmd/demorecovery` |
| Stale connection, removal, deletion, 250-conversation paging | `internal/client` |
| Process killed at each send point; 5 random SIGKILLs under load | `test/crash` |
| Slow consumers, rate limits, oversized frames | `internal/gateway/limits_test.go` |
| Heartbeat queries stay constant as connections grow; revoked sessions are closed | `internal/gateway/heartbeat_test.go` |
| Graceful shutdown keeps every committed message's ACK | `internal/app/observability_test.go` |
| Metrics and trace propagation | `internal/app/observability_test.go` |
| Two nodes over Redis | `internal/broker/redisbroker/multinode_test.go` |
| Invitees get nothing until they accept; blocks drop invitations and hide presence | `internal/chat/invitations_test.go` |
| Receipt markers: one event per advance, never triggered by other receipts; old receipts migrated | `internal/chat/receipts_test.go`, `internal/db/db_test.go` |
| Presence: no updates dropped under a 4,500-user backlog; flapping collapses to the latest status; failures retried; superseded retries never delivered | `internal/presence/queue_test.go` |
| Real browser, two tabs, invitation, offline and resync | `internal/web` (`TestBrowserTwoTabs`) |

<details>
<summary><b>Crash-injection matrix</b> (<code>./tasks.ps1 matrix</code>)</summary>

| Scenario | Expected and verified |
|---|---|
| Failure before commit | No message, no event, `last_seq` unchanged; the retry takes the next `seq` |
| Failure after commit, before publish | Event is in Postgres; the next watermark reveals it; sync returns it; the retry gets the original ACK |
| Failure after publish, before ACK | The retry returns the original ACK; no new event |
| Duplicate `client_msg_id` | One message, one event |
| Concurrent retries of one `client_msg_id` | One `seq`, no gaps |

</details>

## Performance

From [`cmd/loadgen`](cmd/loadgen/main.go). Users are in groups of 5 and send mixed traffic (messages, typing, read receipts). Every run ends by checking convergence and the Postgres invariants.

| Run | Connections | Acked msg/s | ACK p50 / p95 | Invariants |
|---|---|---|---|---|
| 500 users, 1 node, DB pool 32 | 500 | 245 | 36 / 112 ms | ✅ |
| 500 users, 2 nodes + Redis | 500 | 242 | 61 / 181 ms | ✅ |
| 3,000 mostly idle users (batched heartbeat) | 3,000 | 151 | 20 / 51 ms | ✅ |
| Saturation (1,000 msg/s offered) | 1,000 | 311 | 1.4 / 4.3 s | ✅ no errors or drops |

These numbers come from one Windows machine, with Postgres in Docker and the load generator in the same process as the server, and every commit durable before the ACK. They are best used to compare changes over time. Details and findings, including pool sizing and pipelined fan-out, are in [docs/load-baseline.md](docs/load-baseline.md).

## Scaling to multiple nodes

Set `CHAT_BROKER=redis` on every node and share one Postgres. Sequence numbers, sessions, idempotency, watermarks and sync all live in Postgres, so any node can serve any user. Redis only carries live frames, and anything it drops or reorders is repaired by sync.

What remains per node (presence aggregation, typing timers, rate limits) and how to move each to shared state is described in [docs/multi-node.md](docs/multi-node.md).

## Known limitations

- Presence, typing timers and rate limits are per node.
- `X-Forwarded-For` is not trusted yet. Behind a proxy, IP rate limits apply to the proxy's address.
- `last_seen` is not updated if the process crashes rather than shutting down cleanly.
- Attachments and large-room fan-out are out of scope for v1.

## Further reading

- [docs/load-baseline.md](docs/load-baseline.md): load results, bottlenecks and next levers
- [docs/multi-node.md](docs/multi-node.md): what works across nodes today and what to change next
- [docs/web-client.md](docs/web-client.md): the browser client, its tests and a manual checklist
