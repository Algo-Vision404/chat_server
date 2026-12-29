# Multi-node

## What already works

Set `CHAT_BROKER=redis` and `CHAT_REDIS_URL` on every node, and point all nodes at the same Postgres. Then:

- **Live fan-out across nodes.** Every frame for a user (events, typing, presence) is published to that user's topic (`user:<id>`). Each node subscribes to the topics of the users connected to it. `TestTwoNodesShareLiveDelivery` runs two servers with Alice on one and Bob on the other: messages, typing and presence all cross nodes live, with no sync fallback.
- **Correctness does not depend on the broker.** Postgres is the source of truth. Sequence numbers are allocated under the conversation row lock in Postgres, so they are global across nodes. Watermarks and sync read Postgres directly. A message lost by Redis (a restart, a node reconnecting, a subscription not yet active) is found by the next watermark frame (at most 15 s) or by `ready` on reconnect. Cross-node reordering is detected as a gap and resolved by sync.
- **Sessions are in Postgres**, so any node can authenticate any token. Sticky sessions are not required.
- **Idempotency is in Postgres** (`UNIQUE(conversation_id, sender_id, client_msg_id)`), so a client may retry a send on a different node after a failover and still get exactly one message.
- **The broker contract** (`internal/broker/brokertest`) is the bar any new implementation must pass. The in-process and Redis brokers both pass it.

## What does not work yet (single-node assumptions)

| Area | Current behaviour | Change needed |
|---|---|---|
| Presence aggregation | Each node tracks only its own connections. A user with devices on two nodes can flap (node A says offline while node B still has a connection). `last_seen` is written by whichever node sees the last local disconnect. | Keep per-user connection counts in Redis (for example a hash of node id to count with a TTL heartbeat), and decide online/away/offline transitions from the global count. |
| Typing state | The throttle and TTL timers are per node. A typist reconnecting to another node can produce an extra `start`, and a `stop` may come from the old node's TTL. | Acceptable for an ephemeral feature. If needed, move typing state to Redis keys with TTL. |
| Rate limits | Per-node token buckets, so N nodes allow N times the budget. | Redis-backed limiter (a Lua token bucket), or route each user to one node. |
| Client IP | Taken from the TCP peer; `X-Forwarded-For` is ignored. Behind a load balancer every client shares the LB's IP budget. | Trusted-proxy configuration that honours forwarded headers only from known proxies. |
| Fan-out cost | One publish per recipient (pipelined). Large rooms cost O(members) per message. | Per-conversation topics for large groups: nodes subscribe to conversations their users are in. |

## Load balancing

- WebSockets: any L4/L7 balancer that supports upgrades. Health check `/readyz`, which returns 503 while draining. Liveness check `/healthz`.
- Rolling deploys: send SIGTERM. The node reports not-ready, finishes in-flight frames, flushes their ACKs, and closes connections with code 4002. Clients reconnect (with jitter) to another node and recover through `ready` and sync. `TestGracefulShutdownLosesNoAckedMessages` covers this on one node.
- Size the Postgres pool per node (`pool_max_conns` in `CHAT_DATABASE_URL`) so that nodes × pool stays under Postgres `max_connections`. Use PgBouncer (transaction mode) beyond that. The server uses no session-level state.

## Run two nodes locally

```powershell
docker compose up -d --wait
$env:CHAT_BROKER = "redis"
$env:CHAT_ADDR = "127.0.0.1:8081"; Start-Process go -ArgumentList "run ./cmd/chatserver"
$env:CHAT_ADDR = "127.0.0.1:8082"; Start-Process go -ArgumentList "run ./cmd/chatserver"
```

Open http://127.0.0.1:8081 in one window and http://127.0.0.1:8082 in another. Users on different nodes can chat live.
