# Load test baseline

Produced with `cmd/loadgen`. It drives one client-library connection per simulated user. Users are in groups of 5, and each sends messages at a Poisson rate. 20% of sends are preceded by a typing indicator, and recipients answer 10% of received messages with a read receipt. Every message body carries its send timestamp, so recipients measure end-to-end latency.

Each user waits for an ACK before sending again (closed loop). Past saturation, throughput flattens and latency grows; requests are not dropped.

After traffic stops, every run checks that:

- every client's cursor equals its conversation's `last_seq` in Postgres;
- every conversation's events are exactly `1..last_seq`, with no gaps;
- no `(conversation, sender, client_msg_id)` is stored twice;
- the server recorded no publish errors, slow-consumer disconnects or dropped frames.

## Environment

One Windows machine with 12 logical CPUs. Postgres 16 and Redis 7 run in Docker Desktop (WSL2). Go 1.26.5. The load generator and the server(s) run in **one process**, so client and server compete for the same CPUs. Every commit is durable (`synchronous_commit` default), and the ACK is sent only after commit. These are conservative numbers for comparing changes, not a capacity claim.

## Results

| Run | Command | Held conns | Acked msg/s | Live deliveries/s | ACK p50 / p95 / p99 | Invariants |
|---|---|---|---|---|---|---|
| A. Baseline, default DB pool (12) | `-users 500 -duration 60s` | 500 | 236 | 945 | 97 / 323 / 518 ms | ok |
| B. Baseline, DB pool 32 | `-users 500 -duration 60s -db-pool 32` | 500 | 245 | 978 | **36 / 112 / 178 ms** | ok |
| C. Two nodes over Redis | `-users 500 -duration 60s -nodes 2 -db-pool 16` | 500 | 242 | 969 | 61 / 181 / 300 ms | ok |
| D. Saturation | `-users 1000 -rate 1 -duration 30s -db-pool 32` | 1000 | 311 (1000 offered) | 1243 | 1444 / 4301 / 5480 ms | ok |
| E. Many connections | `-users 3000 -rate 0.05 -duration 30s -db-pool 32` | 3000 | 147 | 587 | 26 / 91 / 154 ms | ok |
| E2. Same, batched heartbeat | `-users 3000 -rate 0.05 -duration 45s -db-pool 32` | 3000 | 151 | 602 | **20 / 51 / 75 ms** | ok |

Send-to-recipient latency tracks ACK latency within a millisecond in every run, because the event is published before the ACK is written. No run had reconnects, send errors or server-side drops. Run C detected 0 client gaps with pipelined publishing. An earlier, unpipelined run detected 4; see below.

## Findings

1. **The DB pool size was the main lever (A to B).** pgx defaults to `max(4, NumCPU)` connections. Each send is one transaction of about nine round trips plus a durable commit, so a 12-connection pool queued requests at 250 msg/s. Raising it with `?pool_max_conns=32` in `CHAT_DATABASE_URL` cut p50 from 97 to 36 ms. No code change was needed.
2. **Multi-node fan-out was pipelined (run C).** The first two-node run had p50 135 ms. The live publish happens before the ACK and went to each recipient's user topic sequentially, one Redis round trip per member. Adding `broker.MultiPublisher` and a Redis pipeline sends the whole fan-out in one round trip: p50 135 to 61 ms, p95 390 to 181 ms.
3. **Cross-node ordering is restored by the client.** Two nodes publish to Redis independently, so a recipient can see seq N+1 before seq N. The unpipelined two-node run detected 4 such gaps, and each was resolved by a sync. Postgres stayed gapless and every client converged. This is the designed behaviour: order comes from `seq`, not from the transport.
4. **Saturation on this machine is about 450 write transactions per second (run D):** about 310 messages plus 140 receipts. The bound is Postgres commit throughput in Docker on Windows. Even past saturation there were no errors or drops, and clients converged within 3 s of stopping.
5. **The heartbeat no longer costs a query per connection (E to E2).** Originally each connection read its own watermarks and checked its own session every 15 s, about 400 queries every 15 s for 3,000 idle users. A single node-wide loop now reads watermarks for all connected users with one query per 1,000 users, and checks all sessions the same way: 24 heartbeat queries in the whole 45 s run, with an average tick of 120 ms for 3,000 users. Send latency fell from p50 26 to 20 ms and p99 154 to 75 ms, and there is one goroutine fewer per connection. The heartbeat contract is unchanged.
6. **Connections are cheap (run E).** 3,000 held connections, plus their 3,000 clients in the same process, used about 393 MiB of heap and 18,000 goroutines, about three per side per connection.

## Next levers (not implemented)

- **Fewer round trips per send:** combine the idempotency check, the membership check and the seq increment into one statement or a server-side function.
- **Native Linux:** run Postgres on Linux with fast storage, and move the load generator to another host.
- **Group commit:** tune `commit_delay` / `commit_siblings` for heavy write bursts. Durability is unchanged.
- **Large rooms:** for fan-out to hundreds or thousands of members, publish per conversation instead of per user, and batch presence.

## Reproduce

```powershell
docker compose up -d --wait
go run ./cmd/loadgen -users 500 -duration 60s -db-pool 32
go run ./cmd/loadgen -users 500 -duration 60s -nodes 2 -db-pool 16
```
