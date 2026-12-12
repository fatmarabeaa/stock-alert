# Stock Alert System

"Notify me when stock X reaches $190." Tracks alerts for many users against a continuous price
stream and notifies within a second of the price crossing the target.

Targets: 5,000 stocks, 5M users, ~1 price/s per stock, alert delivered in < 1 s.

**New here? Start with [HOW-IT-WORKS.md](HOW-IT-WORKS.md)** (simple explanation + how to test on your machine).
Full details of every design decision: [GUIDE.md](GUIDE.md).

## Architecture

```mermaid
flowchart LR
    client([Client]) -- "POST /api/alerts<br/>Idempotency-Key" --> api[Api<br/>ASP.NET]
    client <-. "WebSocket /ws" .-> api
    api -- "1 transaction:<br/>alert + outbox row" --> sql[(SQL Server<br/>alerts / outbox / notifications)]
    sql -- "poll outbox<br/>UPDLOCK, READPAST" --> outbox[OutboxWorker<br/>+ warm-up]
    outbox -- "ZADD / HSET" --> redis[(Redis)]
    sim[Simulator<br/>random walk] -- "XADD prices" --> redis
    redis -- "XREADGROUP prices" --> matcher[Engine: Matcher]
    matcher -- "ZRANGEBYSCORE" --> redis
    matcher -- "XADD alerts.triggered<br/>ZREM" --> redis
    redis -- "XREADGROUP alerts.triggered" --> notifier[Engine: Notifier]
    notifier -- "UPDATE ... WHERE status='active'<br/>INSERT notification" --> sql
    notifier -- "PUBLISH notifications:{user}" --> redis
    redis -. "pub/sub" .-> api
```

| Path | Component | Notes |
|---|---|---|
| Alert intake (R1) | `src/Api` | `Api__Mode=outbox` (default) or `naive` |
| Cache (R3) | `src/OutboxWorker` | Warm-up loads active alerts at start, then relays the outbox |
| Price intake (R2) | `src/Simulator` → stream `prices` | Random walk, `SIM_RATE` per second |
| Matching (R4) | `src/Engine/MatcherWorker.cs` | Stateless, consumer group; `Engine__Matcher=zset` (default) or `hash` |
| Delivery (R5) | `src/Engine/NotifierWorker.cs` | Table + pub/sub + WebSocket; `Notifier__Idempotent=true` (default) or `false` |

The naive and fixed versions of every hardening task live in the same code behind a switch, so
before/after numbers come from the same build.

## Run

Requires Docker, and the .NET 10 SDK for the load-test tool.

    cp .env.example .env
    docker compose --profile app up -d --build    # SQL Server, Redis, schema, all services
    ./loadtests/smoke.sh                          # end-to-end: create alert -> triggered -> notification
    docker compose logs -f engine                 # NOTIFY lines + engine/notifier metrics every 5 s

Try it by hand: `src/Api/Api.http`, or listen with any WebSocket client on `ws://localhost:8080/ws?user_id=7`.

## Hardening tasks

| Task | Reproduce (naive) | Fixed | Script |
|---|---|---|---|
| T1 Redis down | API writes SQL then Redis → 500, client retry → duplicate | Alert + outbox row in one transaction, worker relays to Redis with retry; `Idempotency-Key` dedupes retries | `./loadtests/t1-redis-outage.sh naive\|outbox` |
| T2 Hot symbol | Hash per symbol, every price scans every alert | Sorted set per symbol+direction, `ZRANGEBYSCORE` returns only crossed alerts, `ZREM` on trigger | `./loadtests/t2-hot-symbol.sh hash\|zset [seconds] [rate]` |
| T3 Duplicates | Unconditional update, every delivery notifies | `UPDATE ... WHERE id=@id AND status='active'`; notify only if 1 row changed | `./loadtests/t3-replay.sh false\|true` |

Other load-test commands: `dotnet run --project loadtests/LoadTests -- help`.

## Benchmarks

Fill in from `t2-hot-symbol.sh` output (100k alerts on AAPL, 50% of `rate` updates on AAPL).

| Test | Before (hash) | After (zset) |
|---|---|---|
| p99 price lag in engine, 100k alerts on one symbol | | |
| p99 delivery latency (price → notification sent) | | |
| Engine busy % | | |
| Comparisons / s | | |

| Acceptance test | Before | After |
|---|---|---|
| T1: alerts in SQL / Redis after outage + 3 retries | | |
| T3: notifications sent for 10 replays | | |

## Notes and limits

- Per-symbol ordering: one engine instance reads `prices` in order. With several engine instances the Redis
  consumer group spreads entries without regard to symbol, so cross-instance ordering is not guaranteed;
  the Kafka bonus (symbol as partition key) fixes this.
- Delivery is at least once up to the notifier's claim step (`sent_at` is set before sending), so a crash
  between claim and send drops that one notification rather than duplicating it.
- Both cache layouts (hash and sorted set) are written so the engine can be switched without reseeding;
  set `Cache__WriteHash=false` to keep only the sorted sets.
