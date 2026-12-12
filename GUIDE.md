# Stock Alert System — Developer Guide

This guide explains how the system works end to end, why each design choice was made, which
technologies are used and why, and how to run, try and test everything.

For the short version see [README.md](README.md). For the exact API / Redis / table formats see
[CONTRACTS.md](CONTRACTS.md).

---

## 1. The problem in one paragraph

A user says *"Notify me when AAPL reaches $190."* We must store that alert safely, watch a
continuous stream of prices (5,000 stocks, about one price per stock per second, up to 5,000
prices/s in total), and notify the user **less than 1 second** after the price crosses the
target, even with millions of alerts. The system must also survive three real failures:
Redis going down (T1), one symbol with a huge number of alerts (T2), and the same event being
delivered twice (T3).

---

## 2. Technologies and why we use them

| Technology | Used for | Why |
|---|---|---|
| **.NET 10 / C#** | All services (API, workers, engine, simulator, load-test tool) | One language and one build for every component; fast, good async I/O. The team chose it instead of the doc's Laravel/Node suggestion. |
| **ASP.NET Core Minimal API** | `src/Api` | Small HTTP + WebSocket service with very little boilerplate. |
| **.NET Worker Service (`BackgroundService`)** | OutboxWorker, Engine, Simulator | Long-running loops with built-in config, logging and graceful shutdown. |
| **SQL Server 2022** | Durable storage: `alerts`, `outbox`, `notifications` | Source of truth. Transactions make the outbox pattern and the idempotent update possible. (The doc says Postgres; the team chose SQL Server. Every idea maps 1:1.) |
| **Dapper** | SQL access | Thin and fast; we write the SQL ourselves, which matters because the key logic (conditional update, `READPAST` locking) *is* the SQL. |
| **Redis 7** | Alert cache, price stream, trigger stream, pub/sub, metrics | In-memory and very fast. One tool gives us Streams (ordered log with consumer groups), Sorted Sets (range lookup by price) and Pub/Sub (push to WebSockets). |
| **StackExchange.Redis** | .NET Redis client | Standard client; supports pipelining (`CreateBatch`), which lets us send thousands of commands in one round trip. |
| **Redis Streams + consumer groups** | `prices` and `alerts.triggered` | Ordered, durable-enough message log with acknowledgements (`XACK`) and redelivery of unacknowledged messages, which gives us at-least-once processing. |
| **Redis Sorted Sets** | Fast matching (T2 fix) | Members are sorted by a score. With score = target price, "which alerts did this price cross?" becomes one range query. |
| **WebSocket** | Live notification push to the user | The browser or app stays connected and receives a message the moment an alert fires. |
| **Docker Compose** | Local environment | Starts SQL Server, Redis, schema setup and all services with one command. |
| **xUnit** | Unit tests (`tests/Shared.Tests`) | Tests the pure logic (matching rules, encoding, percentiles). Runs in CI. |
| **GitHub Actions** | CI (`.github/workflows/ci.yml`) | Builds, runs the tests, and builds every Docker image on each PR. |
| **Mermaid** | Diagrams in this file and the README | Renders directly on GitHub. |

---

## 3. The components

```mermaid
flowchart LR
    client([Client]) -- "POST /api/alerts" --> api[Api]
    client <-. "WebSocket /ws" .-> api
    api -- "alert + outbox row<br/>(one transaction)" --> sql[(SQL Server)]
    sql -- "poll outbox" --> outbox[OutboxWorker]
    outbox -- "ZADD / HSET" --> redis[(Redis)]
    sim[Simulator] -- "XADD prices" --> redis
    redis -- "read prices" --> matcher[Engine: Matcher]
    matcher -- "ZRANGEBYSCORE / ZREM<br/>XADD alerts.triggered" --> redis
    redis -- "read alerts.triggered" --> notifier[Engine: Notifier]
    notifier -- "conditional UPDATE<br/>INSERT notification" --> sql
    notifier -- "PUBLISH" --> redis
    redis -. "pub/sub" .-> api
```

| Component | Folder | What it does |
|---|---|---|
| **Api** | `src/Api` | Accepts alerts, health check, WebSocket for notifications. |
| **OutboxWorker** | `src/OutboxWorker` | At startup loads all active alerts into Redis; then moves new alerts from the `outbox` table into Redis. |
| **Simulator** | `src/Simulator` | Generates fake prices (random walk) into the `prices` stream at a fixed rate. |
| **Engine – Matcher** | `src/Engine/MatcherWorker.cs` | Reads prices, finds alerts the price crossed, publishes trigger events, removes those alerts from the cache. |
| **Engine – Notifier** | `src/Engine/NotifierWorker.cs` | Reads trigger events, marks the alert triggered in SQL **exactly once**, sends the notification. |
| **Shared** | `src/Shared` | Redis key names, models, matching rules, cache writer, latency recorder, connection setup. |
| **LoadTests** | `loadtests/LoadTests` | CLI to seed data, load the API, replay events and print reports. |

The Matcher and Notifier run in the same container by default. Set `Engine__Roles=matcher` or
`Engine__Roles=notifier` to split them.

---

## 4. The flows step by step

### 4.1 Creating an alert (R1 + T1 fix)

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Api
    participant S as SQL Server
    participant W as OutboxWorker
    participant R as Redis
    C->>A: POST /api/alerts (Idempotency-Key: k1)
    A->>S: BEGIN TRAN
    A->>S: INSERT alerts (... idempotency_key = k1)
    A->>S: INSERT outbox (alert_id, payload)
    A->>S: COMMIT
    A-->>C: 201 Created {id: 42}
    loop every ~100 ms
        W->>S: SELECT TOP 500 FROM outbox WITH (UPDLOCK, READPAST) WHERE processed_at IS NULL
        W->>R: ZADD alerts:AAPL:above 190 42  (+ HSET for the naive layout)
        W->>S: UPDATE outbox SET processed_at = now; COMMIT
    end
```

1. The API validates the body (`user_id > 0`, symbol 1–16 letters/digits, `target_price > 0`,
   direction `above`/`below`).
2. In **one SQL transaction** it inserts the alert and an `outbox` row describing it.
3. It returns **201 immediately**. Redis is not involved, so a Redis outage cannot fail the request.
4. The OutboxWorker picks up unprocessed outbox rows, writes them to Redis, and marks them
   processed in the same transaction. If Redis is down, the write throws, the transaction rolls
   back, the rows stay unprocessed, and the worker retries with backoff (250 ms → 5 s).
5. If the client retries with the **same `Idempotency-Key`**, the unique index on
   `alerts.idempotency_key` rejects the second insert; the API catches that and returns the
   original alert (with header `Idempotent-Replayed: true`). No duplicate.

### 4.2 Price intake (R2)

1. The Simulator keeps one price per symbol (`AAPL, MSFT, …` then `S0010 … S4999`).
2. Every 10 ms it computes how many prices it owes to hit `SIM_RATE` per second, moves each chosen
   symbol one random-walk step (`price × (1 + 0.001 × gaussian)`), and writes them to the Redis
   Stream `prices` as `{symbol, price, ts}` in one pipelined batch.
3. The stream is capped at about 1,000,000 entries (`MAXLEN ~`) so memory stays bounded.
4. Optional **hot symbol** (`SIM_HOT_SYMBOL=AAPL`, `SIM_HOT_SHARE=0.5`): half of all updates go to
   one symbol. This is how T2 is reproduced.

### 4.3 Matching (R4 + T2 fix)

1. The Matcher reads up to 1,000 prices at a time from `prices` using consumer group `engine`.
2. For **each price** it asks Redis two questions in one pipelined round trip:
   - `ZRANGEBYSCORE alerts:AAPL:above -inf <price>` → all "above" alerts whose target ≤ price
   - `ZRANGEBYSCORE alerts:AAPL:below <price> +inf` → all "below" alerts whose target ≥ price
3. Every returned member **is** a triggered alert. Nothing else is compared.
4. For each match it `XADD`s a trigger event to `alerts.triggered`, then `ZREM`/`HDEL`s the alert
   from the cache so it doesn't fire again.
5. Only after all of that succeeds does it `XACK` the prices.

### 4.4 Notification (R5 + T3 fix)

```mermaid
sequenceDiagram
    participant R as Redis
    participant N as Notifier
    participant S as SQL Server
    participant A as Api (WebSocket)
    R->>N: trigger event (alert 42, price 190.2, ts)
    N->>S: UPDATE alerts SET status='triggered' WHERE id=42 AND status='active'
    alt 1 row changed (first delivery)
        N->>S: INSERT notifications (alert_id=42 ...)
        N->>S: UPDATE notifications SET sent_at=now WHERE alert_id=42 AND sent_at IS NULL
        N->>R: PUBLISH notifications:7 {...}
        R->>A: message
        A-->>A: send over WebSocket to user 7
    else 0 rows changed (duplicate)
        N-->>N: ignore
    end
    N->>R: XACK
```

Sending a notification means: a `NOTIFY user …` log line, a Redis `PUBLISH` to
`notifications:{user_id}` (the API forwards it to every WebSocket of that user), and an increment
of the counter `notif:sent:{alert_id}` (used by the T3 test to count real sends).

The latency we report is **price timestamp (from the simulator) → notification sent**, stored in
`notifications.latency_ms`.

---

## 5. Each logic approach explained

### 5.1 Transactional Outbox (T1)

**Problem.** The naive API (`API_MODE=naive`) writes to SQL, then to Redis. These are two separate
systems and cannot share one transaction. If Redis is down, the SQL insert has already committed
but the request fails with 500. The client retries and creates a **duplicate alert**, and the
first alert never reaches Redis, so it never fires.

**Fix.** Only write to SQL in the request: the alert **and** a "please put this in Redis" message
(the outbox row) in the same transaction. Either both exist or neither does. A background worker
delivers the message to Redis later and keeps retrying until it succeeds.

**Why it is safe to retry.** Writing the same alert to Redis twice is harmless: `ZADD` / `HSET`
on the same member just overwrite it. So "write to Redis, then mark processed" can crash in the
middle and be replayed without damage.

**`UPDLOCK, READPAST` = SQL Server's `FOR UPDATE SKIP LOCKED`.** `UPDLOCK` locks the rows this
worker takes; `READPAST` makes other workers skip locked rows instead of waiting. You can run
several outbox workers and they will never process the same row at the same time.

### 5.2 Idempotency-Key on the API

A client that times out does not know whether its request succeeded, so it retries. A unique
(filtered) index on `alerts.idempotency_key` guarantees one alert per key even if two retries
arrive at the same moment. The API catches the unique violation (SQL error 2601/2627) and returns
the existing alert. In naive mode the key is ignored on purpose so the duplicate can be shown.

### 5.3 Cache warm-up (R3)

Redis is a cache; SQL is the truth. When the OutboxWorker starts it pages through all
`status = 'active'` alerts (10,000 per page, by `id`) and writes them into Redis. This rebuilds the
cache after Redis loses data, and fixes anything the outbox missed. A triggered alert that
warm-up re-adds is harmless: the Notifier's conditional update ignores it (5.6).

### 5.4 Hash scan vs Sorted Set (T2)

**Naive (`ENGINE_MATCHER=hash`).** One Redis Hash per symbol (`alerts:hash:AAPL`) holds every
alert. For each price the engine loads the whole hash (`HGETALL`) and compares each alert. With
100,000 alerts on AAPL and ~1,000 AAPL prices per second that is 100,000,000 comparisons per
second; the engine cannot keep up, its queue grows, and latency climbs to many seconds.

**Fix (`ENGINE_MATCHER=zset`).** One Sorted Set per symbol **and direction**, score = target price.
Because the set is sorted, Redis can jump straight to the range of alerts that the price crossed
(`O(log N + M)`, where M is the number of matches, usually 0–2). The 99,990 alerts that are far
away are never touched.

| | Lookup per price | Work with 100k alerts, 0 matches |
|---|---|---|
| Hash | read and compare all N | 100,000 comparisons |
| Sorted set | `ZRANGEBYSCORE` | about 17 steps (log₂ 100,000), 0 results |

**Why two sets per symbol.** "Above" alerts fire when price ≥ target (range `-inf..price`);
"below" alerts fire when price ≤ target (range `price..+inf`). Each direction needs its own
ordering, so each gets its own set.

Both layouts are written by default so you can switch the engine between them without reseeding.
The unit test `ZsetRange_matches_Crosses_for_every_target` proves the range query returns exactly
what the full scan would.

### 5.5 Streams, consumer groups and at-least-once

- A **consumer group** lets several engine instances share one stream; each entry goes to one
  consumer.
- An entry stays **pending** until the consumer `XACK`s it. We ack **only after** the work is done.
- If processing fails, the consumer re-reads its own pending entries (`position = "0"`) and retries.
- If an instance dies, its pending entries are taken over by another instance after 30 s
  (`XAUTOCLAIM`).
- On startup a consumer first drains its own pending entries, then reads new ones (`">"`).

This guarantees no message is lost, but a message **can be processed twice** (crash after doing
the work, before the ack). That is "at least once", and it is why we need 5.6.

The code is in `src/Engine/StreamConsumer.cs` and is shared by the Matcher and the Notifier.

### 5.6 Idempotent processing (T3)

**Problem.** With at-least-once delivery the same trigger can arrive twice. The naive notifier
(`NOTIFIER_IDEMPOTENT=false`) runs `UPDATE alerts SET status='triggered' WHERE id = @id` and sends
every time, so the user gets duplicates.

**Fix.** Make the state change conditional:

```sql
UPDATE alerts SET status = 'triggered', triggered_at = SYSUTCDATETIME()
WHERE id = @id AND status = 'active';
```

Only the first delivery finds the alert `active` and changes 1 row. Every duplicate changes 0 rows
and is ignored. SQL Server's row lock makes this correct even if two notifiers handle the same
event at the same moment.

Two extra safety nets:

- `notifications.alert_id` is `UNIQUE`, so a second notification row cannot exist.
- The "claim" step `UPDATE notifications SET sent_at = now WHERE alert_id = @id AND sent_at IS NULL`
  decides who sends. If the notifier crashed after marking the alert triggered but before sending,
  the redelivered event still finds `sent_at IS NULL` and sends it, exactly once.

Everything (conditional update, insert, claim) is one SQL round trip in
`NotifierWorker.IdempotentSql`.

### 5.7 Publish before remove

The Matcher first publishes the trigger event, then removes the alert from the cache. If it
crashes between the two, the alert is still cached, fires again, and the duplicate is dropped by
5.6. The opposite order could lose the alert forever.

### 5.8 Pipelining

Redis is fast, but a network round trip costs ~0.1–1 ms. The Simulator, Matcher and
OutboxWorker put many commands into one `CreateBatch()` and send them together. For a batch of
1,000 prices the Matcher needs one round trip for 2,000 range queries, not 2,000 round trips.

### 5.9 Measuring: lag, latency, busy %

- **Price lag** (Matcher): `now − price.ts` when the price has been fully processed. If the engine
  is falling behind, this number grows. It's the "18 seconds" symptom from the doc.
- **Delivery latency** (Notifier): `now − price.ts` when the notification is sent. Saved in
  `notifications.latency_ms`. Requirement: < 1 s.
- **Busy %**: time spent processing batches ÷ wall time, per 5 s window. ~100% means the engine
  is saturated.
- **Comparisons/s**: number of alerts examined per second (hash: all alerts per price; zset: only
  matches).

Percentiles (p50/p95/p99) come from `LatencyRecorder`, which keeps raw samples per window (reservoir
sampling above 200k samples). Every 5 s the engine logs these and writes them to the Redis hash
`metrics:engine:{instance}` / `metrics:notifier:{instance}`, which the load-test tool reads.

---

## 6. Data model

**SQL Server** (created by `deploy/schema.sql`, run automatically by the `db-init` container):

| Table | Columns | Notes |
|---|---|---|
| `alerts` | id, user_id, symbol, target_price, direction, status, idempotency_key, created_at, triggered_at | Index `(symbol, status)`; unique filtered index on `idempotency_key` |
| `outbox` | id, alert_id, payload, created_at, processed_at | Filtered index on rows where `processed_at IS NULL` |
| `notifications` | id, alert_id (UNIQUE), user_id, price, price_ts_ms, created_at, sent_at, latency_ms | One row per triggered alert |

**Redis**:

| Key | Type | Content |
|---|---|---|
| `prices` | Stream | `symbol, price, ts`; group `engine` |
| `alerts.triggered` | Stream | `alert_id, symbol, price, price_ts`; group `notifier` |
| `alerts:{symbol}:above` / `:below` | Sorted Set | member = alert id, score = target price |
| `alerts:hash:{symbol}` | Hash | field = alert id, value = `{"target_price":190,"direction":"above"}` (naive) |
| `notifications:{user_id}` | Pub/Sub channel | notification JSON |
| `notif:sent:{alert_id}` | String counter | how many times we really sent (T3) |
| `metrics:{engine\|notifier}:{instance}` | Hash | last 5 s of metrics |

---

## 7. How to run and try it

### 7.1 Prerequisites

- **Docker Desktop** (with Compose v2)
- **.NET 10 SDK** (only for the load-test tool and running the tests outside Docker)
- **Git Bash** on Windows to run the `.sh` scripts (or WSL / macOS / Linux terminal)
- Optional: `curl`, a WebSocket client such as `npx wscat`

### 7.2 Start everything

```bash
cd stock-alert
cp .env.example .env          # set a strong MSSQL_SA_PASSWORD if you like
docker compose --profile app up -d --build
docker compose ps             # all services "running"; db-init "exited (0)"
```

The first start takes a minute or two (SQL Server boot + image builds). `db-init` creates the
database and tables, then exits.

### 7.3 Check health

```bash
curl http://localhost:8080/health
# {"status":"ok","mode":"outbox","sql":"ok","redis":"ok"}
```

### 7.4 Watch the system work

```bash
docker compose logs -f simulator   # "Published 2000/s ..."
docker compose logs -f engine      # metrics every 5 s, NOTIFY lines when alerts fire
```

### 7.5 Create an alert and get notified

Open a WebSocket for user 7 in one terminal:

```bash
npx wscat -c "ws://localhost:8080/ws?user_id=7"
```

(or in a browser console: `new WebSocket("ws://localhost:8080/ws?user_id=7").onmessage = e => console.log(e.data)`)

In another terminal create an alert that will fire on the next AAPL price (target 1, above):

```bash
curl -i -X POST http://localhost:8080/api/alerts \
  -H "Content-Type: application/json" -H "Idempotency-Key: try-1" \
  -d '{"user_id":7,"symbol":"AAPL","target_price":1,"direction":"above"}'
```

Within a few seconds (AAPL gets a new price about every 2.5 s at 2,000 prices/s across 5,000
symbols) the WebSocket prints something like:

```json
{"alert_id":1,"user_id":7,"symbol":"AAPL","direction":"above","target_price":1.0000,"price":104.21,"latency_ms":6}
```

Check the alert:

```bash
curl http://localhost:8080/api/alerts/1      # "status":"triggered"
```

Send the same request again with `Idempotency-Key: try-1`: you get the same alert back
(`Idempotent-Replayed: true`), not a new one.

You can also use [src/Api/Api.http](src/Api/Api.http) from VS Code (REST Client extension) or
Visual Studio.

### 7.6 Look inside the stores

```bash
# Redis
docker compose exec redis redis-cli ZRANGE alerts:AAPL:above 0 -1 WITHSCORES
docker compose exec redis redis-cli XLEN prices
docker compose exec redis redis-cli HGETALL metrics:engine:<container-id>

# SQL Server
docker compose exec sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa \
  -P "$MSSQL_SA_PASSWORD" -d StockAlert \
  -Q "SELECT TOP 10 * FROM alerts ORDER BY id DESC; SELECT TOP 10 * FROM notifications ORDER BY id DESC"
```

(Or connect SSMS / Azure Data Studio to `localhost,1433`, user `sa`.)

---

## 8. How to test

All scripts run from the repo root, need the stack running (`docker compose --profile app up -d --build`)
and read `.env`. On Windows run them in Git Bash.

### 8.1 Unit tests

```bash
dotnet test
```

Tests matching rules, sorted-set range correctness, stream encoding, outbox payload format and
percentile maths. Same command CI runs.

### 8.2 Smoke test (end to end at low load)

```bash
./loadtests/smoke.sh
```

Creates an AAPL alert that the next price crosses and waits until its status is `triggered`.
Expected: `PASS: alert N triggered` plus its `latency_ms`.

### 8.3 T1: Redis outage

```bash
./loadtests/t1-redis-outage.sh naive     # the failure
./loadtests/t1-redis-outage.sh outbox    # the fix
```

What it does: stops Redis → sends the same create request 3 times (client retries, same
Idempotency-Key) → starts Redis → waits 8 s → counts the alert in SQL and in Redis.

| Mode | Expected HTTP codes | Alerts in SQL | Alerts in Redis |
|---|---|---|---|
| naive | 500, 500, 500 (after ~5 s timeouts) | 3 (duplicates) | 0 |
| outbox | 201, 201, 201 (2nd and 3rd are replays) | 1 | 1 → **PASS** |

### 8.4 T2: Hot symbol load test

```bash
./loadtests/t2-hot-symbol.sh hash 60 2000    # the failure: matcher, seconds, prices/s
./loadtests/t2-hot-symbol.sh zset 60 2000    # the fix
```

What it does: stops engine and simulator, deletes the old `prices` stream, seeds 99,000
far-away alerts on AAPL (once) plus 1,000 reachable alerts (each run), waits until the outbox is
drained into Redis, then starts the engine in the chosen mode and the simulator with 50% of
prices on AAPL. It prints engine metrics every 5 s and a final latency report.

What to look for:

| Metric | hash (expected) | zset (expected) |
|---|---|---|
| `busy_pct` | ~100 | well below 100 |
| `comparisons_per_s` | millions | tens (only real matches) |
| `lag_p99_ms` | grows every window (seconds → tens of seconds) | stays in the tens of ms |
| Delivery latency p99 (report) | seconds | tens of ms |

Try a higher rate (`5000`) for the target load. Copy the numbers into the README benchmark table.

### 8.5 T3: Duplicate events

```bash
./loadtests/t3-replay.sh false   # the failure
./loadtests/t3-replay.sh true    # the fix
```

What it does: creates one active alert, publishes the **same** trigger event 10 times to
`alerts.triggered`, waits for the notifier, and reads `notif:sent:{alert_id}`.

| Mode | Expected |
|---|---|
| false | `notifications sent: 10` → FAIL (that's the bug) |
| true | `notifications sent: 1` → **PASS (exactly once)** |

### 8.6 Load-test tool commands

```bash
dotnet run --project loadtests/LoadTests -- help
```

| Command | Purpose |
|---|---|
| `seed --symbol AAPL --count 100000 --near 1000 --price 100 --spread 0.3` | Bulk insert alerts + outbox rows |
| `post --url http://localhost:8080 --count 5000 --concurrency 64` | API throughput and latency |
| `replay --times 10` | T3 replay test |
| `watch --seconds 60` | Print engine/notifier metrics every 5 s |
| `report --since <unix-ms>` | Delivery latency percentiles + histogram |

Outside Docker it connects to `localhost:1433` / `localhost:6379` using `MSSQL_SA_PASSWORD`, or to
`ConnectionStrings__Sql` / `ConnectionStrings__Redis` if set.

### 8.7 Bonus experiments

- **Scale the engine:** `docker compose --profile app up -d --scale engine=2`. Both instances share
  the work through the consumer group.
- **Kill an engine:** `docker compose kill engine` while prices flow, then start it again; its
  unacknowledged messages are re-processed and no alert fires twice.
- **Redis restart with data loss:** `docker compose exec redis redis-cli FLUSHALL`, then
  `docker compose restart outbox-worker`; warm-up reloads all active alerts.

---

## 9. Configuration reference

Set in `.env` (picked up by docker compose) or as environment variables.

| Variable | Default | Meaning |
|---|---|---|
| `MSSQL_SA_PASSWORD` | – | SQL Server `sa` password (required) |
| `API_MODE` | `outbox` | `naive` = SQL then Redis in the request; `outbox` = transactional outbox |
| `ENGINE_MATCHER` | `zset` | `hash` = full scan; `zset` = sorted-set range |
| `NOTIFIER_IDEMPOTENT` | `true` | `false` = unconditional update (duplicates) |
| `SIM_RATE` | `2000` | Prices per second in total |
| `SIM_SYMBOLS` | `5000` | Number of symbols |
| `SIM_HOT_SYMBOL` | empty | Symbol that gets `SIM_HOT_SHARE` of all updates |
| `SIM_HOT_SHARE` | `0.5` | Share of updates for the hot symbol |

Extra settings (environment variable form, `__` = section separator):

| Setting | Default | Meaning |
|---|---|---|
| `Engine__Roles` | `matcher,notifier` | Which workers run in the engine container |
| `Engine__BatchSize` | `1000` | Prices read per batch |
| `Engine__ClaimIdleMs` | `30000` | Take over pending messages from dead consumers after this idle time |
| `Engine__ReportSeconds` | `5` | Metrics interval |
| `Outbox__BatchSize` | `500` | Outbox rows per transaction |
| `Cache__WriteHash` / `Cache__WriteZset` | `true` / `true` | Which cache layouts to write |
| `Simulator__Volatility` | `0.001` | Random-walk step size |

---

## 10. Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| `db-init` exits with an error | SQL Server not ready or wrong password; `docker compose logs sqlserver db-init`. The password must meet SQL Server complexity rules. |
| `/health` shows `"sql": "SqlException..."` | SQL Server still starting; wait and retry. |
| Smoke test never triggers | Is the simulator running? `docker compose logs simulator`. Is the engine consuming? `docker compose logs engine`. |
| Scripts fail with `\r: command not found` | Files were checked out with CRLF. `.gitattributes` forces LF; re-checkout (`git rm --cached -r . && git reset --hard`) or run `dos2unix loadtests/*.sh`. |
| `dotnet run` in scripts can't connect | Ports 1433/6379 must be free on the host; check `docker compose ps`. |
| Engine log shows `NOGROUP` once | Stream was deleted (T2 script does this); the consumer recreates the group automatically. |

---

## 11. Known limits

- **Ordering across engine instances.** One engine instance processes a symbol's prices in order.
  With several instances, Redis Streams spreads entries without regard to symbol, so two
  instances may handle prices of the same symbol at the same time. Correctness still holds
  (alerts fire once thanks to 5.6), but strict per-symbol ordering needs Kafka partitioning by
  symbol (bonus phase).
- **Delivery after claim.** `sent_at` is set just before sending. A crash in that tiny window
  drops one notification rather than sending it twice. A delivery-retry table would close the gap.
- **Notification channel is a mock.** Delivery is log + pub/sub + WebSocket; real push/SMS/email
  would plug into `NotifierWorker.SendAsync`.
- **Kafka bonus not yet implemented.** Planned: `prices` topic with 12 partitions keyed by symbol,
  `alerts.triggered` and `alerts.created` topics, dead-letter topic `alerts.dlq`, consumer-lag
  monitoring.
