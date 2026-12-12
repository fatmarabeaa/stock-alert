# Team contracts (change only by PR)

## API
POST /api/alerts, header `Idempotency-Key` (optional, max 100 chars; same key -> same alert, header `Idempotent-Replayed: true`)
{ "user_id": 7, "symbol": "AAPL", "target_price": 190, "direction": "above" }  -> 201
GET /api/alerts/{id}
GET /health   -> 200 / 503 with { status, mode, sql, redis }
WS  /ws?user_id=7   -> one JSON message per notification

## Redis
- Stream `prices`: symbol, price, ts (unix ms). Consumer group `engine`. Trim with MAXLEN ~1000000
- Stream `alerts.triggered`: alert_id, symbol, price, price_ts (unix ms). Consumer group `notifier`. At-least-once.
- Phase 1 (naive): Hash `alerts:hash:{symbol}`, field = alert_id, value = {"target_price":190,"direction":"above"}
- Phase 3: Sorted Set `alerts:{symbol}:above` / `:below`, member = alert_id, score = target_price
- Pub/Sub channel `notifications:{user_id}`: notification JSON (API WebSocket subscribes)
- `notif:sent:{alert_id}`: counter of notifications actually sent (T3 test)
- Hash `metrics:{engine|notifier}:{instance}`: last metrics window (load tests)

## SQL Server (deploy/schema.sql)
- alerts(id, user_id, symbol, target_price, direction, status, idempotency_key, created_at, triggered_at), index (symbol, status), unique filtered index (idempotency_key)
- outbox(id, alert_id, payload, created_at, processed_at), filtered index on unprocessed rows
- notifications(id, alert_id UNIQUE, user_id, price, price_ts_ms, created_at, sent_at, latency_ms)
