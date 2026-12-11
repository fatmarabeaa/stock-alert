# Team contracts (change only by PR)

## API
POST /api/alerts, header `Idempotency-Key`
{ "user_id": 7, "symbol": "AAPL", "target_price": 190, "direction": "above" }  -> 201
GET /health

## Redis
- Stream `prices`: symbol, price, ts (unix ms). Consumer group `engine`. Trim with MAXLEN ~1000000
- Phase 1 (naive): Hash `alerts:hash:{symbol}`, field = alert_id, value = {"target_price":190,"direction":"above"}
- Phase 3: Sorted Set `alerts:{symbol}:above` / `:below`, member = alert_id, score = target_price

## SQL Server
- alerts(id, user_id, symbol, target_price, direction, status, created_at, triggered_at), index (symbol, status)
- outbox(id, alert_id, payload, processed_at)
- notifications(id, alert_id UNIQUE, created_at, sent_at)
