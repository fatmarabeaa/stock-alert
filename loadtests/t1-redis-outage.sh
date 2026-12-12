#!/usr/bin/env bash
# T1: Redis outage during alert creation.
#   ./loadtests/t1-redis-outage.sh naive    -> 500s, duplicate alerts in SQL, nothing in Redis
#   ./loadtests/t1-redis-outage.sh outbox   -> 201, one alert, appears in Redis once Redis is back
. "$(dirname "$0")/lib.sh"
MODE=${1:-outbox}

banner "T1 with API_MODE=$MODE"
API_MODE=$MODE docker compose --profile app up -d api outbox-worker >/dev/null
wait_api

RUN=$(date +%s)
SYMBOL="T1X$RUN"
BODY="{\"user_id\":$RUN,\"symbol\":\"$SYMBOL\",\"target_price\":190,\"direction\":\"above\"}"

echo "Stopping Redis"
docker compose stop redis >/dev/null

# The client retries 3 times with the same Idempotency-Key (it never saw a success, or lost the response).
for attempt in 1 2 3; do
  code=$(curl -s -o /tmp/t1-body.json -w '%{http_code}' --max-time 30 -X POST "$API_URL/api/alerts" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: t1-$RUN" -d "$BODY" || true)
  echo "attempt $attempt -> HTTP $code $(head -c 120 /tmp/t1-body.json 2>/dev/null)"
done

echo "Starting Redis"
docker compose start redis >/dev/null
sleep 8   # give the outbox worker time to reconnect and relay

ROWS=$(sql "SELECT COUNT(*) FROM alerts WHERE symbol = '$SYMBOL'")
CACHED=$(rcli ZCARD "alerts:$SYMBOL:above" | tr -d '\r')
echo
echo "alerts in SQL:   $ROWS"
echo "alerts in Redis: $CACHED"
if [ "$ROWS" = "1" ] && [ "$CACHED" = "1" ]; then echo "PASS: one alert, cached after Redis came back"; else echo "FAIL (expected 1 and 1)"; fi
