#!/usr/bin/env bash
# End-to-end at low load: create an alert that the next AAPL price will cross, wait for it to trigger.
. "$(dirname "$0")/lib.sh"

banner "Smoke test"
docker compose --profile app up -d >/dev/null
wait_api

RESP=$(curl -s -X POST "$API_URL/api/alerts" -H 'Content-Type: application/json' -H "Idempotency-Key: smoke-$(date +%s%N)" \
  -d '{"user_id":7,"symbol":"AAPL","target_price":1,"direction":"above"}')
echo "created: $RESP"
ID=$(echo "$RESP" | grep -o '"id":[0-9]*' | cut -d: -f2)

for _ in $(seq 1 30); do
  STATUS=$(curl -s "$API_URL/api/alerts/$ID" | grep -o '"status":"[a-z]*"' | cut -d'"' -f4)
  if [ "$STATUS" = "triggered" ]; then
    echo "PASS: alert $ID triggered"
    sql "SELECT 'notification latency_ms=' + CAST(latency_ms AS VARCHAR) FROM notifications WHERE alert_id = $ID"
    exit 0
  fi
  sleep 1
done
echo "FAIL: alert $ID not triggered after 30 s"; exit 1
