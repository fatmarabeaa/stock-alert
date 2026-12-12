#!/usr/bin/env bash
# T2: 100k alerts on one symbol + thousands of price updates/s on it.
#   ./loadtests/t2-hot-symbol.sh hash [seconds] [rate]   -> naive full scan (engine falls behind)
#   ./loadtests/t2-hot-symbol.sh zset [seconds] [rate]   -> sorted-set range query
. "$(dirname "$0")/lib.sh"
MATCHER=${1:-zset}
DURATION=${2:-60}
RATE=${3:-2000}
SYMBOL=AAPL

banner "T2 matcher=$MATCHER duration=${DURATION}s rate=${RATE}/s (50% on $SYMBOL)"
docker compose stop simulator engine >/dev/null 2>&1 || true
rcli DEL prices >/dev/null                                   # fresh stream: no backlog from a previous run
for k in $(rcli --scan --pattern 'metrics:*' | tr -d '\r'); do rcli DEL "$k" >/dev/null; done

docker compose --profile app up -d api outbox-worker >/dev/null
wait_api
TOTAL=$(( $(rcli ZCARD "alerts:$SYMBOL:above" | tr -d '\r') + $(rcli ZCARD "alerts:$SYMBOL:below" | tr -d '\r') ))
if [ "$TOTAL" -lt 99000 ]; then
  echo "Seeding 99,000 far-away alerts on $SYMBOL"
  lt seed --symbol "$SYMBOL" --count 99000 --near 0
fi
echo "Seeding 1,000 reachable alerts (+/-30% of 100) so triggers keep happening during the run"
lt seed --symbol "$SYMBOL" --count 1000 --near 1000
wait_outbox_drained
echo "Alerts cached on $SYMBOL: $(( $(rcli ZCARD "alerts:$SYMBOL:above" | tr -d '\r') + $(rcli ZCARD "alerts:$SYMBOL:below" | tr -d '\r') ))"

START=$(now_ms)
ENGINE_MATCHER=$MATCHER SIM_HOT_SYMBOL=$SYMBOL SIM_RATE=$RATE docker compose --profile app up -d engine simulator >/dev/null
lt watch --seconds "$DURATION"
docker compose stop simulator >/dev/null

banner "Result matcher=$MATCHER"
lt report --since "$START"
