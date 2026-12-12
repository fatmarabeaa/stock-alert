#!/usr/bin/env bash
# T3: the same trigger event delivered 10 times.
#   ./loadtests/t3-replay.sh false   -> naive notifier, user gets 10 notifications
#   ./loadtests/t3-replay.sh true    -> conditional update, user gets exactly 1
. "$(dirname "$0")/lib.sh"
IDEMPOTENT=${1:-true}

banner "T3 with NOTIFIER_IDEMPOTENT=$IDEMPOTENT"
NOTIFIER_IDEMPOTENT=$IDEMPOTENT docker compose --profile app up -d engine >/dev/null
sleep 5
lt replay --times 10 || true
