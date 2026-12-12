# Shared helpers for the acceptance scripts. Sourced, not run.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
[ -f .env ] || { echo "copy .env.example to .env first"; exit 1; }
set -a; . ./.env; set +a

API_URL=${API_URL:-http://localhost:8080}

lt()   { dotnet run --project loadtests/LoadTests -c Release -- "$@"; }
rcli() { docker compose exec -T redis redis-cli "$@"; }
sql()  { docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$MSSQL_SA_PASSWORD" \
           -d StockAlert -h -1 -W -Q "SET NOCOUNT ON; $1" | tr -d '\r' | sed '/^$/d'; }
now_ms() { date +%s%3N; }

wait_api() {
  for _ in $(seq 1 60); do curl -sf "$API_URL/health" >/dev/null && return 0; sleep 1; done
  echo "API did not become healthy"; exit 1
}

wait_outbox_drained() {
  for _ in $(seq 1 300); do
    [ "$(sql "SELECT COUNT(*) FROM outbox WHERE processed_at IS NULL")" = "0" ] && return 0; sleep 1
  done
  echo "outbox did not drain"; exit 1
}

banner() { printf '\n==== %s ====\n' "$*"; }
