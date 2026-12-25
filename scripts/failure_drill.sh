#!/usr/bin/env bash
# Breaks the running pipeline on purpose, then checks that nothing was lost or counted twice.
#   1. kills the streaming container while it is processing
#   2. stops PostgreSQL while events keep arriving
# Needs an empty pipeline: run "docker compose down --volumes" first. That deletes its data.
set -euo pipefail
cd "$(dirname "$0")/.."

MINUTES=${MINUTES:-60}
scenario=(--minutes "$MINUTES" --seed 7)

sql() { docker compose exec -T postgres psql -U txstream -d payments -tAc "$1"; }
ledger() { sql "SELECT count(*) FROM transactions" 2>/dev/null || echo "?"; }

wait_for() { # description, seconds, command
    local start=$SECONDS
    while ((SECONDS - start < $2)); do
        if eval "$3" >/dev/null 2>&1; then echo "   $1 (after $((SECONDS - start))s)"; return; fi
        sleep 1
    done
    echo "   TIMED OUT waiting for: $1"; docker compose logs --tail 30 stream; exit 1
}

echo "1. Starting the pipeline with small batches"
export MAX_OFFSETS_PER_TRIGGER=1500
docker compose up -d --wait kafka postgres
if [ "$(ledger)" != "0" ]; then echo "The database is not empty, stopping."; exit 1; fi
docker compose run --rm tools generate "${scenario[@]}"
docker compose up -d stream
wait_for "first events stored" 120 '[ "$(ledger)" -gt 0 ]'

echo "2. Killing the stream after $(ledger) events"
docker compose kill --signal KILL stream
sleep 2
docker compose up -d stream
before=$(ledger)
wait_for "stream is making progress again" 120 "[ \"\$(ledger)\" -gt $before ]"

echo "3. Stopping PostgreSQL for 20 seconds after $(ledger) events"
docker compose stop postgres
sleep 20
docker compose start postgres
wait_for "PostgreSQL is back" 60 '[ "$(ledger)" != "?" ]'

echo "4. Waiting for the stream to finish and comparing with the expected results"
wait_for "results match" 300 "docker compose run --rm tools verify ${scenario[*]}"
docker compose run --rm tools verify "${scenario[@]}"
echo "Container restarts: $(docker inspect -f '{{.RestartCount}}' "$(docker compose ps -q stream)")"
echo "Retried writes: $(docker compose logs stream | grep -c 'retrying in' || true)"
