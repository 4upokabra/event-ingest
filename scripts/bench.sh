#!/usr/bin/env bash
# Benchmark scenarios against the docker compose stack. Results go to results/.
#   1. direct vs queue: one INSERT per request against the Redis queue, same rate
#   2. queue at 5000 RPS for 60 s, with a worker restart in the middle
#   3. ClickHouse down for the whole load, then back up: are all events delivered?
# Usage: ./scripts/bench.sh   (the stack must be up: docker compose up -d --build)
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results
chmod 777 results  # the k6 container runs as a non-root user

COMPOSE="docker compose"
CH_USER="${CLICKHOUSE_USER:-ingest}"
CH_PASSWORD="${CLICKHOUSE_PASSWORD:-change-me}"
DIRECT_RATE="${DIRECT_RATE:-2000}"
LOAD_RATE="${LOAD_RATE:-5000}"

ch() { $COMPOSE exec -T clickhouse clickhouse-client --user "$CH_USER" --password "$CH_PASSWORD" -q "$1"; }
xlen() { $COMPOSE exec -T redis redis-cli XLEN events:stream | tr -d '\r'; }
rows_for() { ch "SELECT count() FROM events.events WHERE startsWith(source, '$1_')"; }
inserts() {  # table
  ch "SYSTEM FLUSH LOGS" >/dev/null
  ch "SELECT count() FROM system.query_log WHERE type = 'QueryFinish'
      AND query_kind = 'Insert' AND has(tables, 'events.$1')"
}
accepted() { python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['accepted'])" "results/$1.json"; }

k6run() {  # name rate duration path tag
  $COMPOSE run --rm -e NAME="$1" -e RATE="$2" -e DURATION="$3" -e EVENTS_PATH="$4" -e TAG="$5" \
    k6 run --quiet --out "json=/results/$1.raw.json.gz" /scripts/events.js
}

wait_drained() {  # tag expected timeout_s -> prints seconds it took
  local start=$SECONDS
  while (( SECONDS - start < $3 )); do
    if [[ "$(rows_for "$1" 2>/dev/null || echo 0)" == "$2" ]]; then
      echo $(( SECONDS - start )); return 0
    fi
    sleep 1
  done
  echo "timeout"; return 1
}

echo "== waiting for the API"
for _ in $(seq 1 120); do curl -sf localhost:8080/readyz >/dev/null && break; sleep 1; done

echo "== warm-up"
k6run warmup 500 10s /events warmup >/dev/null

echo "== 1. queue vs direct INSERT at ${DIRECT_RATE} RPS"
before=$(inserts events); k6run queue "$DIRECT_RATE" 30s /events queue
wait_drained queue "$(accepted queue)" 60 >/dev/null
queue_inserts=$(( $(inserts events) - before ))
before=$(inserts events_direct); k6run direct "$DIRECT_RATE" 30s /events/direct direct
direct_inserts=$(( $(inserts events_direct) - before ))
direct_parts=$(ch "SELECT count() FROM system.parts WHERE database = 'events' AND table = 'events_direct' AND active")
echo "{\"direct_inserts\": $direct_inserts, \"queue_inserts\": $queue_inserts, \"direct_active_parts\": $direct_parts}" \
  > results/inserts.json
# Requests that nginx already timed out are still being processed by the API: drop them.
$COMPOSE restart api >/dev/null
for _ in $(seq 1 60); do curl -sf localhost:8080/readyz >/dev/null && break; sleep 1; done

echo "== 2. queue at ${LOAD_RATE} RPS, worker restarted at 30 s"
( sleep 30 && $COMPOSE restart -t 30 worker >/dev/null 2>&1 ) &
k6run load "$LOAD_RATE" 60s /events load
wait
load_drain=$(wait_drained load "$(accepted load)" 120)
echo "{\"accepted\": $(accepted load), \"in_clickhouse\": $(rows_for load), \"drain_seconds_after_load\": \"$load_drain\"}" \
  > results/load-consistency.json

echo "== 3. ClickHouse down during load"
echo "t,phase,stream_length,rows_in_clickhouse" > results/chaos-timeline.csv
$COMPOSE stop clickhouse >/dev/null
t0=$SECONDS
( while true; do
    echo "$(( SECONDS - t0 )),down,$(xlen),$(rows_for chaos 2>/dev/null || echo)" >> results/chaos-timeline.csv
    sleep 2
  done ) &
sampler=$!
k6run chaos 1000 30s /events chaos
sleep 10
kill $sampler; wait $sampler 2>/dev/null || true
$COMPOSE start clickhouse >/dev/null
up_at=$(( SECONDS - t0 ))
expected=$(accepted chaos)
recovered="timeout"
while (( SECONDS - t0 < up_at + 180 )); do
  n=$(rows_for chaos 2>/dev/null || echo)
  echo "$(( SECONDS - t0 )),up,$(xlen),$n" >> results/chaos-timeline.csv
  if [[ "$n" == "$expected" ]]; then recovered=$(( SECONDS - t0 - up_at )); break; fi
  sleep 2
done
echo "{\"accepted\": $expected, \"in_clickhouse\": $(rows_for chaos), \"clickhouse_up_at_s\": $up_at, \"recovered_after_s\": \"$recovered\"}" \
  > results/chaos.json

echo "== done"; cat results/*.json | grep -v '^\s*$' || true
