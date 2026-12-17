#!/usr/bin/env bash
# Benchmark scenarios against the docker compose stack. Results go to results/.
#   1. queue vs one INSERT per request, same rate
#   2. capacity: the same load at growing rates, to find where p95 breaks
#   3. steady load with a worker restart in the middle: accepted == written?
#   4. ClickHouse down for the whole load, then back up: is everything delivered?
# Usage: ./scripts/bench.sh   (the stack must be up: docker compose up -d --build)
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results
chmod 777 results  # the k6 container runs as a non-root user

COMPOSE="docker compose"
CH_USER="${CLICKHOUSE_USER:-ingest}"
CH_PASSWORD="${CLICKHOUSE_PASSWORD:-change-me}"
STEADY_RATE="${STEADY_RATE:-1000}"
CAPACITY_RATES="${CAPACITY_RATES:-1000 2000 3000 4000 5000}"

ch() { $COMPOSE exec -T clickhouse clickhouse-client --user "$CH_USER" --password "$CH_PASSWORD" -q "$1"; }
xlen() { $COMPOSE exec -T redis redis-cli XLEN events:stream | tr -d '\r'; }
rows_for() { ch "SELECT count() FROM events.events WHERE startsWith(source, '$1_')"; }
inserts() {  # table
  ch "SYSTEM FLUSH LOGS" >/dev/null
  ch "SELECT count() FROM system.query_log WHERE type = 'QueryFinish'
      AND query_kind = 'Insert' AND has(tables, 'events.$1')"
}
accepted() { python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['accepted'])" "results/$1.json"; }

k6run() {  # name rate duration path tag [raw]
  local out=()
  [[ "${6:-}" == "raw" ]] && out=(--out "json=/results/$1.raw.json.gz")
  # --no-deps: otherwise `run` starts the k6 service's dependencies, and through
  # depends_on that would bring a stopped ClickHouse back up in the middle of a test.
  $COMPOSE run --rm --no-deps -e NAME="$1" -e RATE="$2" -e DURATION="$3" -e EVENTS_PATH="$4" -e TAG="$5" \
    k6 run --quiet "${out[@]}" /scripts/events.js
}

wait_api() {
  for _ in $(seq 1 120); do curl -sf localhost:8080/readyz >/dev/null && return 0; sleep 1; done
  return 1
}

wait_rows() {  # tag expected timeout_s -> seconds it took, or "timeout"
  local start=$SECONDS
  while (( SECONDS - start < $3 )); do
    [[ "$(rows_for "$1" 2>/dev/null || echo 0)" == "$2" ]] && { echo $(( SECONDS - start )); return 0; }
    sleep 1
  done
  echo "timeout"
}

echo "== waiting for the API"; wait_api

echo "== warm-up"
k6run warmup 500 10s /events warmup >/dev/null

echo "== 1. queue vs direct INSERT at ${STEADY_RATE} RPS"
before=$(inserts events); k6run queue "$STEADY_RATE" 30s /events queue
wait_rows queue "$(accepted queue)" 60 >/dev/null
queue_inserts=$(( $(inserts events) - before ))
before=$(inserts events_direct); k6run direct "$STEADY_RATE" 30s /events/direct direct
direct_inserts=$(( $(inserts events_direct) - before ))
direct_parts=$(ch "SELECT count() FROM system.parts WHERE database = 'events' AND table = 'events_direct' AND active")
echo "{\"direct_inserts\": $direct_inserts, \"queue_inserts\": $queue_inserts, \"direct_active_parts\": $direct_parts}" \
  > results/inserts.json
# Requests nginx already answered with 504 are still being processed by the API: drop them.
$COMPOSE restart api >/dev/null; wait_api
ch "TRUNCATE TABLE events.events_direct"

echo "== 2. capacity: ${CAPACITY_RATES} RPS"
for rate in $CAPACITY_RATES; do
  k6run "capacity-$rate" "$rate" 20s /events capacity
  sleep 5  # let the worker catch up between steps
done
$COMPOSE restart api >/dev/null; wait_api

echo "== 3. ${STEADY_RATE} RPS for 60 s, worker restarted at 30 s"
( sleep 30 && $COMPOSE restart -t 30 worker >/dev/null 2>&1 ) &
k6run restart "$STEADY_RATE" 60s /events restart raw
wait
drain=$(wait_rows restart "$(accepted restart)" 120)
echo "{\"accepted\": $(accepted restart), \"in_clickhouse\": $(rows_for restart), \"drained_after_s\": \"$drain\"}" \
  > results/restart-consistency.json

echo "== 4. ClickHouse down during ${STEADY_RATE} RPS"
echo "t,phase,stream_length,rows_in_clickhouse" > results/chaos-timeline.csv
$COMPOSE stop clickhouse >/dev/null
t0=$SECONDS
( while true; do
    echo "$(( SECONDS - t0 )),down,$(xlen),$(rows_for chaos 2>/dev/null || echo)" >> results/chaos-timeline.csv
    sleep 2
  done ) &
sampler=$!
k6run chaos "$STEADY_RATE" 30s /events chaos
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
  > results/chaos-consistency.json

echo "== done"
