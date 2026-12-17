// k6 load test for POST /events (or /events/direct).
//
//   RATE=5000 DURATION=60s NAME=queue-5000 k6 run loadtest/events.js
//
// constant-arrival-rate keeps the request rate fixed even when the server
// slows down (open model), so latency is not hidden by a slower client.
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://nginx';
const PATH = __ENV.EVENTS_PATH || '/events';
const RATE = parseInt(__ENV.RATE || '5000', 10);
const DURATION = __ENV.DURATION || '60s';
const NAME = __ENV.NAME || 'run';
const TAG = __ENV.TAG || 'bench'; // goes into `source`, so rows can be counted in ClickHouse
const SOURCES = parseInt(__ENV.SOURCES || '20', 10); // rate limit is per source

const accepted = new Counter('events_accepted');

export const options = {
  discardResponseBodies: true,
  systemTags: ['status', 'method', 'expected_response'],
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    ingest: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.min(RATE, 500),
      maxVUs: 3000,
    },
  },
};

function uuid4() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
  });
}

export default function () {
  const body = JSON.stringify({
    event_id: uuid4(),
    event_type: Math.random() < 0.8 ? 'view' : 'click',
    source: `${TAG}_${__VU % SOURCES}`,
    video_id: `video_${Math.floor(Math.random() * 1000)}`,
    watch_seconds: Math.floor(Math.random() * 600),
    rating: Math.random() < 0.3 ? 1 + Math.floor(Math.random() * 5) : null,
  });
  const res = http.post(`${BASE}${PATH}`, body, {
    headers: { 'Content-Type': 'application/json' },
  });
  const ok = res.status === 202 || res.status === 201;
  if (ok) accepted.add(1);
  check(res, { accepted: () => ok });
}

export function handleSummary(data) {
  const m = data.metrics;
  const d = m.http_req_duration.values;
  const out = {
    name: NAME,
    path: PATH,
    target_rps: RATE,
    duration: DURATION,
    requests: m.http_reqs.values.count,
    rps: Math.round(m.http_reqs.values.rate),
    failed_rate: m.http_req_failed.values.rate,
    accepted: m.events_accepted ? m.events_accepted.values.count : 0,
    dropped_iterations: m.dropped_iterations ? m.dropped_iterations.values.count : 0,
    p50_ms: d.med,
    p95_ms: d['p(95)'],
    p99_ms: d['p(99)'],
    max_ms: d.max,
  };
  return {
    stdout: JSON.stringify(out, null, 2) + '\n',
    [`/results/${NAME}.json`]: JSON.stringify(out, null, 2),
  };
}
