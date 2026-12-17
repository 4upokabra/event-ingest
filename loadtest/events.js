// k6 load test for POST /events (or /events/direct).
//
//   RATE=5000 DURATION=60s NAME=queue-5000 k6 run loadtest/events.js
//
// constant-arrival-rate keeps the request rate fixed even when the server
// slows down (open model), so latency is not hidden by a slower client.
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://nginx';
const PATH = __ENV.EVENTS_PATH || '/events';
const RATE = parseInt(__ENV.RATE || '5000', 10);
const DURATION = __ENV.DURATION || '60s';
const NAME = __ENV.NAME || 'run';
const TAG = __ENV.TAG || 'bench'; // goes into `source`, so rows can be counted in ClickHouse
const SOURCES = parseInt(__ENV.SOURCES || '20', 10); // rate limit is per source

const accepted = new Counter('events_accepted');
const PARAMS = { headers: { 'Content-Type': 'application/json' } };
// Random per run, so two runs never produce the same event_id.
const RUN_ID = Math.floor(Math.random() * 0xffffffff).toString(16).padStart(8, '0');

export const options = {
  discardResponseBodies: true,
  systemTags: ['status'],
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

// The generator shares CPU with the service on one machine, so each request
// is built as cheaply as possible: a unique UUID from the global iteration
// number and a template string instead of JSON.stringify.
function eventId() {
  const n = exec.scenario.iterationInTest.toString(16).padStart(12, '0');
  return `${RUN_ID}-0000-4000-8000-${n}`;
}

export default function () {
  const rating = Math.random() < 0.3 ? `,"rating":${1 + ((Math.random() * 5) | 0)}` : '';
  const body =
    `{"event_id":"${eventId()}","event_type":"${Math.random() < 0.8 ? 'view' : 'click'}",` +
    `"source":"${TAG}_${__VU % SOURCES}","video_id":"video_${(Math.random() * 1000) | 0}",` +
    `"watch_seconds":${(Math.random() * 600) | 0}${rating}}`;
  const res = http.post(`${BASE}${PATH}`, body, PARAMS);
  if (res.status === 202 || res.status === 201) accepted.add(1);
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
