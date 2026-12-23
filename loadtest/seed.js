// Seed: submit a fixed number of jobs through the API as fast as possible, to
// build a backlog for the workers. It is not a load test of its own: it has no
// latency threshold, only a check that every submit succeeded.
//
//   k6 run -e JOBS=20000 -e SLEEP_MS=0 loadtest/seed.js
//
// Workers start on these jobs right away. To measure how fast they drain the
// backlog, read "sustained worker throughput" in results.sql, which uses only
// the seconds when workers were busy the whole time.
import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const JOBS = Number(__ENV.JOBS || 20000);
const SLEEP_MS = Number(__ENV.SLEEP_MS || 0);
const VUS = Number(__ENV.VUS || 50);

export const options = {
  scenarios: {
    seed: {
      executor: 'shared-iterations',
      vus: Math.min(VUS, JOBS),
      iterations: JOBS,
      maxDuration: '30m',
    },
  },
  thresholds: {
    http_req_failed: ['rate==0'],
  },
};

export function setup() {
  const res = http.get(`${BASE_URL}/health`);
  if (res.status !== 200) {
    throw new Error(`GoFlow is not reachable at ${BASE_URL} (status ${res.status})`);
  }
}

const body = JSON.stringify({ type: 'sleep', payload: { duration_ms: SLEEP_MS } });
const params = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const res = http.post(`${BASE_URL}/jobs`, body, params);
  check(res, { 'status is 201': (r) => r.status === 201 });
}
