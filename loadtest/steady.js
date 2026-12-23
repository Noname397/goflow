// Phase 3: steady load. Submits at a fixed rate; set RATE to about 70% of the
// drain rate measured in phase 2, then check results.sql for end-to-end latency.
//
//   k6 run -e RATE=100 -e DURATION=10m -e SLEEP_MS=50 loadtest/steady.js
import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || '5m';
const SLEEP_MS = Number(__ENV.SLEEP_MS || 0);

export const options = {
  scenarios: {
    steady: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 50,
      maxVUs: 500,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<100'],
  },
};

const body = JSON.stringify({ type: 'sleep', payload: { duration_ms: SLEEP_MS } });
const params = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const res = http.post(`${BASE_URL}/jobs`, body, params);
  check(res, { 'status is 201': (r) => r.status === 201 });
}
