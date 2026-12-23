// Phase 1: how fast the API accepts jobs. Ramps the submission rate up and
// reports where latency or errors cross the thresholds.
//
//   k6 run loadtest/submit.js
//   k6 run -e MAX_RATE=2000 -e SLEEP_MS=50 loadtest/submit.js
import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const MAX_RATE = Number(__ENV.MAX_RATE || 1000);
const SLEEP_MS = Number(__ENV.SLEEP_MS || 0);
const STAGE = __ENV.STAGE || '1m';

export const options = {
  scenarios: {
    submit: {
      executor: 'ramping-arrival-rate',
      startRate: 50,
      timeUnit: '1s',
      preAllocatedVUs: 100,
      maxVUs: 1000,
      stages: [
        { target: Math.round(MAX_RATE * 0.2), duration: STAGE },
        { target: Math.round(MAX_RATE * 0.5), duration: STAGE },
        { target: MAX_RATE, duration: STAGE },
        { target: 0, duration: '20s' },
      ],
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
