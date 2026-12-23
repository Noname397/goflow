// Smoke test: one user for 30 seconds. Run it first to check that GoFlow is up,
// the API answers, and submitted jobs finish, before any heavier test.
//
//   k6 run loadtest/smoke.js
import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  vus: 1,
  duration: __ENV.DURATION || '30s',
  thresholds: {
    http_req_failed: ['rate==0'],
    http_req_duration: ['p(95)<200'],
    checks: ['rate==1'],
  },
};

const params = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const health = http.get(`${BASE_URL}/health`);
  check(health, { 'health is 200': (r) => r.status === 200 });

  const created = http.post(`${BASE_URL}/jobs`,
    JSON.stringify({ type: 'sleep', payload: { duration_ms: 0 } }), params);
  if (!check(created, { 'submit is 201': (r) => r.status === 201 })) {
    return;
  }
  const id = created.json('id');

  // Workers poll every 500 ms, so a job can wait that long before it starts.
  let status = '';
  for (let i = 0; i < 10 && status !== 'succeeded'; i++) {
    sleep(0.2);
    const res = http.get(`${BASE_URL}/jobs/${id}`, { tags: { name: 'GET /jobs/{id}' } });
    status = res.status === 200 ? res.json('status') : '';
  }
  check(status, { 'job succeeded within 2s': (s) => s === 'succeeded' });
}
