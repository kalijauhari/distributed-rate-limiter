import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = parseInt(__ENV.RATE || '2000', 10);

const allowed = new Counter('rl_allowed');
const limited = new Counter('rl_limited');

// Every request hits the SAME tenant and API key: one Redis key, maximum contention.
http.setResponseCallback(http.expectedStatuses(200, 429));

export const options = {
  scenarios: {
    hot_key: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: '2m',
      preAllocatedVUs: 200,
      maxVUs: 2000,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(99)<50'],
  },
};

export default function () {
  const res = http.get(`${BASE_URL}/api/hello`, {
    headers: { 'X-Tenant-Id': 'hot-tenant', 'X-API-Key': 'hot-user' },
  });
  check(res, { 'status is 200 or 429': (r) => r.status === 200 || r.status === 429 });
  if (res.status === 200) allowed.add(1);
  else if (res.status === 429) limited.add(1);
}
