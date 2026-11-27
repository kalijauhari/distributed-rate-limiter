import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const USERS = parseInt(__ENV.USERS || '5000', 10);

const allowed = new Counter('rl_allowed');
const limited = new Counter('rl_limited');

// 429 is an expected, valid outcome of rate limiting and must not count as a failure.
http.setResponseCallback(http.expectedStatuses(200, 429));

export const options = {
  scenarios: {
    ramp: {
      executor: 'ramping-arrival-rate',
      startRate: 100,
      timeUnit: '1s',
      preAllocatedVUs: 500,
      maxVUs: 5000,
      stages: [
        { target: 2000, duration: '30s' },
        { target: 10000, duration: '1m' },
        { target: 10000, duration: '3m' },
        { target: 0, duration: '15s' },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(99)<50'],
    dropped_iterations: ['count<1000'],
  },
};

export default function () {
  const user = `user-${Math.floor(Math.random() * USERS)}`;
  const res = http.get(`${BASE_URL}/api/hello`, {
    headers: { 'X-Tenant-Id': 'default', 'X-API-Key': user },
  });
  check(res, { 'status is 200 or 429': (r) => r.status === 200 || r.status === 429 });
  if (res.status === 200) allowed.add(1);
  else if (res.status === 429) limited.add(1);
}
