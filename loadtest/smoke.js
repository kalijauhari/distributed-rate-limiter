import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  vus: 1,
  duration: '30s',
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<100'],
  },
};

export default function () {
  const res = http.get(`${BASE_URL}/api/hello`, {
    headers: { 'X-Tenant-Id': 'smoke', 'X-API-Key': 'smoke-user' },
  });
  check(res, {
    'status is 200': (r) => r.status === 200,
    'has X-RateLimit-Limit': (r) => r.headers['X-Ratelimit-Limit'] !== undefined,
  });
  sleep(0.5);
}
