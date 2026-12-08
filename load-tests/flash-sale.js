// k6 load test: a ticket drop where everybody clicks at once.
//   k6 run -e API_KEY=<key> load-tests/flash-sale.js
//   k6 run -e API_KEY=<key> -e RATE=10000 -e DURATION=100s load-tests/flash-sale.js   (~1,000,000 requests)
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const KEY = __ENV.API_KEY;
const SHOW = __ENV.SHOW_ID || '1';

export const options = {
  scenarios: {
    ticket_drop: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 2000),       // requests per second
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 500,
      maxVUs: 5000,
    },
  },
  thresholds: {
    // 202 (queued), 409 (sold out), 503/429 (shed) are all correct, fast answers under load.
    http_req_duration: ['p(95)<500'],
  },
};

export default function () {
  if (Math.random() < 0.2) {
    const res = http.get(`${BASE}/api/shows/${SHOW}`);
    check(res, { 'show read': (r) => r.status === 200 });
    return;
  }

  const fan = `fan-${Math.floor(Math.random() * 1_000_000)}`;
  const res = http.post(
    `${BASE}/api/shows/${SHOW}/reservations`,
    JSON.stringify({ fanId: fan, seats: 1 + Math.floor(Math.random() * 2) }),
    {
      headers: {
        'Content-Type': 'application/json',
        'X-Api-Key': KEY,
        'Idempotency-Key': `${fan}-${__ITER}-${__VU}`,
      },
    },
  );
  check(res, { 'handled': (r) => [202, 409, 429, 503].includes(r.status) });
}
