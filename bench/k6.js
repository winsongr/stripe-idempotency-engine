/**
 * k6 load test - Stripe Idempotency Engine
 *
 * Scenarios:
 *   cache_hit        - 50 VUs hammering the same key (pure replay path, no handler)
 *   cache_miss       - 20 VUs each using a unique key (full handler execution)
 *   concurrent_dupe  - 30 VUs all hitting one key simultaneously (pub/sub wait path)
 *
 * Run:
 *   k6 run bench/k6.js
 *   k6 run --env BASE_URL=http://staging:8080 bench/k6.js
 *
 * Pass/fail thresholds:
 *   p(99) cache hit  < 5ms
 *   p(99) conflict   < 5ms
 *   error rate       < 1%
 */

import http from 'k6/http';
import { check } from 'k6';
import { Trend } from 'k6/metrics';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const hitLatency = new Trend('idem_hit_ms', true);
const missLatency = new Trend('idem_miss_ms', true);
const conflictLatency = new Trend('idem_conflict_ms', true);
const waitLatency = new Trend('idem_wait_ms', true);

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const HEADERS = { 'Content-Type': 'application/json' };
const BODY = JSON.stringify({ amount: 1000, currency: 'INR', to: 'acc_bench' });
const BODY_ALT = JSON.stringify({ amount: 9999, currency: 'INR', to: 'acc_other' });

export const options = {
  scenarios: {
    cache_hit: {
      executor: 'constant-vus',
      vus: 50,
      duration: '30s',
      env: { SCENARIO: 'hit' },
      tags: { scenario: 'cache_hit' },
      gracefulStop: '5s',
    },
    cache_miss: {
      executor: 'constant-vus',
      vus: 20,
      duration: '30s',
      startTime: '35s',
      env: { SCENARIO: 'miss' },
      tags: { scenario: 'cache_miss' },
      gracefulStop: '5s',
    },
    concurrent_dupe: {
      executor: 'constant-vus',
      vus: 30,
      duration: '30s',
      startTime: '70s',
      env: { SCENARIO: 'dupe' },
      tags: { scenario: 'concurrent_dupe' },
      gracefulStop: '5s',
    },
  },

  thresholds: {
    'idem_hit_ms{p(99)}': ['p(99)<5'],
    'idem_conflict_ms{p(99)}': ['p(99)<5'],
    http_req_failed: ['rate<0.01'],
  },
};

// Stable key for cache_hit and concurrent_dupe scenarios.
// Seeded once per VU init so all VUs share the same key.
let hitKey;
let dupeKey = 'k6-concurrent-dupe-key';

export function setup() {
  // Pre-warm the hit key so the first request is already cached.
  const warmKey = 'k6-hit-warm-key';
  http.post(
    `${BASE_URL}/v1/payments`,
    BODY,
    { headers: { ...HEADERS, 'Idempotency-Key': warmKey } },
  );
  return { warmKey };
}

export default function ({ warmKey }) {
  const scenario = __ENV.SCENARIO;

  if (scenario === 'hit') {
    const start = Date.now();
    const res = http.post(
      `${BASE_URL}/v1/payments`,
      BODY,
      { headers: { ...HEADERS, 'Idempotency-Key': warmKey } },
    );
    hitLatency.add(Date.now() - start);
    check(res, {
      'cache hit → 201': (r) => r.status === 201,
      'replayed header present': (r) => r.headers['X-Idempotency-Replayed'] === 'true',
    });
    return;
  }

  if (scenario === 'miss') {
    const key = uuidv4();
    const start = Date.now();
    const res = http.post(
      `${BASE_URL}/v1/payments`,
      BODY,
      { headers: { ...HEADERS, 'Idempotency-Key': key } },
    );
    missLatency.add(Date.now() - start);
    check(res, { 'cache miss → 201': (r) => r.status === 201 });

    // Immediately replay to verify idempotency then fire conflict.
    const res2 = http.post(
      `${BASE_URL}/v1/payments`,
      BODY,
      { headers: { ...HEADERS, 'Idempotency-Key': key } },
    );
    check(res2, { 'replay → 201': (r) => r.status === 201 });

    const startConflict = Date.now();
    const res3 = http.post(
      `${BASE_URL}/v1/payments`,
      BODY_ALT,
      { headers: { ...HEADERS, 'Idempotency-Key': key } },
    );
    conflictLatency.add(Date.now() - startConflict);
    check(res3, { 'conflict → 422': (r) => r.status === 422 });
    return;
  }

  if (scenario === 'dupe') {
    const start = Date.now();
    const res = http.post(
      `${BASE_URL}/v1/payments`,
      BODY,
      { headers: { ...HEADERS, 'Idempotency-Key': dupeKey } },
    );
    waitLatency.add(Date.now() - start);
    check(res, {
      'concurrent dupe → 201': (r) => r.status === 201,
      'body is non-empty': (r) => r.body.length > 0,
    });
  }
}
