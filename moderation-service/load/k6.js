import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { check } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const ids = new SharedArray('items', () => JSON.parse(open(__ENV.ITEMS_PATH || './items.json')));
const base = __ENV.BASE_URL || 'http://localhost:8000';
const rate = Number(__ENV.RATE || 80);
const available = new Rate('available');
const fast = new Rate('within_latency_slo');
const success = new Trend('successful_ms', true);

export const options = {
  scenarios: {
    predictions: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Math.ceil(rate * 0.5) + 10,
      maxVUs: rate * 2 + 20,
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    checks: ['rate>=0.995'],
    available: ['rate>=0.995'],
    within_latency_slo: ['rate>=0.99'],
    http_req_failed: ['rate<=0.005'],
    dropped_iterations: ['count==0'],
  },
};

export default function () {
  const item_id = ids[Math.floor(Math.random() * ids.length)];
  const res = http.post(base + '/simple_predict', JSON.stringify({ item_id }), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '10s',
  });
  check(res, { 'HTTP 200 and boolean': r => r.status === 200 && ['true', 'false'].includes(r.body) });
  available.add(res.status > 0 && res.status < 500);
  fast.add(res.status > 0 && res.timings.duration <= 350);
  if (res.status === 200) success.add(res.timings.duration);
}
