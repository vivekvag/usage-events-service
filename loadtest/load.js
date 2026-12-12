// Mixed write and read load at fixed arrival rates, so latency is measured under a known
// load (an open model: slow responses do not slow the senders down).
// Env: BASE_URL, DURATION, WRITE_RPS (batches/s), BATCH (events per batch), READ_RPS, TENANTS.
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const stored = new Counter('events_stored');

const BASE = __ENV.BASE_URL || 'http://localhost:8000';
const DURATION = __ENV.DURATION || '60s';
const WRITE_RPS = Number(__ENV.WRITE_RPS || 200);
const BATCH = Number(__ENV.BATCH || 100);
const READ_RPS = Number(__ENV.READ_RPS || 300);
const TENANTS = Number(__ENV.TENANTS || 1000);

const rate = (r) => ({
  executor: 'constant-arrival-rate', rate: r, timeUnit: '1s', duration: DURATION,
  preAllocatedVUs: Math.max(20, r), maxVUs: Math.max(200, r * 4),
});

// name: [requests/s, exec function, p99 target in ms]. A rate of 0 drops the scenario,
// so WRITE_RPS=0 gives a reads-only run and READ_RPS=0 a writes-only one.
const plan = {
  ingest: [WRITE_RPS, 'ingest', 500],
  usage_30d_by_day: [Math.ceil(READ_RPS * 0.5), 'usageByDay', 200],
  usage_24h_by_hour: [Math.ceil(READ_RPS * 0.3), 'usageByHour', 200],
  events_page: [Math.ceil(READ_RPS * 0.2), 'eventsPage', 200],
};
const active = Object.entries(plan).filter(([, [r]]) => r > 0);
const scenarios = Object.fromEntries(active.map(([s, [r, exec]]) => [s, { ...rate(r), exec }]));

export const options = {
  scenarios,
  thresholds: {
    http_req_failed: ['rate<0.001'],
    ...Object.fromEntries(active.map(([s, [, , p99]]) => [`http_req_duration{scenario:${s}}`, [`p(99)<${p99}`]])),
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
};

// Same skew as the seed: tenant 1 is the largest.
const tenant = () => 1 + Math.floor(TENANTS * Math.random() ** 4);
const auth = (t) => ({ headers: { authorization: `Bearer sk_test_${t}`, 'content-type': 'application/json' } });
const METRICS = ['api_requests', 'api_requests', 'api_requests', 'compute_ms', 'egress_bytes', 'emails_sent'];

export function ingest() {
  const now = Date.now();
  const events = [];
  for (let i = 0; i < BATCH; i++) {
    events.push({
      id: crypto.randomUUID(),
      metric: METRICS[i % METRICS.length],
      quantity: 1 + Math.floor(Math.random() * 100),
      timestamp: new Date(now - Math.floor(Math.random() * 600_000)).toISOString(), // last 10 min
    });
  }
  const r = http.post(`${BASE}/v1/events`, JSON.stringify({ events }), auth(tenant()));
  if (check(r, { 'ingest 200': (x) => x.status === 200 })) stored.add(r.json('inserted'));
}

export function usageByDay() {
  const r = http.get(`${BASE}/v1/usage?granularity=day`, auth(tenant()));
  check(r, { 'usage 200': (x) => x.status === 200 });
}

export function usageByHour() {
  const start = new Date(Date.now() - 86_400_000).toISOString();
  const r = http.get(`${BASE}/v1/usage?granularity=hour&start=${encodeURIComponent(start)}`, auth(tenant()));
  check(r, { 'usage 200': (x) => x.status === 200 });
}

export function eventsPage() {
  const r = http.get(`${BASE}/v1/events?limit=100`, auth(tenant()));
  check(r, { 'events 200': (x) => x.status === 200 });
}

// One line per scenario: requests/s and latency percentiles in ms.
export function handleSummary(data) {
  const secs = data.state.testRunDurationMs / 1000;
  const rows = Object.keys(scenarios).map((s) => {
    const m = data.metrics[`http_req_duration{scenario:${s}}`].values;
    return `${s.padEnd(18)} p50 ${m.med.toFixed(1).padStart(7)}  p95 ${m['p(95)'].toFixed(1).padStart(7)}  p99 ${m['p(99)'].toFixed(1).padStart(7)}  max ${m.max.toFixed(1).padStart(7)}`;
  });
  const reqs = data.metrics.http_reqs.values;
  const failed = data.metrics.http_req_failed.values.rate;
  const ok = Object.values(data.metrics).every((m) => !m.thresholds || Object.values(m.thresholds).every((t) => t.ok));
  const text = [
    `duration ${secs.toFixed(0)}s, ${reqs.count} requests (${reqs.rate.toFixed(0)}/s), failed ${(failed * 100).toFixed(3)}%`,
    `writes: ${WRITE_RPS} batches/s x ${BATCH} events offered, ${(data.metrics.events_stored?.values.rate || 0).toFixed(0)} events/s stored`,
    ...rows,
    `thresholds ${ok ? 'passed' : 'FAILED'}`,
  ].join('\n');
  return { stdout: text + '\n' };
}
