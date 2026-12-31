// What do clients notice when traffic jumps tenfold and upstreams fail at the same time?
//
//   seconds   0        5    7            15            23   25       32
//   traffic   steady   ╱    peak ──────────────────────────  ╲  steady
//   19003              ok   │ 500s at once │ ok
//   19002                                  │ hangs     │ ok
//
// Health checks keep passing throughout, so everything depends on the circuit breakers.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { ADMIN, PROXY, TRENDS, UPSTREAMS, errorLimit, latencyLimit, previous, report, thousands } from './lib.js';

const PEAK = Number(__ENV.PEAK || 1500);
const STEADY = PEAK / 10;

const base = previous('spike_failover');
const LATENCY = 'http_req_duration{scenario:clients}';
const ERRORS = 'http_req_failed{scenario:clients}';

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: TRENDS,
  scenarios: {
    clients: {
      executor: 'ramping-arrival-rate',
      exec: 'client',
      startRate: STEADY,
      preAllocatedVUs: 300,
      maxVUs: 1500,
      stages: [
        { target: STEADY, duration: '5s' },
        { target: PEAK, duration: '2s' },
        { target: PEAK, duration: '16s' },
        { target: STEADY, duration: '2s' },
        { target: STEADY, duration: '7s' },
      ],
    },
    chaos: { executor: 'per-vu-iterations', exec: 'chaos', vus: 1, iterations: 1, startTime: '9s' },
  },
  thresholds: {
    'http_reqs{scenario:clients}': ['count>0'],
    [LATENCY]: [`p(99)<${latencyLimit(base?.[`${LATENCY}|p(99)`], 100, { ratio: 1.5, ms: 10 })}`],
    [ERRORS]: [`rate<${errorLimit(base?.[`${ERRORS}|rate`], 0.01, 0.003)}`],
    // Fails if the failures were not injected, not noticed, or not recovered from.
    checks: ['rate==1'],
    dropped_iterations: [`count<${0.01 * PEAK * 16}`],
  },
};

export function client() {
  http.get(`${PROXY}/`);
}

function set(upstream, mode) {
  const response = http.post(`${UPSTREAMS[upstream]}/_mock/${mode}`);
  check(response, { 'failure switched': (r) => r.status === 200 });
}

export function chaos() {
  set(2, 'error');
  sleep(5);
  set(2, 'ok');
  sleep(1);
  set(1, 'hang');
  sleep(5);
  set(1, 'ok');
}

export function teardown() {
  const metrics = http.get(`${ADMIN}/metrics`, { responseType: 'text' }).body;
  const opened = metrics.match(/^ballast_upstream_circuit_opened_total\{.*\} \d+$/gm).map((line) => Number(line.split(' ').pop()));
  const { upstreams } = http.get(`${ADMIN}/api/stats`, { responseType: 'text' }).json();
  check(opened, {
    'only the failing upstreams were taken out': ([first, second, third]) => first === 0 && second > 0 && third > 0,
  });
  check(upstreams, {
    'all circuits closed again': (all) => all.every((upstream) => upstream.circuit === 'closed'),
    'recovered upstreams serve again': (all) => all.every((upstream) => upstream.current.requests_per_second > 0),
  });
}

export function handleSummary(data) {
  return report('spike_failover', 'Failover: tenfold spike while two of three upstreams fail in turn', [
    `${thousands(STEADY)} to ${thousands(PEAK)} requests per second.`,
    'One upstream answers 500 for 5 s, then another stops answering for 5 s.',
  ], [
    ['Requests', 'http_reqs{scenario:clients}', 'count', ''],
    ['Median', LATENCY, 'med', 'ms'],
    ['p95', LATENCY, 'p(95)', 'ms'],
    ['p99', LATENCY, 'p(99)', 'ms'],
    ['Slowest', LATENCY, 'max', 'ms'],
    ['Errors', ERRORS, 'rate', '%'],
    ['Injection and recovery checks', 'checks', 'rate', '%'],
    ['Requests k6 failed to send', 'dropped_iterations', 'count', ''],
  ], data, base);
}
