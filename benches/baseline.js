// What does ballast cost when nothing goes wrong?
//
// The same load goes first straight to the upstreams and then through ballast, so the difference is
// ballast's own overhead, whatever the machine. Requests arrive at a fixed rate instead of each
// client waiting for its last response. Otherwise a slow server would be sent fewer requests exactly
// while it is slow, and the percentiles would hide the stall ("coordinated omission").
import http from 'k6/http';
import { PROXY, TRENDS, UPSTREAMS, errorLimit, latencyLimit, previous, report, thousands } from './lib.js';

const RATE = Number(__ENV.RATE || 1000);
const DURATION = Number(__ENV.DURATION || 20);
const PAUSE = 2;

const base = previous('baseline');
const P99 = 'http_req_duration{scenario:proxied}';
const ERRORS = 'http_req_failed{scenario:proxied}';

const load = { executor: 'constant-arrival-rate', rate: RATE, duration: `${DURATION}s`, preAllocatedVUs: 100, maxVUs: 400 };
export const options = {
  discardResponseBodies: true,
  summaryTrendStats: TRENDS,
  scenarios: {
    direct: { ...load, exec: 'direct' },
    proxied: { ...load, exec: 'proxied', startTime: `${DURATION + PAUSE}s` },
  },
  thresholds: {
    // k6 reports a scenario separately only if it has a threshold, so this one cannot fail.
    'http_req_duration{scenario:direct}': ['max>=0'],
    'http_reqs{scenario:proxied}': ['count>0'],
    [P99]: [`p(99)<${latencyLimit(base?.[`${P99}|p(99)`], 50, { ratio: 1.5, ms: 3 })}`],
    [ERRORS]: [`rate<${errorLimit(base?.[`${ERRORS}|rate`], 0.001, 0.0005)}`],
    // If k6 could not keep up, the rate was not what the report says, and the run proves nothing.
    dropped_iterations: [`count<${0.001 * RATE * DURATION}`],
  },
};

export function direct() {
  http.get(`${UPSTREAMS[__ITER % UPSTREAMS.length]}/`);
}

export function proxied() {
  http.get(`${PROXY}/`);
}

export function handleSummary(data) {
  // Only at the median: the difference between two p99s is mostly noise, and can be negative.
  const added = data.metrics[P99].values.med - data.metrics['http_req_duration{scenario:direct}'].values.med;
  return report('baseline', 'Baseline: steady load, healthy upstreams', [
    `${thousands(RATE)} requests per second for ${DURATION} s.`,
    `Added by ballast: **${added.toFixed(2)} ms** at the median.`,
  ], [
    ['Direct, median', 'http_req_duration{scenario:direct}', 'med', 'ms'],
    ['Direct, p99', 'http_req_duration{scenario:direct}', 'p(99)', 'ms'],
    ['Through ballast, median', P99, 'med', 'ms'],
    ['Through ballast, p95', P99, 'p(95)', 'ms'],
    ['Through ballast, p99', P99, 'p(99)', 'ms'],
    ['Errors', ERRORS, 'rate', '%'],
    ['Requests k6 failed to send', 'dropped_iterations', 'count', ''],
  ], data, base);
}
