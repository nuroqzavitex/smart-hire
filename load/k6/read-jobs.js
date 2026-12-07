// Public job search under load (spec M5 §6): 50 anonymous VUs call
// GET /v1/jobs for one minute with rotating q/location/level filters.
import http from 'k6/http';
import { check } from 'k6';
import { Trend } from 'k6/metrics';
import { BASE_URL, createOpenJobs, createUsers, runTag, waitSearchable } from './lib/setup.js';

const JOBS = 30;

const readModelDuration = new Trend('list_jobs_read_model', true);
const fallbackDuration = new Trend('list_jobs_fallback', true);

export const options = {
  vus: 50,
  duration: '1m',
  setupTimeout: '3m',
  batchPerHost: 20,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    http_req_duration: ['p(95)<150'],
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  const tag = runTag('k6r');
  const [recruiter] = createUsers(1, 'ROLE_RECRUITER', tag);
  createOpenJobs(recruiter.token, JOBS, tag);
  waitSearchable(tag, JOBS, 60);
  return { tag };
}

export default function (data) {
  const queries = [
    { q: data.tag },
    { q: 'golang' },
    { q: 'ky su backend' },
    { q: 'backend', location: 'Hà Nội' },
    { q: 'golang', level: 'JOB_LEVEL_SENIOR' },
    { location: 'Đà Nẵng', level: 'JOB_LEVEL_JUNIOR' },
  ];
  const p = queries[(__VU + __ITER) % queries.length];
  const qs = Object.entries(p)
    .map(([k, v]) => `${k}=${encodeURIComponent(v)}`)
    .join('&');
  const r = http.get(`${BASE_URL}/v1/jobs?${qs}`, { tags: { name: 'list_jobs' } });
  // Latency split by the path that served it (informational, no threshold):
  // the OpenSearch read model, or the Postgres fallback behind the breaker.
  if (r.status === 200) {
    (r.json('degraded') === true ? fallbackDuration : readModelDuration).add(r.timings.duration);
  }
  check(r, {
    'status 200': (res) => res.status === 200,
    'served from the read model': (res) => res.status === 200 && res.json('degraded') !== true,
  });
}
