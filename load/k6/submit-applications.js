// Application submit under load (spec M5 §6): 100 candidates with parsed CVs
// and 30 open jobs; 100 submits/s for 30s, each a unique (candidate, job)
// pair with a fresh Idempotency-Key. teardown() measures how long the sagas
// take to leave PENDING/SCREENING for a sample of candidates.
import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';
import { BASE_URL, authHeaders, createOpenJobs, createUsers, runTag, uploadParsedCVs } from './lib/setup.js';

const CANDIDATES = 100;
const JOBS = 30;
const SAMPLE = 10;
const DRAIN_TIMEOUT_SEC = 120;

const accepted = new Counter('accepted');

export const options = {
  scenarios: {
    submit: {
      executor: 'constant-arrival-rate',
      rate: 100,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 200,
    },
  },
  // Access tokens live 15 minutes; setup + 30s + teardown stay well inside.
  setupTimeout: '5m',
  teardownTimeout: '3m',
  batchPerHost: 20,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:submit}': ['p(95)<500'],
    checks: ['rate>0.99'],
    accepted: ['count>=2850'],
  },
};

export function setup() {
  const tag = runTag('k6s');
  const t0 = Date.now();
  const [recruiter] = createUsers(1, 'ROLE_RECRUITER', tag);
  const jobs = createOpenJobs(recruiter.token, JOBS, tag);
  const candidates = createUsers(CANDIDATES, 'ROLE_CANDIDATE', tag);
  const cvs = uploadParsedCVs(candidates, tag, 90);
  console.log(`setup: ${CANDIDATES} candidates with parsed CVs and ${JOBS} open jobs in ${((Date.now() - t0) / 1000).toFixed(1)}s`);
  return {
    tag,
    jobs,
    candidates: candidates.map((c, i) => ({ token: c.token, cv: cvs[i] })),
  };
}

export default function (data) {
  const i = exec.scenario.iterationInTest;
  // constant-arrival-rate may start one iteration past rate × duration; past
  // CANDIDATES × JOBS a pair would repeat (409 by design), so skip it.
  if (i >= CANDIDATES * JOBS) return;
  const c = data.candidates[i % CANDIDATES];
  const job = data.jobs[Math.floor(i / CANDIDATES) % JOBS];
  const headers = { ...authHeaders(c.token), 'Idempotency-Key': `${data.tag}-${i}` };
  const r = http.post(`${BASE_URL}/v1/applications`, JSON.stringify({ job_id: job, cv_id: c.cv }), {
    headers,
    tags: { name: 'submit' },
  });
  if (r.status === 202) accepted.add(1);
  check(r, { 'submit 202': (res) => res.status === 202 });
}

const IN_FLIGHT = new Set(['APPLICATION_STATUS_PENDING', 'APPLICATION_STATUS_SCREENING']);

export function teardown(data) {
  const sample = data.candidates.slice(0, SAMPLE);
  const t0 = Date.now();
  let remaining = -1;
  let byStatus = {};
  for (;;) {
    remaining = 0;
    byStatus = {};
    for (const c of sample) {
      const r = http.get(`${BASE_URL}/v1/applications?page_size=100`, {
        headers: authHeaders(c.token),
        tags: { name: 'teardown_list' },
      });
      if (r.status !== 200) {
        remaining = -1;
        break;
      }
      for (const a of r.json('applications') || []) {
        byStatus[a.status] = (byStatus[a.status] || 0) + 1;
        if (IN_FLIGHT.has(a.status)) remaining++;
      }
    }
    if (remaining === 0 || (Date.now() - t0) / 1000 > DRAIN_TIMEOUT_SEC) break;
    sleep(2);
  }
  const secs = ((Date.now() - t0) / 1000).toFixed(1);
  console.log(
    `saga drain: ${remaining} applications of ${SAMPLE} sampled candidates still PENDING/SCREENING after ${secs}s; statuses ${JSON.stringify(byStatus)}`,
  );
}
