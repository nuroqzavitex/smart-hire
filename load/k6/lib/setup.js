// Shared setup helpers for the k6 scenarios: users, jobs and parsed CVs created
// through the gateway, the same way tools/cmd/smoke does it. Every helper
// throws on an unexpected status so setup() fails loudly instead of measuring
// a half-built fixture. Nothing here logs tokens, passwords or emails.
import http from 'k6/http';
import { sleep } from 'k6';

export const BASE_URL = (__ENV.BASE_URL || 'http://gateway:8080').replace(/\/$/, '');

// Throwaway credential for generated load-test users.
const PASSWORD = 'Load-Password-123!';

// Presigned upload URLs are signed for the host the browser uses. Inside the
// Compose network MinIO is minio:9000, so the URL is rewritten but the Host
// header keeps the signed value (SigV4 signs the host).
const PRESIGNED_HOST = '127.0.0.1:9000';
const MINIO_INTERNAL = 'http://minio:9000';

// Size of each http.batch call; also set batchPerHost in the script options.
const CHUNK = 20;

const JSON_HEADERS = { 'Content-Type': 'application/json' };

// runTag returns a short, search-friendly unique token for this run.
export function runTag(prefix) {
  const rnd = Math.floor(Math.random() * 1e9).toString(36);
  return `${prefix}${Date.now().toString(36)}${rnd}`;
}

export function authHeaders(token) {
  return { Authorization: `Bearer ${token}`, ...JSON_HEADERS };
}

function fail(what, res) {
  const body = res.body ? String(res.body).slice(0, 300) : '';
  throw new Error(`${what}: status ${res.status} ${res.error || ''} ${body}`);
}

// batch runs the requests in chunks and returns the responses in order.
export function batch(reqs) {
  const out = [];
  for (let i = 0; i < reqs.length; i += CHUNK) {
    out.push(...http.batch(reqs.slice(i, i + CHUNK)));
  }
  return out;
}

function post(path, body, headers, name) {
  return ['POST', `${BASE_URL}${path}`, JSON.stringify(body), { headers, tags: { name } }];
}

// createUsers registers n users with the given role (ROLE_CANDIDATE or
// ROLE_RECRUITER), logs each one in and returns [{ userId, token }].
export function createUsers(n, role, tag) {
  const emails = [];
  for (let i = 0; i < n; i++) {
    emails.push(`${tag}-${role.toLowerCase()}-${i}@load.smarthire.local`);
  }
  const reg = batch(
    emails.map((email) =>
      post('/v1/auth/register', { email, password: PASSWORD, role }, JSON_HEADERS, 'setup_register'),
    ),
  );
  reg.forEach((r) => r.status === 201 || fail('register', r));
  const login = batch(
    emails.map((email) => post('/v1/auth/login', { email, password: PASSWORD }, JSON_HEADERS, 'setup_login')),
  );
  return login.map((r, i) => {
    if (r.status !== 200) fail('login', r);
    return { userId: reg[i].json('user_id'), token: r.json('access_token') };
  });
}

const LOCATIONS = ['Hà Nội', 'Hồ Chí Minh', 'Đà Nẵng'];
const LEVELS = ['JOB_LEVEL_JUNIOR', 'JOB_LEVEL_MIDDLE', 'JOB_LEVEL_SENIOR'];

// createOpenJobs creates n drafts for the recruiter, publishes them and
// returns their ids. Locations and levels rotate so filters have something
// to select.
export function createOpenJobs(token, n, tag) {
  const h = authHeaders(token);
  const created = batch(
    Array.from({ length: n }, (_, i) =>
      post(
        '/v1/jobs',
        {
          title: `Kỹ sư backend Golang ${tag} ${i}`,
          description: 'Xây dựng dịch vụ backend bằng Golang, Kafka và PostgreSQL cho nền tảng tuyển dụng.',
          required_skills: ['go', 'kafka', 'postgresql'],
          level: LEVELS[i % LEVELS.length],
          location: LOCATIONS[i % LOCATIONS.length],
        },
        h,
        'setup_create_job',
      ),
    ),
  );
  const ids = created.map((r) => (r.status === 201 ? r.json('id') : fail('create job', r)));
  const published = batch(ids.map((id) => post(`/v1/jobs/${id}:publish`, {}, h, 'setup_publish_job')));
  published.forEach((r) => r.status === 200 || fail('publish job', r));
  return ids;
}

// waitSearchable polls the public search until q returns at least want jobs.
export function waitSearchable(q, want, timeoutSec) {
  const deadline = Date.now() + timeoutSec * 1000;
  for (;;) {
    const r = http.get(`${BASE_URL}/v1/jobs?q=${encodeURIComponent(q)}&page_size=100`, {
      tags: { name: 'setup_wait_search' },
    });
    if (r.status !== 200) fail('search', r);
    const got = (r.json('jobs') || []).length;
    if (got >= want) return;
    if (Date.now() > deadline) throw new Error(`search for ${q}: ${got}/${want} jobs after ${timeoutSec}s`);
    sleep(0.5);
  }
}

// minimalPDF mirrors tools/cmd/smoke/pdf.go: a one-page Helvetica PDF with
// computed xref offsets so PyMuPDF opens it without repair. Lines must be
// ASCII, so string length equals byte length.
export function minimalPDF(lines) {
  const esc = (s) => s.replace(/\\/g, '\\\\').replace(/\(/g, '\\(').replace(/\)/g, '\\)');
  let content = 'BT /F1 12 Tf 72 760 Td 16 TL\n';
  for (const l of lines) content += `(${esc(l)}) Tj T*\n`;
  content += 'ET\n';
  const objs = [
    '<< /Type /Catalog /Pages 2 0 R >>',
    '<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
    '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 5 0 R >> >> /Contents 4 0 R >>',
    `<< /Length ${content.length} >>\nstream\n${content}endstream`,
    '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>',
  ];
  let b = '%PDF-1.4\n';
  const offs = [];
  objs.forEach((o, i) => {
    offs.push(b.length);
    b += `${i + 1} 0 obj\n${o}\nendobj\n`;
  });
  const xref = b.length;
  b += `xref\n0 ${objs.length + 1}\n0000000000 65535 f \n`;
  for (const o of offs) b += `${String(o).padStart(10, '0')} 00000 n \n`;
  b += `trailer\n<< /Size ${objs.length + 1} /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF\n`;
  return b;
}

// uploadParsedCVs uploads one CV per candidate (presigned PUT to MinIO, then
// :complete) and waits until every CV is CV_STATUS_PARSED, at most
// timeoutSec. Returns the cv ids in candidate order.
export function uploadParsedCVs(candidates, tag, timeoutSec) {
  const urls = batch(
    candidates.map((c) =>
      post('/v1/cvs/upload-url', { consent: true, file_name: 'cv.pdf' }, authHeaders(c.token), 'setup_upload_url'),
    ),
  );
  const tickets = urls.map((r) => (r.status === 200 ? { id: r.json('cv_id'), url: r.json('upload_url') } : fail('upload-url', r)));

  const puts = batch(
    tickets.map((t, i) => {
      if (!t.url.startsWith(`http://${PRESIGNED_HOST}/`)) throw new Error('upload_url has an unexpected host');
      const pdf = minimalPDF([
        `Load Candidate ${tag} ${i}`,
        'Backend engineer building payment services in Golang.',
        'Skills: Golang, Kafka, PostgreSQL',
      ]);
      return [
        'PUT',
        MINIO_INTERNAL + t.url.slice(`http://${PRESIGNED_HOST}`.length),
        pdf,
        { headers: { 'Content-Type': 'application/pdf', Host: PRESIGNED_HOST }, tags: { name: 'setup_put_cv' } },
      ];
    }),
  );
  // Not fail(): the error body of a presigned request may echo the URL.
  puts.forEach((r) => {
    if (r.status !== 200) throw new Error(`put cv to minio: status ${r.status}`);
  });

  const done = batch(
    tickets.map((t, i) => post(`/v1/cvs/${t.id}:complete`, {}, authHeaders(candidates[i].token), 'setup_complete_cv')),
  );
  done.forEach((r) => r.status === 200 || fail('complete cv', r));

  const pending = new Set(tickets.map((_, i) => i));
  const deadline = Date.now() + timeoutSec * 1000;
  while (pending.size > 0) {
    const idx = [...pending];
    const res = batch(
      idx.map((i) => [
        'GET',
        `${BASE_URL}/v1/cvs/${tickets[i].id}`,
        null,
        { headers: authHeaders(candidates[i].token), tags: { name: 'setup_get_cv' } },
      ]),
    );
    res.forEach((r, k) => {
      if (r.status !== 200) fail('get cv', r);
      const st = r.json('status');
      if (st === 'CV_STATUS_PARSED') pending.delete(idx[k]);
      if (st === 'CV_STATUS_FAILED') throw new Error(`cv ${tickets[idx[k]].id} failed to parse`);
    });
    if (pending.size === 0) break;
    if (Date.now() > deadline) throw new Error(`${pending.size} CVs not parsed after ${timeoutSec}s`);
    sleep(1);
  }
  return tickets.map((t) => t.id);
}
