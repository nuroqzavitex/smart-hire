# Perf fixes (OpenSearch pool, saga workers) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove the two bottlenecks the M5 k6 baseline found, then re-measure and document the before/after numbers.

**Architecture:**
- Job's OpenSearch client gets its own `http.Transport` with a large idle pool.
- Application's saga `Worker` runs N claim loops concurrently, relying on the existing `FOR UPDATE SKIP LOCKED` lease.
- `make load` re-measures both fixes.

**Tech Stack:** Go 1.27, opensearch-go v4, pgx/v5, k6.

**Spec:** `docs/superpowers/specs/2026-12-11-perf-fixes-design.md`

## Global Constraints

- **Env vars:**
  - `JOB_OPENSEARCH_MAX_IDLE_CONNS`, default `128`, used for both `MaxIdleConns` and `MaxIdleConnsPerHost`;
  - `APPLICATION_SAGA_WORKERS`, default `4`, must be ≥ 1 (config validation error otherwise).
- **Unchanged:** no contract, migration or k6 threshold changes. No PII in logs.
- **Commits:**
  - Conventional Commits, scopes `job`, `application`, `load`, `docs`.
  - Every commit ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  - Branch `perf/opensearch-pool-saga-workers`; never push.
- **Verification:** `make test` and `make lint` stay green, and so do `make cover-job` and `make cover-application` (≥ 70%).
- **Stack:** the Compose stack is running. Never `make down-v`. Never re-run `make obs-up`: host port 3000 is taken by another project's container. Rebuild single services with `docker compose ... up -d --build --no-deps <svc>` using the Makefile's `COMPOSE` file list.

## Review Focus

1. **Shutdown with N saga loops mid-step.** `Run` must return only after every loop has exited, and the existing ctx-cancel behaviour must not send anything to the error log. Test `TestWorker_RunReturnsAfterAllLoopsStop` in Task 2.
2. **Wake with N loops.** A single `Wake()` must wake every idle loop. If only one woke, the others would sleep through a full `SAGA_POLL` after a burst. Test `TestWorker_WakeWakesEveryLoop` in Task 2.
3. **The same saga claimed by two loops at once.** The Postgres integration test must show that two concurrent `ProcessDue` calls never run one saga's step twice. Test `TestProcessDue_ConcurrentWorkersClaimDisjointSagas` in Task 2.
4. **Connection reuse under concurrency.** With 32 concurrent searches repeated over 10 rounds, the client must open at most 32 connections, not hundreds. Test `TestClient_ReusesConnectionsUnderConcurrency` in Task 1.
5. **Postgres pool exhaustion.** 4 loops plus the gRPC handlers plus the relay must not starve the pool. Task 2 checks the pool size and ledgers it.

---

### Task 1: Job OpenSearch client with a pooled transport

**Files:**
- Modify: `services/job/internal/adapter/opensearch/client.go` (`New`).
- Modify: `services/job/internal/config/config.go`, both API and projector configs (`OpenSearchMaxIdleConns int env:"OPENSEARCH_MAX_IDLE_CONNS" envDefault:"128"`).
- Modify: `services/job/internal/bootstrap/bootstrap.go`, `projector.go` (pass it).
- Test: `services/job/internal/adapter/opensearch/client_test.go`.

**Interfaces:**
- Produces: `func New(baseURL string, maxIdleConns int) (*Client, error)`. Every caller is updated.

- [ ] **Step 1: Write the failing test `TestClient_ReusesConnectionsUnderConcurrency`.**
  - Set up an `httptest.NewUnstartedServer` that answers a minimal valid search response for the endpoint `Search` uses. Look at the existing tests in `search_test.go` for the response shape.
  - Count new connections with `srv.Config.ConnState` (`http.StateNew`) and an atomic counter.
  - Run `New(srv.URL, 128)`, then 10 rounds of 32 concurrent searches, waiting for each round.
  - Assert new connections ≤ 32.
- [ ] **Step 2: Run** `cd services/job && go test ./internal/adapter/opensearch -run TestClient_ReusesConnectionsUnderConcurrency -v`. Expected: FAIL, because the default transport opens far more than 32. Record the count.
- [ ] **Step 3: Implement.** In `New`, pass `osgo.Config{Transport: t}`, where `t` is cloned from `http.DefaultTransport.(*http.Transport).Clone()` with `MaxIdleConns = MaxIdleConnsPerHost = maxIdleConns` (values ≤ 0 → 128). Wire the config to every caller. Run the test. Expected: PASS.
- [ ] **Step 4: Verify** `make test lint cover-job`. Expected: green, job coverage ≥ 70%.
- [ ] **Step 5: Commit** `fix(job): pool opensearch connections so searches stop exhausting ephemeral ports`.

### Task 2: Concurrent saga worker loops

**Files:**
- Modify: `services/application/internal/app/worker.go`.
- Modify: `services/application/internal/config/config.go` (`SagaWorkers int env:"SAGA_WORKERS" envDefault:"4"`, validate ≥ 1).
- Modify: `services/application/internal/bootstrap/bootstrap.go`.
- Test: `services/application/internal/app/worker_test.go`, `services/application/internal/config/config_test.go` if it exists, the integration test under `services/application/test/integration` (follow the existing saga integration tests).

**Interfaces:**
- Produces: `func NewWorker(svc *Service, poll time.Duration, loops int, log *slog.Logger) *Worker`. `Run(ctx)` starts `loops` goroutines and returns nil after all of them stop. `Wake()` never blocks and wakes every loop: use one buffered(1) channel per loop.

- [ ] **Step 1: Write the failing unit tests** in `worker_test.go`, reusing the existing fakes:
  - `TestWorker_RunsLoopsConcurrently`: with `loops = 4` and a fake saga step that blocks until 4 steps are in flight (barrier with timeout), all 4 are reached. With 1 loop the barrier would time out.
  - `TestWorker_WakeWakesEveryLoop`: poll is an hour; after the initial drain, one `Wake()` makes every loop call `ProcessDue` again (count calls per loop, or total ≥ loops).
  - `TestWorker_RunReturnsAfterAllLoopsStop`: cancel the ctx while steps are in flight; `Run` returns only after every in-flight step has returned.
  - A config test: `APPLICATION_SAGA_WORKERS=0` is rejected.
  - Update the existing worker tests to the new `NewWorker` signature.
- [ ] **Step 2: Run** `cd services/application && go test ./internal/app -run TestWorker -v`. Expected: FAIL (signature / behaviour).
- [ ] **Step 3: Implement.** One goroutine per loop runs the current loop body with its own timer and wake channel. `Wake` sends non-blocking to each channel. `Run` waits for all loops with a `sync.WaitGroup`. Wire `cfg.SagaWorkers` in bootstrap. Run. Expected: PASS.
- [ ] **Step 4: Write the integration test `TestProcessDue_ConcurrentWorkersClaimDisjointSagas`** (build tag `integration`, testcontainers Postgres, same setup as the existing saga integration tests).
  - Create 40 due sagas.
  - Run 4 goroutines calling `ProcessDue` until none are due. Use fakes for the gRPC ports that record each `(application_id, step)` call.
  - Assert every saga reached its end state, and no `(application_id, step)` ran more than once.
  - Run it: `go test -tags integration ./test/integration -run TestProcessDue_ConcurrentWorkersClaimDisjointSagas -v`. Expected: PASS. If it already passes before Step 3, that is fine: it proves the DB guarantee. Say so in the report.
- [ ] **Step 5: Pool check.** Find how the application pgx pool is built (search `pgxpool.New`/`ParseConfig` in `services/application` and `pkg`).
  - If `MaxConns` is the pgx default `max(4, NumCPU)`, set it explicitly via `pool_max_conns` in the DSN or config so it is at least `SagaWorkers + 8`. Report the chosen value.
  - Otherwise report the existing value and why it suffices.
- [ ] **Step 6: Verify** `make test lint cover-application`, plus the application integration tests (`go test -tags integration ./...` in `services/application`). Expected: green.
- [ ] **Step 7: Commit** `perf(application): run saga worker loops concurrently`.

### Task 3: Re-measure with k6 and update the docs

**Files:**
- Modify: `docs/perf/2026-12-07-k6-baseline.md` (new section "Sau khi sửa (2026-12-11)"), `README.md`, `CLAUDE.md` (known-issue lines), `docs/adr/0009-*.md` and `docs/adr/0011-*.md` (one short "Cập nhật 2026-12-11" note each).

- [ ] **Step 1: Rebuild and restart** `job`, `job-projector` and `application` from the branch (`up -d --build --no-deps`). Wait for `/readyz`, then run `make smoke` once to make sure nothing regressed. Expected: PASS.
- [ ] **Step 2: Run** `make load`. Record both summaries: p50, p95, p99, RPS, failed rate, checks, `degraded` share (the read-model and fallback metrics already exist), and saga drain time from teardown. Also count `TIME_WAIT` sockets in the job container during the read run, the same way as the baseline. Expected: `read-jobs` thresholds pass and the drain time drops; if not, investigate and report, never loosen thresholds.
- [ ] **Step 3: Update the docs.**
  - The perf report gets a before/after table, the analysis, and updated §14.1 statuses. Run 1 stays in history.
  - Remove or rewrite the "known issue" lines in README and CLAUDE.md.
  - Add the ADR notes.
- [ ] **Step 4: Commit** `docs: k6 before/after for opensearch pooling and concurrent saga workers`.
