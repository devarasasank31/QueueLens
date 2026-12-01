# QueueLens — Project Status

This file tracks genuine development progress. Counts are derived from actual Git
history, never invented.

## Commit accounting

| Phase | Planned commits | Actual commits | Status |
|---|---:|---:|---|
| 1. Repository foundation | 3 | 3 | Completed |
| 2. Backend foundation | 3 | 3 | Completed |
| 3. Queue management | 3 | 4 | Completed |
| 4. Message publishing | 3 | 3 | Completed |
| 5. Consumer processing | 4 | 4 | Completed |
| 6. Retry and dead-letter | 3 | 2 | In progress |
| 7. Real-time metrics | 3 | 0 | Pending |
| 8. Simulation and analytics | 3 | 0 | Pending |
| 9. Frontend foundation | 4 | 0 | Pending |
| 10. Frontend visualization | 3 | 0 | Pending |
| 11. Integration and quality | 3 | 0 | Pending |
| 12. Release and documentation | 1 | 0 | Pending |
| **Total** | **36** | **16** | |

## Phase records

### Phase 1 — Repository foundation (completed)

- **Planned commits:** 3
- **Actual commits:** 3
- **Commits:**
  | Hash | Subject |
  |---|---|
  | `fb3b5d0` | chore: initialize QueueLens project structure |
  | `57410e8` | build: set up Maven backend and React/Vite/TypeScript frontend |
  | `bac7f85` | build: add Docker Compose stack, environment templates, and CI workflow |
- **Tests executed:** backend `mvn -q test` (no test sources yet, build green);
  frontend `vitest run` (1 test), `tsc -b && vite build`; `docker compose config` validation.
- **Results:** all passing.
- **Remote push verified:** yes — `git ls-remote origin` shows `main` at `bac7f85`.
- **Remaining work:** backend foundation (Phase 2).

### Phase 2 — Backend foundation (completed)

- **Planned commits:** 3
- **Actual commits:** 3
- **Commits:**
  | Hash | Subject |
  |---|---|
  | `52f2291` | feat: configure Spring Boot profiles, PostgreSQL, and Flyway wiring |
  | `65b9b0b` | feat: add core entities, repositories, and initial Flyway migration |
  | `819651f` | feat: add exception handling, health checks, OpenAPI docs, and security baseline |
- **Features:** dev/docker/prod profiles with production secret validation; V1 schema
  (8 tables) with Testcontainers-backed repositories; RFC-style error envelope +
  `GlobalExceptionHandler`; `/api/health` (db, Flyway, RabbitMQ, liveness/readiness);
  OpenAPI 3.1 + Swagger UI; stateless Spring Security baseline (JWT deferred to the
  security phase); `scripts/run-backend.{ps1,sh}` mapping `.env` to Spring vars
  (local Postgres on port 5433 to avoid a sibling project's container).
- **Tests executed:** `mvn test` — 21/21 passing
  (GlobalExceptionHandlerTest 9, HealthControllerTest 4, QueueRepositoryTest 8).
  Live verification: `/api/health` → 200 with real details; `/v3/api-docs` → OpenAPI 3.1.
- **Results:** all passing.
- **Remote push verified:** yes — `git ls-remote origin` shows `main` at `819651f`.
- **Remaining work:** queue management APIs (Phase 3).

### Phase 3 — Queue management (completed)

- **Planned commits:** 3
- **Actual commits:** 4 (one unplanned test-infra fix; see below)
- **Commits:**
  | Hash | Subject |
  |---|---|
  | `613daaf` | feat: implement queue configuration CRUD API |
  | `9c6b519` | test: start Testcontainers containers once per JVM |
  | `d380ba0` | feat: add queue lifecycle transitions with optimistic locking |
  | `f872184` | feat: add live per-queue statistics endpoint |
- **Features:** queue CRUD with validation/defaults, name+description search, status
  filter, pagination, and guarded deletion (409 while messages exist); lifecycle state
  machine `pause/resume/retire/restore` (`ACTIVE|PAUSED|DELETED`) with Flyway V2
  `version` column + JPA `@Version` (concurrent writers get 409, never lost updates);
  audit trail for every mutation via `X-Actor` header; `GET /api/queues/{id}/stats`
  (state counts, backlog depth, parked DLQ, consumer totals, 1-minute ack rate,
  oldest-pending age) derived from live queries.
- **Tests executed:** `mvn test` — 43/43 passing (QueueApiTest 10, QueueLifecycleTest 9
  incl. a latch-synchronized two-thread pause race with exactly one winner,
  QueueStatsTest 3, plus Phase 2 suites).
- **Results:** all passing.
- **Remote push verified:** yes — `git ls-remote origin` shows `main` at `f872184`.
- **Remaining work:** message publishing APIs (Phase 4).

### Phase 4 — Message publishing (completed)

- **Planned commits:** 3
- **Actual commits:** 3
- **Commits:**
  | Hash | Subject |
  |---|---|
  | `f2d9169` | feat: add message publishing API with idempotency and capacity guards |
  | `7d0bef8` | feat: add message browsing with filters and stable pagination |
  | `68ee1b0` | feat: add backlog purge endpoint |
- **Features:** single and batch publish with per-queue idempotency keys (replays
  return the original message, 201 vs 200), a capacity guard counting only pending
  messages, a queue-state guard (409 unless `ACTIVE`), a latch-synchronized
  two-thread duplicate-key race with exactly one stored row and one audit entry;
  message browsing with state filter, case-insensitive search across broker id,
  key, and payload, and stable ordering (`publishedAt` desc, `id` asc) across
  pages; backlog purge removing every `PURGEABLE` row in one statement with audit
  and stats cross-checks. All mutations record the `X-Actor` operator.
- **Tests executed:** `mvn test` — 63/63 passing (MessagePublishTest 9,
  MessageBrowseTest 6, MessagePurgeTest 4, plus Phase 3 suites).
- **Results:** all passing.
- **Remote push verified:** yes — `git ls-remote origin` shows `main` at `68ee1b0`.
- **Remaining work:** consumer processing (Phase 5).

### Phase 5 — Consumer processing (completed)

- **Planned commits:** 4
- **Actual commits:** 4
- **Commits:**
  | Hash | Subject |
  |---|---|
  | `f3f2495` | feat: wire RabbitMQ topology and confirmed publishing |
  | `a0614c6` | feat: add consumer runtime with manual ack and processing attempts |
  | `5c19788` | feat: add consumer lifecycle API with automatic startup wiring |
  | `1ac19ce` | feat: handle consumer failures with dead-letter reconciliation and redelivery recovery |
- **Features:** broker topology declaration/removal with confirmed publishing
  (work queue `ql.<name>`, shared DLX, per-queue DLQ binding) and a
  broker-startup reconciliation runner; mandatory publishes with per-publish
  return-listener detection so an unroutable send fails with 503 instead of
  silently discarding the payload; consumer runtime with manual ack,
  begin/process/finish transaction boundaries, per-message processing attempts,
  terminal-state idempotency, and DLQ routing for infrastructure failures;
  consumer lifecycle API (`GET/POST /api/queues/{id}/consumer{,/start,/stop}`)
  with `queuelens.consumers.auto-startup` gating only automatic starts
  (create/resume/restore/boot) while stops always run; audit events
  `CONSUMER_STARTED/STOPPED`; `@OnDelete(CASCADE)` on all four
  `queue_configuration` foreign keys so the mappings match V1 and a managed
  child may reference a queue deleted in the same transaction; redelivery
  recovery that closes a dead consumer's dangling attempt as `INTERRUPTED`
  (Flyway V3) and commits `PROCESSING → REQUEUED` before the new attempt;
  `DeadLetterReconciler` with idempotent record-at-reject plus a `sweep()` that
  drains DLQ residue the database never saw (called before consumer start);
  `__ql_crash` fault marker for the unexpected-failure path; audit event
  `MESSAGE_DEAD_LETTERED`.
- **Tests executed:** `mvn test` — 80/80 passing as of `a0614c6`,
  94/94 as of `5c19788`, 99/99 passing as of this commit (adds
  ConsumerFailureHandlingTest 4 and BrokerPublishTest's unroutable-publish
  test; MessagePublishTest's race fixture now declares broker topology, which
  the new unroutable detection exposed as silently discarding payloads).
- **Results:** all passing.
- **Remote push verified:** yes — `git ls-remote origin` shows `main` at
  `1ac19ce881d57a5d3dba4b4fbbc14b8a3567c024` (covering `f3f2495`, `a0614c6`,
  `5c19788`, and `1ac19ce`).
- **Remaining work:** retry policies and dead-letter browse/replay/dismiss
  (Phase 6).

### Phase 6 — Retry and dead-letter (in progress)

- **Planned commits:** 3
- **Actual commits:** 2 (this commit's hash is captured with the next update)
- **Commits:**
  | Hash | Subject |
  |---|---|
  | `e7d81a9` | feat: add retry policy API with backoff validation |
  | — | feat: schedule retry re-publication for failed messages (this commit) |
- **Features (6.1):** `GET/PUT/DELETE /api/queues/{id}/retry-policy` with
  upsert semantics and no implicit default — an unconfigured queue answers 404
  so failures stay `FAILED` for manual inspection; request validation mirrors
  the V1 schema bounds (`maxAttempts` 0–20, initial/max backoff ≥ 1 ms,
  multiplier ≥ 1.0, strategy required) plus a cross-field max ≥ initial check;
  every accepted mutation is audited (`RETRY_POLICY_UPDATED`,
  `RETRY_POLICY_REMOVED`); deleting a queue cascades to its policy. The delete
  path clears the eager `queue.retryPolicy` back-reference before removing the
  child — otherwise the managed parent's `cascade=ALL`/`orphanRemoval`
  re-manages it at flush and the row silently survives.
- **Features (6.2):** Flyway V4 adds `message_record.next_retry_at` with a
  `(state, next_retry_at)` index; the consumer's finish-failure decision parks
  a failed message `RETRY_PENDING` with `backoffDelayFor(attempt)` while the
  policy has attempts left, stops at `FAILED` without a policy, and
  dead-letters through the reconciler when `maxAttempts` (total attempts
  including the first) is exhausted — acknowledging the delivery only once
  the dead-letter is recorded, or rejecting it into the DLQ when recording
  fails so the sweep can reconcile; `RetryScheduler` polls due rows on
  `ACTIVE` queues every `queuelens.retry.poll-interval-ms` (default 1000 ms,
  test profile 1 h), confirms the re-publish, then moves the row
  `RETRY_PENDING → QUEUED` with a conditional update so a claimed or settled
  row is never clobbered; `@EnableScheduling` on the application.
- **Tests executed:** `mvn test` — 105/105 as of `e7d81a9` (RetryPolicyApiTest
  6), 110/110 as of this commit (adds RetryFlowTest 5: end-to-end
  park→republish→ack driven by a fail-once `@Primary` processor with an exact
  failure+backoff due-time assertion; exhaustion → `DEAD_LETTERED` with the
  parked record, audit entry, and both attempts `FAILURE`; a paused queue
  keeping its due retry through several 100 ms ticks until resumed; the 100 ms
  scheduled-poll wiring with no consumer running; and a `CyclicBarrier` race
  where two concurrent claims of one due retry produce exactly one `QUEUED`
  transition).
- **Results:** all passing.
- **Remote push verified:** `e7d81a9` yes — `git ls-remote origin` shows
  `main` at `e7d81a99184cdc3335e9c4098e045ef793d4d924`; this commit's push is
  verified after it lands and recorded with the next update.
- **Remaining work:** dead-letter browse/replay/dismiss (6.3).

_Status-file convention: updates are recorded here after each phase and committed with
the next unit of work; the final record lands in the Phase 12 documentation commit._

## Environment notes

- Development machine: Windows 11, Temurin JDK 21.0.13, Maven 3.9.16, Node 22.20,
  Docker Desktop 29.6.1.
- The QueueLens repository lives in its own directory; sibling projects in the parent
  directory are unrelated and are not part of this repository.
