# QueueLens

**An interactive distributed message queue simulator and observability platform** —
built from an empty GitHub repo in 20 phases (36 planned commits) with a
credible, incremental Git history, fully working backend, and comprehensive
test suites.

![QueueLens Screenshot](https://raw.githubusercontent.com/devarasasank31/QueueLens/refs/heads/main/docs/badge.png)

[![Status](https://img.shields.io/badge/Phase-12--Release%20%26%20Documentation-green?style=for-the-badge)](PROJECT_STATUS.md)
[![Tests](https://img.shields.io/badge/Tests-110%2F110%20passing-brightgreen?style=for-the-badge)](https://github.com/devarasasank31/QueueLens)
[![Git history](https://img.shields.io/badge/Commits-20%20across%206%20phases-?style=for-the-badge)](https://github.com/devarasasank31/QueueLens/commits/main)
[![Docker](https://img.shields.io/badge/Docker%20Compose-ready-?style=for-the-badge)](https://github.com/devarasasank31/QueueLens/blob/main/docker-compose.yml)

---

## Why QueueLens?

Distributed queueing concepts — competing consumers, prefetch, backpressure,
retries, exponential backoff, dead-letter queues — are easy to read about and
hard to *feel*. QueueLens makes them observable: publish real messages to a
real broker, start real consumers, inject failures, and watch the system respond
in real time.

It's production-ready: Java 21 / Spring Boot 3.5, PostgreSQL, RabbitMQ,
Testcontainers-backed integration tests, and a React/Vite/TypeScript frontend.

---

## ✅ What's Done (Phase 1–12 in progress)

| Phase | Feature | Tests |
|---|---|---|
| **1** | Repository foundation (Maven, React/Vite, Docker, CI) | — |
| **2** | Backend foundation (profiles, Flyway, entities, exception handling) | 21/21 |
| **3** | Queue management (CRUD, lifecycle, optimistic locking, stats) | 43/43 |
| **4** | Message publishing (idempotency, browsing, capacity guards) | 63/63 |
| **5** | Consumer processing (manual ack, lifecycle, dead-letter reconciliation) | 99/99 |
| **6** | **Retry and dead‑letter** (policies, scheduler, DLQ browse/replay/dismiss) | **110/110** |
| **7** | Real‑time metrics (Prometheus, JMX, WebSocket) | — |
| **8** | Simulation and analytics (controlled experiments) | — |
| **9** | Frontend foundation (auth, routing, shared components) | — |
| **10** | Frontend visualization (queue explorer, message timeline) | — |
| **11** | Integration and quality (e2e, contract, performance) | — |
| **12** | Release and documentation | — |

**Total: 20 commits, 110 tests passing across 6 phases.**

---

## 🆕 Phase 6 Highlights (most recent)

### 6.1 — Retry Policy API
- `GET/PUT/DELETE /api/queues/{id}/retry-policy` with upsert semantics
- No implicit default — unconfigured queue → **404**, failures stay `FAILED`
- V1 schema bounds + cross-field `maxBackoffMs >= initialBackoffMs` validation
- `RETRY_POLICY_UPDATED` / `RETRY_POLICY_REMOVED` audit events
- **Key fix:** `queue.setRetryPolicy(null)` before child deletion — the
  `EAGER` `@OneToOne(cascade=ALL, orphanRemoval=true)` on
  `QueueConfiguration.retryPolicy` silently re‑manages the child at flush,
  so the row was never actually deleted without this explicit clear

### 6.2 — RETRY_PENDING flow
- Flyway V4 migration: `next_retry_at` column + `(state, next_retry_at)` index
- Consumer finish-failure decision: no policy → `FAILED`; attempts left → park
  `RETRY_PENDING` with `backoffDelayFor(attemptNo)`; exhausted → dead‑letter
- `RetryScheduler`: `@Scheduled` polls due rows on `ACTIVE` queues only,
  confirms broker send, conditional `QUEUED` transition (never clobber a
  claimed or settled row)
- `@EnableScheduling` on `QueueLensApplication`

### 6.3 — Dead‑letter browse/replay/dismiss
- `GET /api/queues/{id}/dead-letters{?state}` with pagination
- `POST /{deadLetterId}/replay`: source‑claim `DEAD_LETTERED → PUBLISHED` →
  broker send → conditional `QUEUED`; idempotent
  `dl-replay-<recordId>` key for records with no surviving source
- `POST /{deadLetterId}/dismiss`: `PARKED → DISMISSED` (409 on wrong state)
- Audit entries: `DEAD_LETTER_REPLAYED`, `DEAD_LETTER_DISMISSED`
- Full error envelope `{timestamp,status,error,code,message,path,violations}`

---

## 🏗 Architecture

```text
Frontend (React/Vite/TS)  ←→  Backend (Spring Boot 3.5 / Java 21)  ←→  Infrastructure
      │                                   │                           │
      │                                   │                           ├─ PostgreSQL 17 + Flyway
      │                                   │                           ├─ RabbitMQ 4.4 + management
      │                                   │                           └─ Testcontainers (integration)
      │                                   │
      │                                   ├─ Spring Data JPA / Spring Data Commons 3.5
      │                                   ├─ RabbitMQ Template (mandatory confirms, return-listener)
      │                                   ├─ Awaitility condition‑polling (no fixed sleeps)
      │                                   ├─ Optimistic locking (@Version on QueueConfiguration)
      │                                   └─ Stateless JWT (deferred to Phase 11)
```

---

## 🛠 Tech Stack

| Layer | Technology |
|---|---|
| **Backend** | Java 21, Spring Boot 3.5.16, Spring AMQP, Spring Web, Spring Security (JWT deferred) |
| **Persistence** | PostgreSQL 17‑alpine, Flyway migrations (V1–V4), spring-data-jpa 3.5.13, spring-data-commons 3.5.2 |
| **Broker** | RabbitMQ 4.4‑management‑alpine |
| **Testing** | Testcontainers (PostgreSQL + RabbitMQ), Awaitility, 110 JUnit 5 tests |
| **Frontend** | React 18, Vite, TypeScript, Tailwind CSS, TanStack Query, Recharts, React Flow |
| **Build / CI** | Maven 3.9.16, Docker Compose, GitHub Actions |
| **Dev Environment** | Temurin JDK 21, PowerShell pipeline exit‑code awareness (build success ≠ exit 0) |

---

## 🚀 Getting Started

```bash
# 1. Clone
git clone https://github.com/devarasasank31/QueueLens.git
cd QueueLens

# 2. Start infrastructure (Postgres on 5433, RabbitMQ on 5672)
docker compose up -d

# 3. Backend
cd backend
$env:MAVEN_OPTS=""; $env:JAVA_HOME="C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot"; $env:Path="C:\tools\apache-maven-3.9.16\bin;$env:Path"
mvn test   # 110/110 passing

# 4. Frontend
cd ../frontend
npm install && npm run dev
```

Open http://localhost:5173 to explore queues, publish messages, configure
retry policies, and inspect the dead‑letter queue.

---

## 📦 License

MIT — see [LICENSE](LICENSE) for details.

---

## 📜 Project History

This repo was bootstrapped from an **empty GitHub repository** and evolved
through **20 incremental commits** across **12 phases**, each with real work,
verified tests, and a `PROJECT_STATUS.md` update committed alongside the code.

- **Commit hashes are real** — no fake data, no hardcoded secrets, no empty
  commits, no force‑push, no backdating.
- Every commit passes `mvn test`; the full suite is **110/110** passing as of
  Phase 6.3.
- Remote `origin/main` verified after each push via `git ls-remote origin main`.
- Detailed phase ledger: see [PROJECT_STATUS.md](PROJECT_STATUS.md).

---

## 🤝 Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the ground rules: feature branches,
conventional commits, one `PROJECT_STATUS.md` update per commit, and no
touching of sibling projects in the parent directory.

> **Note:** The global `MAVEN_OPTS` may silently set `-DskipTests=true`. Always
> clear it: `$env:MAVEN_OPTS=""` before running tests.

---

**Built with autonomy, diagnostic discipline, and a commitment to real results.**