# Contributing to QueueLens

Thank you for your interest in QueueLens. This document explains the development
conventions used in this repository.

## Development principles

1. **Real over fake.** Every API returns real data from PostgreSQL or RabbitMQ.
   Sample/demo data is only ever produced by an explicit, opt-in seed process
   (`dev` profile), never baked into application code paths.
2. **Honest semantics.** We do not claim exactly-once delivery, production-grade
   performance, or guarantees the code does not implement. Document limitations
   where they exist.
3. **Modular monolith.** Packages under `com.queuelens` are separated by domain
   concern. Controllers stay thin; business logic lives in services; persistence
   concerns live in repositories/entities.
4. **DTOs at the boundary.** JPA entities are never exposed by controllers.

## Code conventions

- Java 21, `snake_case` avoided in Java; standard Java naming throughout.
- Immutability preferred: records for DTOs, constructor injection everywhere.
- All timestamps are stored and transmitted in **UTC** (`Instant`).
- Externally exposed identifiers are **UUID**.
- Every user-facing input is validated (`jakarta.validation`) and handled by the
  central exception handler with a consistent error envelope.

## Git workflow

- Branch: `main` is the primary branch; feature work happens on short-lived branches
  merged back into `main` (linear history preferred).
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/):
  `feat:`, `fix:`, `test:`, `docs:`, `build:`, `ci:`, `refactor:`, `chore:`.
- Each commit is one coherent unit of work with passing tests.
- Never commit secrets, `target/`, `node_modules/`, or generated artifacts.
- Never force-push or rewrite published history.

## Testing

- Backend: JUnit 5 + Mockito for units, `@WebMvcTest` for controllers,
  Testcontainers (PostgreSQL + RabbitMQ) for integration.
- Frontend: Vitest + React Testing Library.
- Concurrency tests use latches/barriers/futures — **never** bare sleeps as the
  primary synchronization strategy.
- Run the suites before pushing:
  - Backend: `mvn verify` (requires Docker for Testcontainers)
  - Frontend: `npm test` and `npm run build`

## Environment configuration

- Configuration is environment-driven; see `.env.example` for placeholders only.
- Secrets are never committed. Production profiles fail fast when required secrets
  are missing.

## Pull request checklist

- [ ] Tests cover the change, including failure paths where relevant
- [ ] `mvn verify` and `npm run build` pass
- [ ] Documentation updated (`README.md`, `ARCHITECTURE.md`, `PROJECT_STATUS.md`)
- [ ] No secrets or generated files staged
