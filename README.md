# QueueLens

**An interactive distributed message queue simulator and observability platform.**

QueueLens helps developers build intuition for how messages move through a distributed
queueing system: how multiple consumers process messages concurrently, how failures are
handled, and how configuration choices affect throughput, latency, and reliability.

> **Status:** under active development. See [`PROJECT_STATUS.md`](PROJECT_STATUS.md) for
> the current phase, commit history, and test results.

## Why QueueLens

Distributed queueing concepts — competing consumers, prefetch, backpressure, retries,
exponential backoff, dead-letter queues — are easy to read about and hard to *feel*.
QueueLens makes them observable: publish real messages to a real broker, start real
consumers, inject failures, and watch the system respond in real time.

## Features (planned and in progress)

- Queue lifecycle management (create, configure, pause, resume, delete)
- Message publishing (single, batch, configurable rates) on a real RabbitMQ broker
- Concurrent consumer processing with configurable prefetch and concurrency
- Retry policies with fixed/exponential backoff and retry limits
- Dead-letter queues with inspection and safe replay
- Idempotent processing and duplicate-delivery handling
- Real-time metrics and live updates over WebSocket
- Simulation lab for controlled, repeatable experiments
- Analytics: throughput, latency, failure rate, queue depth, consumer utilization

## Architecture

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for the full design, diagrams, and delivery-semantics
discussion.

## Tech stack

| Layer | Technology |
|---|---|
| Backend | Java 21, Spring Boot 3.x, Spring AMQP, Spring Security (JWT), Spring WebSocket |
| Persistence | PostgreSQL, Flyway |
| Broker | RabbitMQ (management plugin) |
| Frontend | React, Vite, TypeScript, Tailwind CSS, TanStack Query, Recharts, React Flow |
| Tooling | Maven, Docker Compose, GitHub Actions, Testcontainers |

## Getting started

Detailed setup instructions will be added as the project matures. Prerequisites:

- Java 21
- Maven 3.9+
- Node.js 20+
- Docker with Compose

## License

MIT (see [`LICENSE`](LICENSE)).
