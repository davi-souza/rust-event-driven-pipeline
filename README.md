# Event-Driven Rust Pipeline PoC

A production-shaped Rust proof of concept for comparing two ways to process queue-backed workloads:

- an AWS Lambda style SQS batch handler
- a long-running standalone consumer with bounded concurrency

The project is intentionally small, but it treats the interesting parts seriously: duplicate delivery, acknowledgement semantics, retry visibility, telemetry, local reproducibility, and a shared domain core that keeps both approaches comparable.

## The Problem

SQS makes message delivery reliable, but it does not make processing simple. In real systems, a worker has to answer several questions correctly:

- When is a message safe to acknowledge?
- What happens when processing succeeds but acknowledgement fails?
- How do duplicate deliveries avoid duplicate side effects?
- How much concurrency is useful before the downstream service becomes the bottleneck?
- How can two deployment models be compared using the same processing logic?

This repository explores those questions by implementing the same message pipeline behind two runtime shapes: Lambda batch processing and a standalone worker.

## What This Demonstrates

- **Shared core, different runtimes**: Lambda and standalone consumers use the same `ConcurrentMessagePipeline`.
- **Explicit queue contracts**: sources and acknowledgers are traits, so AWS SQS and local Redis Streams can be swapped without changing business flow.
- **Idempotency by design**: processed message ids are stored with a TTL-backed Redis implementation for local and runtime-safe duplicate detection.
- **Bounded concurrency**: batch work is processed with a configurable concurrency limit instead of unbounded task spawning.
- **Partial failure handling**: failed message ids are returned so Lambda can report batch item failures and standalone workers can leave messages retryable.
- **Observable behavior**: telemetry is written as JSONL and rendered through a Rust-served, Svelte SSR dashboard.
- **Docker-first execution**: the project runs through Docker Compose so the local path is reproducible.

## Architecture

```mermaid
flowchart LR
    Seeder["stream_seeder"] --> LambdaStream["Redis stream: lambda_messages"]
    Seeder --> StandaloneStream["Redis stream: standalone_messages"]

    LambdaStream --> LambdaRunner["lambda_processor<br/>local Lambda-style runner"]
    StandaloneStream --> StandaloneWorker["standalone_consumer<br/>long-running worker"]

    LambdaRunner --> Pipeline["message_pipeline<br/>ConcurrentMessagePipeline"]
    StandaloneWorker --> Pipeline

    Pipeline --> Processor["HTTP processor<br/>dashboard_server /process"]
    Pipeline --> Idempotency["Redis processed-message store"]
    Pipeline --> Telemetry["JSONL telemetry files"]

    Telemetry --> Dashboard["dashboard_server<br/>Svelte SSR dashboard"]
```

## Workspace Layout

| Path | Purpose |
| --- | --- |
| `crates/message_pipeline` | Shared queue, processing, idempotency, telemetry, and dashboard domain logic. |
| `apps/lambda_processor` | AWS Lambda SQS handler plus a Redis Stream local runner for the same flow. |
| `apps/standalone_consumer` | Long-polling worker that can consume from AWS SQS or Redis Streams. |
| `apps/dashboard_server` | Axum server with `/process`, `/health`, and a server-rendered dashboard. |
| `apps/stream_seeder` | Local utility that inserts test messages into both Redis Streams. |
| `var/telemetry` | Local JSONL telemetry output consumed by the dashboard. |

## Processing Flow

1. A queue implementation receives a batch of `QueueMessage` values.
2. The shared pipeline records a `received` telemetry event.
3. The idempotency store checks whether the message id has already succeeded for the current approach.
4. New messages are sent to the configured processor.
5. Successful messages are marked as processed, acknowledged, and recorded as succeeded.
6. Failed messages are not marked as processed, so they remain eligible for retry.
7. The dashboard reads telemetry from both approaches and calculates throughput, wait time, failure rate, duplicate skips, and recent events.

## Local Run

Start the containers:

```sh
docker compose up -d --build
```

Build the dashboard renderer:

```sh
docker exec -i sqs-poc-main sh -lc "cd apps/dashboard_server/frontend && npm ci && npm run build"
```

Run the dashboard server:

```sh
docker exec -i sqs-poc-main cargo run -p dashboard_server
```

In separate terminals, seed and consume messages:

```sh
docker exec -i sqs-poc-main cargo run -p stream_seeder
docker exec -i sqs-poc-main cargo run -p lambda_processor
docker exec -i sqs-poc-main cargo run -p standalone_consumer
```

Open `http://localhost:8080` to view the dashboard.

## Configuration

The default Docker Compose environment uses Redis Streams so the project can run without AWS credentials. The runtime can be pointed at AWS by setting `RUNTIME=aws` and the relevant queue environment variables.

| Variable | Default | Used by |
| --- | --- | --- |
| `RUNTIME` | `redis` | `lambda_processor`, `standalone_consumer` |
| `REDIS_URL` | `redis://redis:6379` | local queues and idempotency |
| `PROCESSOR_ENDPOINT` | `http://main:8080/process` | both processors |
| `DASHBOARD_BIND_ADDRESS` | `0.0.0.0:8080` | dashboard server |
| `LAMBDA_REDIS_STREAM` | `lambda_messages` | Lambda-style local runner and seeder |
| `STANDALONE_REDIS_STREAM` | `standalone_messages` | standalone worker and seeder |
| `SEED_MESSAGE_COUNT` | `25` | stream seeder |
| `LAMBDA_TELEMETRY_PATH` | `var/telemetry/lambda.jsonl` | Lambda-style telemetry |
| `STANDALONE_TELEMETRY_PATH` | `var/telemetry/standalone.jsonl` | standalone telemetry |
| `SQS_QUEUE_URL` | empty | standalone AWS SQS mode |

## Verification

Run the project checks inside the container:

```sh
docker exec -i sqs-poc-main cargo fmt --all -- --check
docker exec -i sqs-poc-main cargo clippy --workspace --all-targets -- -D warnings
docker exec -i sqs-poc-main cargo test --workspace
docker exec -i sqs-poc-main sh -lc "cd apps/dashboard_server/frontend && npm run build && npm run test:ssr"
```

## Design Notes

### Why Redis Streams Locally?

The project is about message-processing behavior, not AWS setup ceremony. Redis Streams provide local consumer groups, blocking reads, acknowledgements, and durable-ish stream entries, which makes them a useful stand-in for exercising the same queue contracts without requiring cloud credentials.

### Why a Shared Pipeline?

The comparison is only meaningful if the two approaches share the same processing rules. Runtime-specific code is kept at the edges, while the core pipeline owns duplicate detection, telemetry, acknowledgement, and failure behavior.

### Why JSONL Telemetry?

JSONL keeps the observability path simple and inspectable. Each event is append-only, easy to parse, and good enough for a PoC dashboard while still modeling the kind of event stream that could later move to OpenTelemetry, CloudWatch, Kafka, or a database-backed analytics store.

## Current Scope

This is a proof of concept rather than a complete production platform. It focuses on correctness and comparability around queue consumption. Production hardening would likely add dead-letter queue policies, richer retry classification, structured tracing propagation, persistent dashboard storage, deployment manifests, and load-test automation.

## Engineering Highlights

- Rust workspace with focused binaries and a reusable library crate.
- Trait-based queue and processor boundaries for testability.
- Async processing with explicit concurrency limits.
- Idempotency store abstraction with Redis and in-memory implementations.
- Unit tests around duplicate handling, failure behavior, concurrency bounds, telemetry writes, and dashboard metrics.
- Full local environment captured in Docker Compose.
