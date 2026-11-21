# Distributed AI Event & Incident Intelligence Platform

A 15-day capstone monorepo with two resume projects:

1. **Distributed AI incident platform**: event ingestion, incident correlation, lakehouse analytics, and an AI-assisted investigation workflow.
2. **Rust LSM-tree key-value engine**: a storage engine written from first principles.

The repository is being built in small, verifiable daily increments. The current increment is **Day 2: bounded HTTP ingestion**.

> **202 means queued only.** The Day 2 service stores accepted events in a bounded in-memory queue. It is not durable, not deduplicated, and not processed by Kafka or a database yet.

## Current status

Verified on 2026-11-21 with Java 21.0.12.1 on a 4-core Linux host (the virtual-thread microbenchmark was measured 2026-11-16 and was not rerun in this increment):

- `mvn clean verify`: **66 tests, 0 failures, 0 errors, 0 skipped**.
- Executable shaded JAR: `services/ingestion-service/target/ingestion-service.jar`.
- HTTP request handling uses `Executors.newVirtualThreadPerTaskExecutor()`; processing remains a fixed platform-thread pool.
- `/healthz` exposes request/admission metrics and a fixed-bucket latency histogram.
- JAR smoke test: 202/400/422/413/415/503 responses, balanced request metrics, SIGTERM shutdown, final state `TERMINATED`.
- Bounded manual HTTP check: 300 measured requests, concurrency 16, all `202`; no saturation claim.
- Microbenchmark: 20,000 tasks, 10 ms blocking work, 200 platform threads, 3 measured runs (historical, not rerun).

See [docs/project-status.md](docs/project-status.md) for the exact verified/unverified split and raw measurements.

## Quick start

Requirements: JDK 21 and Maven 3.10+.

```bash
mvn clean verify
java -jar services/ingestion-service/target/ingestion-service.jar
```

In another terminal:

```bash
curl -i http://127.0.0.1:8080/healthz
```

Submit a valid event:

```bash
curl -i -X POST http://127.0.0.1:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "eventId": "evt-101",
    "eventType": "payment.failed",
    "timestamp": "2026-11-16T12:00:00Z",
    "source": "checkout-api",
    "payload": {"amount": 42, "currency": "USD"}
  }'
```

Expected:

```http
HTTP/1.1 202 Accepted
Content-Type: application/json; charset=utf-8

{"eventId":"evt-101","status":"QUEUED"}
```

## Configuration

All configuration is environment-driven. Defaults are explicit in `IngestionConfig`.

| Environment variable | Default | Meaning |
|---|---:|---|
| `INGESTION_PORT` | `8080` | HTTP port; `0` selects an ephemeral port |
| `INGESTION_BIND_ADDRESS` | `127.0.0.1` | Bind address; loopback keeps the unauthenticated listener host-only |
| `INGESTION_BACKLOG` | `1024` | TCP accept backlog |
| `INGESTION_QUEUE_CAPACITY` | `1000` | Bounded in-memory event queue capacity |
| `INGESTION_WORKER_COUNT` | `4` | Fixed platform-thread processing workers |
| `INGESTION_MAX_BODY_BYTES` | `65536` | Hard HTTP body ceiling, enforced while reading |
| `INGESTION_MAX_PAYLOAD_BYTES` | `32768` | Maximum serialized `payload` size |
| `INGESTION_MAX_PAYLOAD_DEPTH` | `32` | Maximum nesting depth of `payload` |
| `INGESTION_POLL_TIMEOUT_MS` | `250` | Worker queue poll timeout |
| `INGESTION_PROCESSING_DELAY_MS` | `0` | Placeholder processing delay for demos |
| `INGESTION_HTTP_GRACE_SECONDS` | `10` | `HttpServer.stop` grace for in-flight HTTP |
| `INGESTION_DRAIN_TIMEOUT_MS` | `8000` | Worker drain deadline before forced interrupt |
| `INGESTION_DEBUG_HEADERS` | `false` | Adds `X-Request-Thread-Virtual` for verification |

The listener binds to `127.0.0.1` by default. Set `INGESTION_BIND_ADDRESS` explicitly if a non-loopback interface is required; there is no authentication or TLS, so exposing it is a deliberate operator action.

The worst-case default shutdown path is bounded at roughly 22 seconds: 10 s HTTP grace, 2 s HTTP executor cleanup, 8 s worker drain, and up to 2 s forced worker cleanup.

## HTTP contract

| Status | When | Body |
|---|---|---|
| `202` | Validated event was offered to the bounded queue | `{"eventId":"...","status":"QUEUED"}` |
| `400` | Malformed JSON, empty body, invalid `Content-Length`, or invalid timestamp syntax | RFC 7807 `problem+json` |
| `404` | Unknown path | RFC 7807 `problem+json` |
| `405` | Wrong method for a known path | RFC 7807 `problem+json` with `Allow` |
| `413` | Body exceeded `INGESTION_MAX_BODY_BYTES`, including chunked requests | RFC 7807 `problem+json` |
| `415` | Unsupported `Content-Type` or non-identity `Content-Encoding` | RFC 7807 `problem+json` |
| `422` | Field-level validation failure | RFC 7807 `problem+json` with `errors[]` |
| `500` | Unexpected internal failure | RFC 7807 `problem+json` |
| `503` | Queue full (`Retry-After: 1`) or service stopping (`Retry-After: 5`) | RFC 7807 `problem+json` |

`GET /healthz` returns `200` while `RUNNING` and `503` while `STOPPING`, with queue counters, capacity, and `requestMetrics`.

### Request metrics

`requestMetrics` covers `/events` handlers. `/healthz`, unknown paths, and the
health request itself are excluded, so reading health does not change the
metrics it returns.

| Field | Definition |
|---|---|
| `requestsReceived` | `/events` requests that entered the handler, including wrong-method, malformed, invalid, oversized, queue-full, and stopping requests |
| `requestsAdmitted` | subset whose event was accepted by the bounded queue; incremented only after the non-blocking offer succeeds |
| `requestsRejected` | subset that did not reach queue admission, broken down in `rejectionsByReason` |
| `bytesRead` | request-body bytes actually read; headers and a declared oversized body rejected before reading are not counted |
| `inFlightRequests` | event handlers currently executing; an atomic gauge, not a counter |
| `requestLatency` | one observation per completed `/events` handler, from handler entry through exchange close |

Rejection reasons are `malformed_request`, `field_validation`,
`payload_too_large`, `unsupported_media_type`, `method_not_allowed`,
`queue_full`, `stopping`, `io_error`, and `internal_error`.

Latency is recorded in **microseconds**. The fixed bucket upper bounds are
inclusive: `100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000,
100_000, 250_000, 500_000, 1_000_000, 2_500_000, 5_000_000, 10_000_000` µs,
followed by an overflow bucket. `p50Micros`, `p95Micros`, and `p99Micros` are
estimates at bucket resolution; `-1` means the estimate is in overflow.

Counters use `LongAdder` where contention is expected. Concurrent `sum()`
values are not one atomic snapshot, so reason counts, rejected totals, and
histogram buckets can be briefly inconsistent while requests are completing.
The in-flight gauge uses `AtomicInteger`. The queue's `offeredCount` remains the
number of validated events that reached the offer boundary; `requestsAdmitted`
is the subset accepted. `processedCount` is a later worker state.

The accepted event shape is deliberately small: `eventId`, `eventType`, `timestamp`, `source`, and `payload`. Unknown fields are rejected with `422`. There is no schema registry, deduplication, or authentication yet. The Day 1 brief's `400`-for-invalid-fields wording is compared with this existing `422` refinement in [the Day 1 readiness audit](docs/day-01-readiness.md).

## Repository layout

```text
.
├── services/ingestion-service/     # Day 2 service: Java 21 + JDK HttpServer
├── tools/virtual-thread-benchmark/ # Standalone virtual vs platform thread benchmark
├── tools/http-ingestion-benchmark/ # Bounded host-only HTTP request-metrics check
├── docs/
│   ├── architecture/              # Design notes
│   ├── learning/                  # Walkthroughs, measurements and interview notes
│   ├── day-01-readiness.md        # Day 1 acceptance audit and one documented deviation
│   └── project-status.md          # Verified / unverified / not implemented
├── AGENT_PROMPT.md                # Brief, deviations and verification record
├── PROJECT_MODEL.md               # Product/architecture model and decisions
└── ROADMAP.md                     # 15-day plan; planned work is labelled planned
```

## Why minimal Java instead of Spring Boot?

The original Day 2 brief mentioned Spring Boot/MVC/Tomcat. The project deliberately uses Java 21 + Maven + the JDK's `com.sun.net.httpserver.HttpServer` instead:

- It keeps the ingestion hot path small and inspectable.
- It avoids bringing a framework lifecycle into a project whose main learning goal is admission control, backpressure, and shutdown ordering.
- It still uses virtual threads for HTTP request handling and platform threads for bounded processing.

This is a recorded deviation, not an unmentioned substitution. The trade-offs and consequences are in [PROJECT_MODEL.md](PROJECT_MODEL.md) and [AGENT_PROMPT.md](AGENT_PROMPT.md).

## Testing and benchmark

```bash
mvn clean verify
./tools/virtual-thread-benchmark/run.sh
./tools/http-ingestion-benchmark/run.sh
```

The virtual-thread benchmark is a microbenchmark of `Thread.sleep` work, not a service load test. It was not rerun in the 2026-11-21 metrics increment. On this 4-core host it measured:

| Mode | Median wall | Median throughput | Median p99 |
|---|---:|---:|---:|
| Platform pool (200 threads) | 1,070.7 ms | 18,679 tasks/s | 1,040.90 ms |
| Virtual thread per task | 85.8 ms | 233,002 tasks/s | 85.54 ms |

These numbers show the expected advantage for blocking, I/O-like work; they are **not** a claim that virtual threads make CPU-bound work faster. The full table, including all runs and caveats, is in [docs/learning/day-02.md](docs/learning/day-02.md).

The bounded HTTP check is a separate, reproducible admission-path check. It is
not a saturation benchmark. Actual 2026-11-21 run: 50 warmup requests at
concurrency 8, then 300 measured requests at concurrency 16, with a queue of
1,000 and four workers. All 300 measured responses were `202`; the service saw
350 received/admitted (warmup plus measured), zero rejected, zero in-flight at
the health read, and shut down to `TERMINATED` with `remainingEvents=0`.

| Measurement | p50 | p95 | p99 |
|---|---:|---:|---:|
| Client `curl` end-to-end | 8.854 ms | 17.644 ms | 21.841 ms |
| Service histogram (bucket estimate) | 5,000 µs | 10,000 µs | 50,000 µs |

The reported 297.5 requests/s is dominated by starting one short-lived `curl`
process per request; it is not service capacity. See the
[benchmark README](tools/http-ingestion-benchmark/README.md) for exact commands,
options, and limitations.

## Documentation

- [Architecture: Day 2 ingestion](docs/architecture/day-02-ingestion.md)
- [Learning: Day 2](docs/learning/day-02.md)
- [Day 1 readiness audit](docs/day-01-readiness.md)
- [Project status](docs/project-status.md)
- [Virtual-thread benchmark](tools/virtual-thread-benchmark/README.md)
- [Bounded HTTP benchmark](tools/http-ingestion-benchmark/README.md)
- [Project model](PROJECT_MODEL.md)
- [Roadmap](ROADMAP.md)

## What is intentionally absent

Kafka, Flink, Iceberg/Paimon, Trino, Qdrant, MySQL, Redis, Docker, Kubernetes, LLM calls, and durable storage are future work. Day 2 runs on one host with in-memory state only. `/healthz` exposes JSON counters and a latency histogram, but there is no Prometheus scrape endpoint, tracing, dashboard, or external metrics store.
