# Agent Brief and Decision Record

This file records the Day 2 and Day 3 working briefs, the deliberate deviations, and the verification evidence. It is a normalized transcription of the session brief, not a claim of verbatim wording.

## Day 2 brief (normalized)

Build the first real increment of the capstone monorepo: a correct, understandable **bounded HTTP ingestion service** in Java 21.

Required behavior:

- Immutable, validated `EventPayload`.
- Bounded, non-blocking admission queue.
- Configurable worker count and queue capacity.
- Observable queue and processing counters.
- Explicit overload behavior.
- Graceful shutdown with a bounded deadline.
- A virtual-thread vs platform-thread benchmark.
- Real tests and documentation; no fabricated results.
- Commit only after verification, with:
  `feat(ingestion): implement bounded java 21 ingestion service`

Required statuses:

| Status | Meaning |
|---|---|
| `202` | Event was admitted to the in-memory queue only |
| `400` | Malformed JSON, empty body, invalid Content-Length, or invalid timestamp syntax |
| `413` | Request body exceeded the limit, including chunked bodies |
| `415` | Unsupported Content-Type/Content-Encoding |
| `422` | Field/schema validation failed |
| `503` | Queue full or service stopping |

Constraints from the brief:

- Use only the host today. No Docker, Kafka, Redis, MySQL, Flink, Iceberg, Paimon, Trino, Qdrant, LLM/MCP, Kubernetes, or durable store.
- Enforce the body limit while reading; do not trust `Content-Length` alone.
- Do not claim 202 means persisted or processed.
- Admission and shutdown must be atomic: no event may enter after `STOPPING`.
- Workers drain after admission closes; shutdown must have a deadline and must report remaining events on forced stop.
- Explain why records are shallowly immutable and how mutable `JsonNode` payloads are copied.
- Write architecture and learning docs with actual, not invented, results.

The original brief mentioned Spring Boot/MVC/Tomcat. The user explicitly chose a minimal Java 21 stack instead; that is the main deviation below.

## Deliberate deviations

| # | Brief / default expectation | Implemented decision | Why | Consequence |
|---|---|---|---|---|
| 1 | Spring Boot + MVC + Tomcat | Java 21 + Maven + JDK `com.sun.net.httpserver.HttpServer` | Keep the ingestion hot path small; keep lifecycle/admission control explicit; avoid framework magic in a learning increment | No Spring DI, MVC, Actuator, or embedded Tomcat; HTTP/1.1 only; manual routing |
| 2 | Use the full 15-day stack | Host-only, in-memory increment | The brief explicitly scoped Day 2 to one host and no infrastructure | No durability; process crash loses queued events |
| 3 | Spring lifecycle hooks | One explicit JVM shutdown hook + `IngestionRuntime.shutdown()` | One code path for SIGTERM/SIGINT and programmatic shutdown | Must manually coordinate HTTP server, executor, workers, latch |
| 4 | Tomcat thread pool / virtual threads | JDK virtual-thread-per-task HTTP executor | Request handlers are I/O-like and mostly wait; virtual threads avoid a large platform request pool | JDK `HttpServer` is not a production HTTP edge; no TLS/HTTP2 |
| 5 | Benchmark with JMH (if available) | Standalone Java benchmark with no dependencies | Keeps the tool runnable on the host with only `javac`/`java`; transparent methodology | Not a statistically rigorous JMH benchmark; results are indicative |
| 6 | “Log successful processing” | `LoggingEventProcessor` logs metadata at INFO | Makes the placeholder visibly process events; payload is never logged | Noisy at high volume; real processor should use metrics/sampling |
| 7 | One generic validation response | Two-step JSON validation: `readTree` → schema checks → `EventPayload` | Gives precise 422 field errors while mapping malformed syntax/timestamps to 400 | Two passes over the JSON tree; acceptable for the current size limits |
| 8 | Treat `payload` as opaque | Enforce serialized byte size and nesting depth | Prevents a small HTTP body from becoming a large normalized/persisted payload | Payload size is measured after Jackson serialization; whitespace-normalized |
| 9 | Unknown fields could be ignored | Unknown fields are rejected with 422 | Explicit contract; catches typos | Future schema evolution needs a versioning/allowlist strategy |
| 10 | Queue full could block | Non-blocking `offer`; return 503 with `Retry-After: 1` | Bounded latency and fast backpressure; no HTTP handler hangs on admission | Client must retry; no per-client fairness |
| 11 | Shutdown could wait forever | Bounded HTTP grace, executor cleanup, drain deadline, forced interrupt | Prevents a stuck worker from blocking process termination | In-flight/queued events can be lost on forced stop; state is `FORCED_STOP` |
| 12 | Health may be trivial | `/healthz` exposes queue counters and state | Makes overload/drain behavior observable in demos | Counters are process-local, not Prometheus metrics |

## Acceptance criteria mapping

| Requirement | Evidence |
|---|---|
| Immutable validated event | `EventPayload`, `EventPayloadTest` (deep-copy and invariant tests) |
| Bounded queue | `BoundedEventQueue`, `BoundedEventQueueTest` (capacity + concurrent admission invariant) |
| Configurable workers/queue/limits | `IngestionConfig`, `IngestionConfigTest`, README table |
| Queue/processing metrics | `QueueSnapshot`, `/healthz`, `HttpApiIntegrationTest` |
| Overload behavior | `EventAdmissionService`, queue-full integration test (`503`, `Retry-After: 1`) |
| Atomic admission close | `IngestionLifecycle`, `EventAdmissionServiceTest` in-flight lock test |
| Graceful drain | `EventWorkerPool`, `IngestionRuntimeTest` normal-drain test |
| Bounded forced stop | `EventWorkerPoolTest`, `IngestionRuntimeTest` forced-stop tests; `FORCED_STOP` + remaining count |
| Body limit during read | `BoundedBodyReader`, declared-length and chunked `413` integration tests |
| Status mapping | `HttpApi`, 17 HTTP integration tests |
| Virtual threads verified | `X-Request-Thread-Virtual: true` integration test, plus benchmark |
| Actual documentation | This file, architecture, learning, status, and tool README |

## Verification record

All observations below are from actual local runs on **2026-11-16**, Java **21.0.12.1**, Maven **3.10.0**, Linux 7.2.9, 4 available processors.

### Build and tests

```bash
mvn clean verify
```

Observed final test summary:

```text
Tests run: 51, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

Test groups:

| Test class | Tests |
|---|---:|
| `HttpApiIntegrationTest` | 17 |
| `IngestionRuntimeTest` | 2 |
| `IngestionConfigTest` | 3 |
| `EventPayloadTest` | 5 |
| `BoundedEventQueueTest` | 5 |
| `EventAdmissionServiceTest` | 5 |
| `EventValidatorTest` | 11 |
| `EventWorkerPoolTest` | 3 |

### Executable JAR smoke test

Command shape:

```bash
java -jar services/ingestion-service/target/ingestion-service.jar
```

Smoke configuration: port 18080, queue capacity 1, one worker, 2 s simulated processing, max body 512 bytes, max payload 256 bytes, HTTP grace 2 s, drain deadline 8 s.

Observed:

```text
startup_ms=880
rss_kib=82536
valid_status=202
malformed_status=400
invalid_field_status=422
oversized_status=413
unsupported_type_status=415
queue_second_status=202
queue_full_status=503
queue_full_retry_after=1
process_exit_status=143
shutdown_ms=3953
health_after_full={"status":"RUNNING","queueSize":1,"queueCapacity":1,"offeredCount":3,"acceptedCount":2,"rejectedCount":1,"processedCount":0,"failedCount":0,"shutdownRejectedCount":0}
```

SIGTERM shutdown log excerpt:

```text
shutdown started: state=RUNNING queueSize=1 accepted=2 processed=0 failed=0
HTTP server stopped: graceSeconds=2
worker drain complete: drained=true terminated=true remaining=0 processed=2 failed=0
shutdown drained: remainingEvents=0 processed=2 failed=0
shutdown complete: state=TERMINATED
```

`process_exit_status=143` is the shell's SIGTERM status; the JVM shutdown hook still completed and reached `TERMINATED`. Startup was measured by polling `/healthz` every 50 ms, so it is an upper-bound-ish measurement. RSS was sampled with `ps` shortly after readiness. The shutdown duration includes two accepted events with 2 s simulated processing each.

### Benchmark

Command:

```bash
./tools/virtual-thread-benchmark/run.sh --tasks=20000 --block-ms=10 --platform-threads=200 --runs=3 --warmup=1
```

Measured medians:

| Mode | Median wall | Median throughput | Median p99 |
|---|---:|---:|---:|
| Platform pool (200 threads) | 1,070.7 ms | 18,679 tasks/s | 1,040.90 ms |
| Virtual thread per task | 85.8 ms | 233,002 tasks/s | 85.54 ms |

Full per-run data and interpretation are in [docs/learning/day-02.md](docs/learning/day-02.md). This is sleep-based work, not CPU-bound work, and not a load test of the HTTP service.

## Commit policy

The Day 2 commit was created only after the build, tests, JAR smoke test, and benchmark above. Intended commit message:

```text
feat(ingestion): implement bounded java 21 ingestion service
```

## Follow-ups (not part of Day 2)

- Durable transport (Kafka) and an outbox/idempotency strategy.
- Real metrics (Micrometer/Prometheus) and request IDs.
- Authentication/authorization, TLS, per-client rate limits.
- Schema/versioning and deduplication policy (Day 3 adds MySQL event-ID uniqueness; transport-level dedupe is still future).
- Load testing with a real HTTP tool and service-level SLOs.
- Replace the JDK HTTP edge or harden it if the project moves beyond a local capstone.
- Connect the ingestion contract to the future stream/lakehouse/AI investigation stages.

## Day 3 brief (normalized)

Add the smallest compatible persistence/admission increment:

- MySQL 8.0/InnoDB remains the durable source of truth for committed events and incidents.
- Flyway-managed schema, HikariCP with configurable pool/timeout, no committed secrets.
- Event IDs are durable idempotency keys; duplicate IDs do not create duplicate rows.
- Incident transitions use a non-null optimistic version; zero affected rows is a conflict.
- Redis 7 Lua sliding-window limiter: server `TIME`, per-tenant key, unique request member, prune/count/reject-or-add/expire atomically.
- Existing `POST /events` maps quota denial to `429`; Redis outage is fail-closed by default and explicit.
- No Kafka, lakehouse, AI, frontend, HA, exactly-once, or cross-system atomicity claim.

Deliberate decisions and deviations:

- Event persistence stays worker-side behind `EventProcessor`, so `202` remains bounded queue admission and is not made durable. MySQL is a source of truth only for committed rows.
- The limiter runs after validation and before queue admission. It uses event `source` as the tenant-like key because there is no authenticated tenant field; this is not a security boundary.
- The supplied repository had no Compose file, schema, incident model, or Redis client. The increment adds a local `db` profile, Flyway schema, and the explicit libraries rather than assuming hidden infrastructure.
- Incidents have `service_name` and a service/time index because the repository now has a real `findRecentByService` query. No `incident_events` or `audit_logs` table is added without a contract.
- Redis `SET NX PX` is not used as a persistence dedup gate. MySQL primary-key uniqueness is the durable guard.
- `429` counts as an HTTP admission rejection; it does not mean MySQL rejected or persisted the event.
- The default quota is 100 per source per 1-second Redis window; this is a local default, not a capacity claim.

Verification is recorded in [docs/project-status.md](docs/project-status.md) and [docs/learning/day-03.md](docs/learning/day-03.md). The Day 2 brief and measurements above are historical and remain unchanged.
