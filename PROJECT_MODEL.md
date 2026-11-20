# Project Model and Architecture Decisions

## Vision

Build a portfolio-quality **Distributed AI Event and Incident Intelligence Platform** that demonstrates the full path from raw operational events to an AI-assisted incident investigation:

```text
events -> bounded ingestion -> durable stream -> processing/correlation
       -> lakehouse tables -> SQL/analytics -> incident context -> AI investigation
```

A second resume project, a Rust LSM-tree key-value engine, lives in the same 15-day capstone but is built in later increments. Day 2 is only the first stage of the platform: bounded, observable ingestion.

## What the platform is for

The target user is an on-call engineer or platform team facing a flood of events:

- payments fail,
- latency spikes,
- deployments change,
- downstream errors fan out.

The platform should ingest those events safely, preserve enough context to correlate them, and support an investigation workflow that explains what changed and what to inspect next. The AI layer must be grounded in retrieved evidence, not allowed to invent incident facts.

## The two resume projects

### Project A: Distributed AI incident platform

Planned capabilities, in order:

1. **Bounded ingestion** (implemented Day 2): validate and admit events without allowing overload to become unbounded memory growth.
2. **Durable transport and processing** (planned): Kafka-backed intake, stream processing, deduplication, windows/correlation.
3. **Lakehouse analytics** (planned): Iceberg-based tables queried through Trino; Paimon is a stretch option, not the baseline.
4. **Incident correlation and detection** (planned): normalize signals into incident candidates with evidence.
5. **AI investigation** (planned): Groq-backed generation with a mandatory offline mock fallback; retrieval and report generation with guarded and fast modes measured separately.
6. **Operational hardening** (planned): observability, security boundaries, load tests, failure drills.

### Project B: Rust LSM-tree key-value engine

Planned later: memtable, WAL, SSTable, compaction, bloom filters, snapshots, recovery, and benchmarks. It is intentionally not mixed into the Day 2 Java service.

## Day 2 architecture model

```text
                       +--------------------------------------+
                       |        IngestionRuntime              |
                       |                                      |
HTTP request  -------> |  HttpApi (JDK HttpServer)            |
                       |    |                                 |
                       |    +--> content-type/encoding checks |
                       |    +--> bounded body reader          |
                       |    +--> Jackson readTree             |
                       |    +--> EventValidator (422/400)     |
                       |    +--> EventPayload (deep copy)     |
                       |    +--> EventAdmissionService        |
                       |             |                        |
                       |             v                        |
                       |   IngestionLifecycle read lock       |
                       |             |                        |
                       |   BoundedEventQueue (offer)          |
                       |             |                        |
                       |             v                        |
                       |   fixed platform worker pool         |
                       |   (EventProcessor placeholder)       |
                       |                                      |
                       |  shutdown hook -> STOPPING -> drain   |
                       +--------------------------------------+
```

Key in-memory components:

- `HttpApi`: status mapping, RFC 7807 responses, health endpoint.
- `BoundedBodyReader`: byte-counting body reader that never trusts `Content-Length` alone.
- `EventValidator`: exact fields, scalar limits, timestamp syntax, payload byte/depth limits.
- `EventPayload`: immutable record with defensive deep copies of mutable Jackson trees.
- `IngestionLifecycle`: fair read/write lock coordinating admission and shutdown.
- `BoundedEventQueue`: non-blocking bounded `ArrayBlockingQueue` plus counters.
- `EventAdmissionService`: the only path from validated HTTP input to the queue.
- `EventWorkerPool`: fixed platform-thread consumers with a synchronous handoff (no task backlog); drains after admission closes.
- `IngestionRuntime`: wiring, HTTP executor, shutdown hook, bounded shutdown sequence.

## Correctness invariants

1. **No unbounded admission**: the queue has a fixed capacity and `offer` never waits.
2. **No admission after `STOPPING`**: shutdown takes the write lock; admissions that already hold the read lock either finish their offer before STOPPING is published or are rejected. In-flight admission cannot be “half-accepted.”
3. **Admission counters are consistent**: every snapshot satisfies
   `offered = accepted + rejected`.
4. **202 is not durability**: `QUEUED` means the event is in the process-local bounded queue. A crash loses it.
5. **Body ceiling is real**: bytes are counted while reading; `Content-Length` is only a fast-path check. Chunked requests are covered.
6. **Payload is not retained by reference**: `JsonNode` is mutable, so the record deep-copies on ingest and on access.
7. **Shutdown is bounded**: HTTP grace, executor cleanup, worker drain, and forced cleanup all have time limits.
8. **Payload contents are not logged**: logs use IDs and metadata; `toString` omits payload values.
9. **Failed processing does not kill the worker**: an `EventProcessor` exception increments `failedCount`; the worker continues.
10. **Forced stop is visible**: if the drain deadline expires, the final state is `FORCED_STOP` and remaining queued events are reported.
11. **Loopback by default**: the unauthenticated HTTP listener binds to `127.0.0.1`; exposing another interface requires an explicit configuration change.

## Technology decisions

| Area | Day 2 decision | Status | Reason |
|---|---|---|---|
| Language/runtime | Java 21 | Implemented | Records, pattern switches, virtual threads, modern HTTP client in tests |
| Build | Maven multi-module | Implemented | Standard, reproducible, simple CI story |
| HTTP | JDK `com.sun.net.httpserver.HttpServer` | Implemented | Minimal, explicit, low-overhead learning stack; overrides the brief's Tomcat default |
| JSON | Jackson 2.23 + JSR-310 | Implemented | Mature tree model, strict configuration, ISO-8601 `Instant` support |
| Validation | Explicit validator + two-step parse | Implemented | Clear 400 vs 422 distinction and field-level errors |
| Queue | `ArrayBlockingQueue` | Implemented | Bounded, non-blocking `offer`, simple to reason about |
| Workers | Fixed platform-thread pool | Implemented | Processing concurrency is explicitly capped |
| HTTP concurrency | Virtual-thread-per-task executor | Implemented | I/O-like request handling without a large platform pool |
| Logging | SLF4J + Logback | Implemented | Standard, no framework lifecycle |
| Tests | JUnit 5 + AssertJ | Implemented | Fast unit tests, real HTTP integration tests, deterministic latches |
| Durable stream | Kafka | Planned | Needed after Day 2; explicitly out of scope today |
| Processing | Flink or equivalent | Planned | Stream correlation/windowing is future work |
| Lakehouse | Iceberg + Trino (Paimon stretch) | Planned | Queryable analytical history |
| Retrieval | Qdrant | Planned | Evidence retrieval for AI investigation |
| AI | Groq + offline mock fallback | Planned | Real demo path plus deterministic/offline fallback |
| Rust engine | LSM-tree KV store | Planned | Separate resume project, later days |

### The Spring Boot override

The original Day 2 brief expected Spring Boot/MVC/Tomcat. The user selected a minimal Java 21 + Maven + JDK `HttpServer` implementation instead. This is a deliberate architectural choice, not an accidental omission:

- The learning objective is admission/shutdown concurrency and bounded overload handling, not framework configuration.
- A smaller stack makes lifecycle ordering and thread ownership explicit and reviewable.
- It demonstrates Java 21 features directly (records, virtual threads, JDK HTTP server).
- The cost is that this is not a production HTTP edge: no TLS, no HTTP/2, no framework ecosystem, and more manual plumbing.

The decision should remain visible in review. If the platform later needs a hardened edge, the HTTP adapter can be replaced while keeping the queue/lifecycle/worker model.

## Scope discipline

Day 2 intentionally does **not** include:

- Kafka, Flink, Iceberg, Paimon, Trino, Qdrant, MySQL, Redis, Docker, or Kubernetes.
- Durable storage, replication, exactly-once delivery, or replay.
- Authentication, authorization, TLS, per-tenant quotas, or schema registry.
- LLM calls or MCP tools.
- A production-grade metrics/tracing stack.

These are future increments, not hidden claims. See [ROADMAP.md](ROADMAP.md) and [docs/project-status.md](docs/project-status.md).

## Performance philosophy

Performance claims are measured, not asserted:

- The service uses virtual threads for HTTP request handling and a bounded platform-thread pool for processing.
- The Day 2 benchmark compares both concurrency models on blocking `Thread.sleep` work.
- Results are reported with percentiles, CPU, approximate heap delta, and caveats.
- The benchmark shows an advantage for virtual threads on sleep-based work; it does **not** claim virtual threads are universally faster. CPU-bound work is different.
- A future service-level load test must measure HTTP throughput, queue saturation, p99 latency, and forced-stop behavior separately.

## Event contract

Accepted JSON shape:

```json
{
  "eventId": "evt-101",
  "eventType": "payment.failed",
  "timestamp": "2026-11-16T12:00:00Z",
  "source": "checkout-api",
  "payload": {"amount": 42, "currency": "USD"}
}
```

Rules:

- All five fields are required.
- Unknown fields are rejected.
- `eventId`, `eventType`, and `source` are non-blank strings up to 128 characters.
- `timestamp` must be an ISO-8601 instant.
- `payload` may be any JSON value except JSON `null`; it is bounded by serialized bytes and nesting depth.
- Duplicate JSON keys are not detected; Jackson's last value wins. There is no deduplication by `eventId`.

This contract is intentionally strict for Day 2. Schema evolution, compatibility, and a dedupe policy come with durable transport.

## Next model steps

1. Make the queue boundary replaceable by a durable transport adapter.
2. Add idempotency and replay semantics before claiming reliable delivery.
3. Add service-level load tests and real metrics.
4. Connect incident correlation and AI investigation only after the evidence path is trustworthy.
5. Keep the Rust LSM project a separate, clearly scoped engine rather than an unmaintained sidecar.
