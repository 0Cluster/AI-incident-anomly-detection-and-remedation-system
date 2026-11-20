# Project Status

**Snapshot date:** 2026-11-20
**Current increment:** Day 2 — bounded HTTP ingestion
**Overall status:** Day 2 implemented and verified; Day 1 acceptance audited with one documented `422`-vs-`400` deviation; durable stream, lakehouse, AI investigation, and Rust engine remain planned.

This file separates what was actually verified from what is planned or unverified. Do not read a planned feature as implemented.

## 1. Verified today

Environment:

```text
openjdk version "21.0.12.1" 2026-08-18
Apache Maven 3.10.0
Linux 7.2.9-zen1-1-zen x86_64
4 available processors
```

### Build and test

Command:

```bash
mvn clean verify
```

Result:

```text
Tests run: 54, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

The shaded executable JAR is produced at:

```text
services/ingestion-service/target/ingestion-service.jar
```

The JDK `com.sun.net.httpserver` API works from the shaded JAR on the classpath without an extra `--add-modules` flag in this environment.

### HTTP behavior

Verified by `HttpApiIntegrationTest` (18 tests) and a JAR smoke test:

| Scenario | Observed |
|---|---|
| Valid event | `202`, body `{"eventId":"evt-101","status":"QUEUED"}` |
| Malformed JSON | `400` problem+json |
| Empty body | `400` |
| Invalid timestamp syntax | `400` |
| Missing/unknown/typed-wrong fields | `422` with `errors[]` |
| Payload over byte limit | `422` |
| Payload over depth limit | `422` |
| Declared oversized body | `413` |
| Chunked oversized body (no trusted Content-Length) | `413` |
| Body exactly at the configured limit | `202` |
| Body one byte over the configured limit | `413` |
| Default listener bind | `127.0.0.1` loopback |
| Unsupported Content-Type | `415` |
| Unsupported Content-Encoding | `415` |
| Queue full | `503`, `Retry-After: 1` |
| Shutting down | `503`, `Retry-After: 5` |
| Health while running | `200` with counters |
| Health while stopping | `503` with `status: STOPPING` |
| Wrong method | `405` with `Allow` |
| Unknown path | `404` |
| Virtual HTTP handler | `X-Request-Thread-Virtual: true` when debug headers are enabled |

The integration tests use an actual HTTP client and actual server sockets; they are not controller-only mocks.

The Day 1 brief asked for `400` on invalid required fields. The existing Day 2 contract returns `422` for schema validation and keeps `400` for malformed syntax/timestamps. That deviation and its rationale are recorded in [day-01-readiness.md](day-01-readiness.md).

### Concurrency and shutdown

Verified by deterministic latch-based tests:

- Concurrent offers never exceed capacity and preserve `offered = accepted + rejected`.
- An admission already holding the read lock completes its offer; shutdown waits for it before publishing `STOPPING`.
- No admission is accepted after `STOPPING`; it increments `shutdownRejectedCount`.
- Normal drain processes accepted events and reaches `TERMINATED`.
- Forced deadline reaches `FORCED_STOP`, reports remaining events, and terminates after interrupting workers.
- Runtime shutdown is idempotent.
- The listener is closed after shutdown.

### Earlier JAR smoke observations (2026-11-16)

This was one smoke run, not a load test. A later loopback/entry-point alignment smoke run is recorded in [day-01-readiness.md](day-01-readiness.md).

Configuration: port 18080, queue capacity 1, one worker, 2 s simulated processing, max body 512 bytes, max payload 256 bytes, HTTP grace 2 s, drain deadline 8 s.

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
```

The SIGTERM shutdown log ended with:

```text
worker drain complete: drained=true terminated=true remaining=0 processed=2 failed=0
shutdown drained: remainingEvents=0 processed=2 failed=0
shutdown complete: state=TERMINATED
```

`process_exit_status=143` is the shell's SIGTERM status; the hook completed. Startup was measured by polling `/healthz` every 50 ms, so 880 ms is not a precise JVM startup benchmark. RSS was sampled shortly after readiness.

### Benchmark

Command:

```bash
./tools/virtual-thread-benchmark/run.sh --tasks=20000 --block-ms=10 --platform-threads=200 --runs=3 --warmup=1
```

Medians on the four-core host:

| Mode | Median wall | Median throughput | Median p99 |
|---|---:|---:|---:|
| Platform pool (200 threads) | 1,070.7 ms | 18,679 tasks/s | 1,040.90 ms |
| Virtual thread per task | 85.8 ms | 233,002 tasks/s | 85.54 ms |

All per-run values, including the slower first virtual run, are in [learning/day-02.md](learning/day-02.md). This is a sleep-based microbenchmark, not a service load test and not a CPU-bound claim.

## 2. Unverified or not yet measured

These are important non-claims:

- **No service-level load test.** Queue saturation, HTTP throughput, sustained p99, and behavior under real network concurrency are not measured.
- **No crash/recovery test.** The queue is in memory; process death loses accepted events.
- **No multi-instance test.** There is no coordination, partitioning, or shared queue.
- **No TLS or authentication test.** The HTTP server has neither.
- **No large-payload fuzzing or property-based testing.** Limits and parser constraints are tested by examples.
- **No Windows/macOS verification.** The observed environment is Linux.
- **No production HTTP edge validation.** The JDK `HttpServer` is suitable for this learning increment, not a hardened public ingress.
- **No durable delivery semantics.** A future Kafka path needs retry, idempotency, ordering, and replay decisions.
- **No real AI, retrieval, lakehouse, or Rust engine behavior yet.** Those are planned increments.
- **No long-running soak test or memory-leak test.** Only short runs and the microbenchmark were performed.
- **No security review.** There is no auth, rate limiting per client, request size accounting per tenant, or CORS policy.

## 3. Not implemented

| Area | Status | Notes |
|---|---|---|
| Durable queue / Kafka | Not implemented | Day 2 queue is process-local only |
| Stream processing / Flink | Not implemented | Planned |
| Iceberg/Paimon lakehouse | Not implemented | Iceberg + Trino baseline; Paimon stretch |
| Trino queries | Not implemented | Planned |
| Qdrant retrieval | Not implemented | Planned |
| Groq/LLM investigation | Not implemented | Offline mock fallback is planned with it |
| MySQL/Redis | Not implemented | Not needed for Day 2 |
| Docker/Kubernetes | Not implemented | Explicitly out of scope today |
| Rust LSM engine | Not implemented | Separate future resume project |
| Authentication/TLS | Not implemented | Known limitation |
| Prometheus/tracing | Not implemented | Counters only |
| Deduplication | Not implemented | Duplicate event IDs are accepted |
| Dead-letter/retry | Not implemented | Failed events are counted and lost |

## 4. Known limitations and risks

1. **Lost events on crash.** `202` does not survive process termination. This is the biggest semantic limitation and must be fixed by durable transport before calling the pipeline reliable.
2. **Queue-full handling is client-dependent.** `503`/`Retry-After` is correct backpressure, but a naive client can still hammer the service. Per-client fairness is absent.
3. **No deduplication.** Retries can create duplicate events. The future transport must define idempotency.
4. **Single process, single host.** No partitioning, replication, or failover.
5. **No auth/TLS.** Bind exposure must be controlled by the environment; do not expose this service publicly as-is.
6. **Logging volume.** `LoggingEventProcessor` logs every successful event at INFO as a demo choice. A real processor should use metrics/sampling.
7. **The JDK HTTP server is minimal.** No HTTP/2, TLS, advanced connection management, or framework ecosystem.
8. **Metrics are process-local snapshots.** They reset on restart and are not scraped by Prometheus.
9. **Timestamp policy is strict.** Only ISO-8601 instants are accepted; locale-specific or numeric timestamps get 400.
10. **Payload-size semantics are serialization-dependent.** The limit is measured after Jackson serialization, not on raw whitespace.
11. **Forced stop requires cooperative processors.** The deadline bounds the wait, but a processor that ignores interruption can keep a non-daemon worker alive; Java cannot safely kill it. The documented contract is that processors honor interrupts.
12. **New connections after listener stop may be refused.** `HttpServer.stop` closes the listener; `503` stopping responses are available while `STOPPING` and the listener is still accepting. A connection that arrives after listener shutdown can be refused instead of receiving a problem body.

## 5. Day 2 acceptance checklist

| Requirement | Status |
|---|---|
| Immutable validated event | Done |
| Bounded queue | Done |
| Configurable workers | Done |
| Queue metrics | Done |
| Overload behavior | Done |
| Graceful bounded shutdown | Done |
| Virtual vs platform benchmark | Done, with methodology and caveats |
| Bodies enforced while reading | Done, including chunked test |
| 202 means queued only | Done and documented |
| Admission/shutdown atomicity | Done and tested |
| Real docs/results | Done |
| Commit after verification | Required; initial Day 2 commit created after this verification |

## 6. Reproduce the verification

```bash
mvn clean verify
./tools/virtual-thread-benchmark/run.sh
```

For a quick JAR check:

```bash
java -jar services/ingestion-service/target/ingestion-service.jar
curl -i http://127.0.0.1:8080/healthz
```

Use SIGHUP/SIGTERM semantics appropriate to your shell; `Ctrl-C` sends SIGINT and should trigger the same hook. A hard `SIGKILL` cannot drain.

## 7. Next action

Before adding Kafka, write the durable delivery contract:

- event key and partition strategy,
- retry/backoff and idempotency policy,
- what `202` will mean after producer acknowledgment,
- how failed processing is retried or dead-lettered,
- what metrics prove consumer lag and delivery health.

Do not weaken the current `QUEUED` wording until durability actually exists.
