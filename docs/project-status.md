# Project Status

**Snapshot date:** 2026-11-21
**Current increment:** Day 2 — bounded HTTP ingestion, virtual-thread request executor, request metrics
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
Tests run: 66, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

The shaded executable JAR is produced at:

```text
services/ingestion-service/target/ingestion-service.jar
```

The JDK `com.sun.net.httpserver` API works from the shaded JAR on the classpath without an extra `--add-modules` flag in this environment.

New coverage in this increment:

| Test class | Tests | What it protects |
|---|---:|---|
| `LatencyHistogramTest` | 5 | Empty state, inclusive microsecond boundaries, known bucket quantiles, overflow, negative input |
| `MetricsCollectorTest` | 5 | Received/admitted/rejected separation, named rejection reasons, bytes, in-flight balance, concurrent counter updates |
| `HttpApiIntegrationTest` | 20 | Existing status contract plus metrics after valid, malformed, validation, oversized, queue-full, stopping, and 32 concurrent requests |

### HTTP behavior

Verified by `HttpApiIntegrationTest` (20 tests) and a JAR smoke test:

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

### Request executor and metrics

The HTTP executor is now exactly `Executors.newVirtualThreadPerTaskExecutor()`.
The processing pool remains fixed at `INGESTION_WORKER_COUNT` platform threads.
The shutdown order is unchanged: stop the HTTP server, then shut down the HTTP
executor, then drain the workers within the configured deadline.

`GET /healthz` now includes a `requestMetrics` object for `/events` handlers.
Health requests, unknown paths, and the health response itself are excluded.

| Field | Verified behavior |
|---|---|
| `requestsReceived` | Counts every `/events` handler attempt, including wrong method and invalid bodies |
| `requestsAdmitted` | Incremented only after the bounded queue's non-blocking offer succeeds |
| `requestsRejected` | Counts non-admitted event requests; the queue-full integration test proves the rejected request is not also admitted |
| `bytesRead` | Counts actual body bytes; a declared oversized body rejected before reading reports zero |
| `inFlightRequests` | `AtomicInteger` gauge; tests prove it returns to zero on success and error paths |
| `rejectionsByReason` | Named counters for malformed, validation, oversized, media type, method, queue-full, stopping, I/O, and internal errors |
| `requestLatency` | One observation per completed `/events` handler; microseconds; fixed finite buckets plus overflow |

The fixed upper bounds are `100, 250, 500, 1_000, 2_500, 5_000, 10_000,
25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 2_500_000, 5_000_000,
10_000_000` microseconds. Bucket bounds are inclusive; p50/p95/p99 are
bucket-resolution estimates, and `-1` denotes an estimate in overflow.
`LongAdder` counters are cheap approximate snapshots, not an atomic ledger; the
in-flight balance uses `AtomicInteger`.

Tested HTTP concurrency in the automated suite is **32 requests**. No test or
run claims 5,000 connections or 25,000 requests/second.

The Day 1 brief asked for `400` on invalid required fields. The existing Day 2 contract returns `422` for schema validation and keeps `400` for malformed syntax/timestamps. That deviation and its rationale are recorded in [day-01-readiness.md](day-01-readiness.md).

### Concurrency and shutdown

Verified by deterministic latch-based tests:

- Concurrent offers never exceed capacity and preserve `offered = accepted + rejected`.
- An admission already holding the read lock completes its offer; shutdown waits for it before publishing `STOPPING`.
- No admission is accepted after `STOPPING`; it increments `shutdownRejectedCount`.
- Normal drain processes accepted events and reaches `TERMINATED`.
- Forced deadline reaches `FORCED_STOP`, reports remaining events, and terminates after interrupting workers.
- The forced-shutdown test asserts the call completes in under 3 seconds with a configured 100 ms drain deadline while a 5-second processor is still in flight and must be interrupted.
- Runtime shutdown is idempotent.
- The listener is closed after shutdown.
- A 32-request concurrent HTTP test reaches `requestsReceived=32`, `requestsAdmitted=32`, `requestsRejected=0`, and `inFlightRequests=0`.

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

### Current JAR smoke (2026-11-21)

The final shaded JAR was run on port 18084 with queue capacity 1, one worker,
2 s processing delay, 256-byte body limit, and 200-byte payload limit.

```text
valid1_status=202
valid2_status=202
valid3_status=503 (queue full, Retry-After: 1)
malformed_status=400
invalid_status=422
oversized_status=413
unsupported_status=415
health.requestMetrics.requestsReceived=7
health.requestMetrics.requestsAdmitted=2
health.requestMetrics.requestsRejected=5
health.requestMetrics.inFlightRequests=0
health.requestMetrics.rejectionsByReason={"malformed_request":1,"field_validation":1,"payload_too_large":1,"unsupported_media_type":1,"method_not_allowed":0,"queue_full":1,"stopping":0,"io_error":0,"internal_error":0}
process_exit_status=143
shutdown: state=TERMINATED, remainingEvents=0, processed=2, failed=0
```

The queue-full request was not counted as admitted. The declared oversized body
was rejected before reading, while the valid/malformed/invalid bodies
contributed to `bytesRead`. The health response itself did not change
`requestMetrics`. The same event ID was reused for the valid attempts because
deduplication is not implemented.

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

All per-run values, including the slower first virtual run, are in [learning/day-02.md](learning/day-02.md). This is a sleep-based microbenchmark, not a service load test and not a CPU-bound claim. It was not rerun during the 2026-11-21 metrics verification.

### Bounded HTTP check (actual, not saturation)

Command:

```bash
./tools/http-ingestion-benchmark/run.sh
```

Environment and configuration: OpenJDK `21.0.12.1`, Linux
`7.2.9-zen1-1-zen x86_64`, 4 processors, loopback port 18082, queue capacity
1000, 4 workers, processing delay 0, 50 warmup requests at concurrency 8, and
300 measured requests at concurrency 16.

```text
http_status_counts=202:300
curl_latency_ms min=1.064 p50=8.854 p95=17.644 p99=21.841 max=34.015
wall_seconds=1.008 measured_throughput_requests_per_second=297.5
server_metrics_after requestsReceived=350 requestsAdmitted=350 requestsRejected=0 bytesRead=62650 inFlightRequests=0
server_latency_histogram unit=microseconds count=350 meanMicros=4799.797 p50Micros=5000 p95Micros=10000 p99Micros=50000 overflowCount=0
server_exit_status=143
```

The server metrics include the 50 warmup requests. The curl throughput is
dominated by one short-lived `curl` process per request and is not a service
capacity result. The service histogram percentiles are bucket-resolution
estimates. The shutdown log ended with `TERMINATED`, `remainingEvents=0`,
`processed=350`, `failed=0`. This is a bounded correctness check, not a
saturation test. See the [benchmark README](../tools/http-ingestion-benchmark/README.md)
for the full command and caveats.

## 2. Unverified or not yet measured

These are important non-claims:

- **No service-level saturation or load test.** A bounded 300-request check at concurrency 16 was run; sustained throughput, queue saturation, sustained p99, and behavior under real long-lived network concurrency are not measured.
- **No 5,000-connection or 25,000-request/second claim.** The automated HTTP concurrency level is 32; the manual level is 16. Neither proves a high-connection target.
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
| Prometheus/tracing | Not implemented | JSON metrics only; no scrape endpoint or tracing |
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
8. **Metrics are process-local, approximate snapshots.** They reset on restart and are not scraped by Prometheus. `LongAdder` sums are not one atomic multi-counter snapshot; rejections and histogram buckets can be briefly inconsistent during concurrent completion. Quantiles are fixed-bucket estimates, not exact interpolated percentiles. Request metrics cover `/events` only.
9. **Timestamp policy is strict.** Only ISO-8601 instants are accepted; locale-specific or numeric timestamps get 400.
10. **Payload-size semantics are serialization-dependent.** The limit is measured after Jackson serialization, not on raw whitespace.
11. **Forced stop requires cooperative processors.** The deadline bounds the wait, but a processor that ignores interruption can keep a non-daemon worker alive; Java cannot safely kill it. The documented contract is that processors honor interrupts.
12. **New connections after listener stop may be refused.** `HttpServer.stop` closes the listener; `503` stopping responses are available while `STOPPING` and the listener is still accepting. A connection that arrives after listener shutdown can be refused instead of receiving a problem body.
13. **Virtual threads do not add capacity.** They reduce thread cost for waiting handlers but do not enlarge the queue, CPU, socket limits, or downstream processing pool. The service still rejects with `503` when the bounded queue is full.

## 5. Day 2 acceptance checklist

| Requirement | Status |
|---|---|
| Immutable validated event | Done |
| Bounded queue | Done |
| Configurable workers | Done |
| Queue and request metrics | Done; request metrics exposed through `/healthz` |
| Virtual-thread-per-request HTTP executor | Done; `Executors.newVirtualThreadPerTaskExecutor()` |
| Fixed-bucket latency histogram | Done; microseconds, documented boundaries, bucket-resolution quantiles |
| Bounded automated HTTP concurrency | Done at 32 concurrent requests |
| Overload behavior | Done |
| Graceful bounded shutdown | Done |
| Virtual vs platform benchmark | Done, with methodology and caveats; not rerun in the metrics increment |
| Bounded manual HTTP check | Done at 300 requests / concurrency 16; not a saturation test |
| Bodies enforced while reading | Done, including chunked test |
| 202 means queued only | Done and documented |
| Admission/shutdown atomicity | Done and tested |
| Real docs/results | Done |
| Commit after verification | Required; initial Day 2 commit created after this verification |

## 6. Reproduce the verification

```bash
mvn clean verify
./tools/http-ingestion-benchmark/run.sh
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
