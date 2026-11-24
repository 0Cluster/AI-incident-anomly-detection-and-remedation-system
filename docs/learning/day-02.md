# Day 2 Learning: Backpressure, Lifecycle Races, and Virtual Threads

This is the walkthrough I would use to explain Day 2 in an interview or code review. It includes the actual measurements from the local runs, including the unflattering first virtual-thread run.

> Historical Day 2 walkthrough. Day 3 keeps this admission path and adds worker-side MySQL persistence plus a Redis limiter; `202` remains queue-only.

## 1. What was built

A bounded HTTP ingestion service:

- accepts JSON events over HTTP,
- validates them strictly,
- admits them non-blockingly to an in-memory queue,
- processes them with a fixed platform-thread pool,
- exposes queue/processing counters,
- rejects overload and shutdown traffic with `503`,
- drains on SIGTERM with a deadline,
- uses virtual threads for HTTP request handling.

The important word is **bounded**. A service that accepts everything is not resilient; it is just delaying an out-of-memory failure.

## 2. The event lifecycle

```text
HTTP request
  -> method/content-type checks
  -> read at most maxBodyBytes bytes
  -> parse JSON tree
  -> validate fields, timestamp, payload bytes/depth
  -> construct immutable EventPayload (deep copy payload)
  -> lifecycle read lock: RUNNING? offer queue
  -> 202 QUEUED, or 503 queue full/stopping
  -> fixed worker processes event
  -> processedCount or failedCount
```

A `202` response means “the event is in my bounded queue.” It does not mean “stored,” “processed,” or “safe.” That distinction is a deliberate part of the API contract.

## 3. Why a bounded queue?

An unbounded queue converts a traffic spike into a memory spike. The process may stay “up” while its heap grows, then fail in a way that loses everything at once.

A bounded queue turns overload into an explicit, immediate signal:

- admission is non-blocking (`offer`),
- a full queue returns `503` and `Retry-After: 1`,
- HTTP request threads are not parked waiting for queue space,
- memory is bounded by `queueCapacity` plus in-flight work.

This is **load shedding**, not “dropping events silently.” The client sees the rejection. The trade-off is that the client must retry; Day 2 has no durable buffer.

## 4. Why 202 and not 201 or 200?

- `201 Created` implies a durable resource exists. It does not.
- `200 OK` implies the request is fully handled. It is not; processing is asynchronous.
- `202 Accepted` means the request was accepted for later processing. That is exactly the current scope, as long as “queued” is stated in the body and docs.

If Kafka is added later, the status semantics should be revisited. A `202` after a durable producer acknowledgment is stronger than a `202` after a process-local `offer`.

## 5. Why 400 vs 422?

The service separates:

- **400** — the input is not a well-formed request or cannot be parsed:
  - malformed JSON,
  - empty body,
  - invalid `Content-Length`,
  - a timestamp string that is not an ISO-8601 instant.
- **422** — well-formed JSON with semantically invalid fields:
  - missing/blank/oversized field,
  - wrong type,
  - unknown field,
  - payload too large or too deep,
  - JSON null payload.

This is more useful than returning a generic 400 for everything, and it is enforceable because parsing happens before validation. The timestamp decision is a judgment call: a non-ISO string is treated as malformed syntax (400), while a missing/blank timestamp is a field validation problem (422).

## 6. Body limits: never trust Content-Length

`Content-Length` can be absent (chunked request) or wrong. The reader therefore:

1. rejects a declared length above the limit immediately, then
2. counts bytes while reading and rejects the moment the count crosses the ceiling.

The integration suite sends an oversized chunked body using `BodyPublishers.ofInputStream` and verifies that it still receives `413`. This is important because a server that only checks the header can be tricked into reading an unbounded body.

The cost of early rejection is that the server may close the connection while the client is still writing. That is normal for a hard body ceiling.

## 7. Java records are shallowly immutable

A record gives final fields, not deep immutability. This is a common interview trap.

`EventPayload` holds a `JsonNode`. `JsonNode` is an interface; `ObjectNode` and `ArrayNode` are mutable. If the record stored the caller's node directly:

```java
ObjectNode payload = ...;
EventPayload event = new EventPayload(..., payload);
payload.put("amount", 999);   // event changes underneath you
```

would be possible. The record deep-copies on construction and returns another deep copy from the accessor. Strings and `Instant` are immutable, so the payload is the only mutable reference that needs this treatment.

Also, `toString` intentionally omits payload values. Logs should not leak business data.

## 8. The shutdown/admission race

The subtle correctness bug is not “shutdown stops the server.” It is the race between admission and state transition:

```text
check RUNNING -> shutdown begins -> offer still happens
```

A simple `AtomicBoolean` would allow an event to enter after shutdown started, which contradicts the stated behavior.

The solution is a fair read/write lock:

- admission takes the read lock, checks `RUNNING`, and offers while still holding it;
- shutdown takes the write lock, waits for in-flight admissions, then sets `STOPPING`.

This makes the state check and the queue offer atomic with respect to shutdown. The critical section is tiny: state check plus a non-blocking `ArrayBlockingQueue.offer`. It does not include body parsing, validation, or processing.

The fair lock matters because a high rate of admissions could otherwise starve the writer. Fairness is not free, but this path is short and correctness is more important than maximum admission throughput here.

The test uses a blocking `offer` test double to force the ordering: admission enters `offer`, shutdown starts and blocks, the offer is released, admission completes, shutdown publishes `STOPPING`, and a later admission is rejected.

## 9. Drain and forced stop

After `STOPPING`, workers are allowed to consume the already-accepted events:

- a worker polls with a timeout;
- if the queue is empty and the lifecycle is no longer running, it exits;
- because no new offers can occur after `STOPPING`, an empty queue is final.

The drain has a deadline. If it expires, workers are interrupted. A worker that was processing an event records a failure and exits. The queue may still contain events; the runtime publishes `FORCED_STOP` and logs the remaining count. It does not pretend the drain succeeded.

The shutdown hook is one explicit code path for SIGTERM/SIGINT. A hard `SIGKILL` cannot run hooks and cannot drain; that limitation is documented rather than hidden.

The deadline bounds the **wait**, not the thread. A processor that ignores interruption can keep a non-daemon worker alive after `FORCED_STOP`; Java cannot safely kill an arbitrary stuck thread. Cooperative processors are part of the contract. Also, once the HTTP listener is stopped, new connections may be refused rather than receive a `503`; the stopping status is meaningful while `STOPPING` and the listener is still up.

## 10. Virtual threads: where they help

The HTTP executor uses one virtual thread per request task. The processing pool remains a bounded platform-thread pool.

Why?

- HTTP handlers are mostly waiting on sockets/JSON/response I/O; virtual threads can overlap cheaply.
- Processing is the resource that must be capped; unlimited processing would just move the overload problem.
- The worker count is a business/performance control, not an implementation accident.

The integration test turns on debug headers and verifies:

```text
X-Request-Thread-Virtual: true
```

on real HTTP responses. That is stronger evidence than reading the executor configuration.

## 11. Benchmark methodology

The standalone benchmark compares:

- a fixed platform pool of 200 threads, and
- one virtual thread per task,

running the same `Thread.sleep(10 ms)` task. It measures task latency from a shared run start to completion, so platform-mode latency includes queue wait and virtual-mode latency includes virtual-thread creation. It reports p50/p95/p99, wall time, process CPU time, approximate heap delta, and observed task-thread types.

The work is **blocking/sleeping**, which is intentionally I/O-like. It is not a CPU-bound benchmark, and it is not a load test of the HTTP service.

### Actual run

Host: Java 21.0.12.1, 4 available processors, Linux 7.2.9. Command:

```bash
./tools/virtual-thread-benchmark/run.sh --tasks=20000 --block-ms=10 --platform-threads=200 --runs=3 --warmup=1
```

Warmup observed:

```text
warmup platform run=1 wall=1063.6 ms throughput=18805 tasks/s
warmup virtual  run=1 wall=299.7 ms throughput=66726 tasks/s
```

Measured runs:

| Mode | Run | Wall ms | Throughput tasks/s | p50 ms | p95 ms | p99 ms | Process CPU s | CPU/wall % | Heap delta MiB | Peak JVM threads | Virtual tasks | Platform tasks |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| platform | 1 | 1093.2 | 18,295 | 573.70 | 1029.46 | 1070.65 | 0.800 | 73.2 | +17.1 | 211 | 0 | 20,000 |
| virtual | 1 | 156.7 | 127,612 | 135.68 | 156.19 | 156.51 | 0.450 | 287.1 | -19.7 | 11 | 20,000 | 0 |
| platform | 2 | 1060.1 | 18,867 | 546.18 | 1000.49 | 1040.90 | 0.710 | 67.0 | +6.5 | 211 | 0 | 20,000 |
| virtual | 2 | 85.8 | 233,002 | 59.88 | 85.05 | 85.54 | 0.260 | 302.9 | +21.8 | 11 | 20,000 | 0 |
| platform | 3 | 1070.7 | 18,679 | 540.90 | 996.98 | 1037.33 | 0.540 | 50.4 | -31.3 | 211 | 0 | 20,000 |
| virtual | 3 | 74.4 | 268,819 | 58.54 | 74.00 | 74.27 | 0.200 | 268.8 | +21.2 | 11 | 20,000 | 0 |

Medians:

| Mode | Median wall | Median throughput | Median p99 |
|---|---:|---:|---:|
| Platform pool (200 threads) | 1,070.7 ms | 18,679 tasks/s | 1,040.90 ms |
| Virtual thread per task | 85.8 ms | 233,002 tasks/s | 85.54 ms |

### Interpretation

- On sleep-based work, 20,000 virtual threads overlap without needing 20,000 platform threads. The platform pool can only run 200 tasks at a time; each wave sleeps 10 ms, producing queue-wait-heavy p50/p99 values.
- The first virtual run is slower (156.7 ms) than later runs (85.8 and 74.4 ms), consistent with JIT warm-up, class loading, and virtual-thread machinery warming up. All runs are shown instead of hiding the first one.
- CPU/wall above 100% is expected because process CPU time is summed across cores; it is not a percentage of one core.
- Heap delta is approximate and may be negative because the JVM may collect during the run. No forced GC was used because that would distort the timing.
- Peak JVM threads excludes virtual threads; the 211 is the platform-thread count (200 pool threads plus JVM threads). The `virtual tasks=20,000` count is observed inside task bodies.
- The benchmark says nothing about CPU-bound throughput. For CPU-bound work, a small platform pool or structured concurrency is usually more appropriate; virtual threads do not create CPU cores.

A service load test is still needed before making any HTTP throughput claim. The Day 2 smoke test is only a correctness check, not a load test.

## 12. Actual test and smoke evidence

`mvn clean verify` on 2026-11-16:

```text
Tests run: 51, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

Test groups:

| Test class | Tests | What it protects |
|---|---:|---|
| `HttpApiIntegrationTest` | 17 | Status mapping, queue full, stopping, chunked 413, virtual thread header |
| `IngestionRuntimeTest` | 2 | Normal drain and forced stop |
| `IngestionConfigTest` | 3 | Defaults, overrides, invalid config |
| `EventPayloadTest` | 5 | Immutability, invariants, Jackson round trip |
| `BoundedEventQueueTest` | 5 | Capacity, counters, concurrent admission invariant |
| `EventAdmissionServiceTest` | 5 | Queue full, stopping, in-flight lock ordering |
| `EventValidatorTest` | 11 | 400 vs 422, fields, payload limits |
| `EventWorkerPoolTest` | 3 | Drain, failure isolation, forced interrupt |

JAR smoke (port 18080, queue 1, one worker, 2 s processing delay):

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

SIGTERM produced:

```text
shutdown started: state=RUNNING queueSize=1 accepted=2 processed=0 failed=0
HTTP server stopped: graceSeconds=2
worker drain complete: drained=true terminated=true remaining=0 processed=2 failed=0
shutdown drained: remainingEvents=0 processed=2 failed=0
shutdown complete: state=TERMINATED
```

`process_exit_status=143` is the shell's SIGTERM status. The shutdown hook still ran to completion. Startup was measured by polling `/healthz` every 50 ms, so it is not a precise JVM microbenchmark. RSS was sampled shortly after readiness.

## 13. Mistakes and fixes during Day 2

Two test failures were useful:

1. **Processed-count assertion raced the worker.** The test processor counted down a latch before returning; the worker increments `processedCount` after the processor returns. The test observed the latch and read the counter too early. The fix was to assert the failed count immediately and the processed count after drain, where termination is the synchronization point.
2. **Empty body returned 422, not 400.** Jackson's empty parse produced a missing/non-object tree, which the validator classified as a schema error. The fix was to explicitly reject zero-length bodies (and missing nodes) before validation.

A smaller contract fix: null scalar fields throw `NullPointerException` in the record constructor because `Objects.requireNonNull` is used; blank/oversized values throw `IllegalArgumentException`. The tests now reflect that distinction. HTTP validation rejects null values as 422 before construction, so this is a unit-level contract, not the normal HTTP path.

## 14. Interview questions

**Q: Why not use an unbounded queue?**
A: It hides overload and turns a traffic spike into heap pressure. A bounded queue with explicit 503 is a controlled failure mode.

**Q: Why not block instead of returning 503?**
A: Blocking HTTP handlers would consume request threads and increase tail latency without creating capacity. Backpressure/retry is the client's decision; the server should fail fast.

**Q: Why use a read/write lock instead of `AtomicBoolean`?**
A: The lock makes the state check and queue offer atomic relative to shutdown. A boolean check followed by an offer leaves a window where an event enters after shutdown begins.

**Q: Why fair?**
A: To prevent continuous admissions from starving the shutdown writer.

**Q: Why virtual threads for HTTP but not for workers?**
A: HTTP is mostly waiting; virtual threads are cheap for that. Processing concurrency is a resource bound and must be explicit, so a fixed platform pool is used. Virtual threads alone do not bound CPU work.

**Q: Is the payload immutable?**
A: The record is shallowly immutable; the `JsonNode` is deeply copied on ingest and access. That makes the event's observable payload independent of caller mutations.

**Q: Why 413 and not 400 for an oversized body?**
A: 413 is the specific, standard status for a request entity too large. It is more actionable for clients and intermediaries.

**Q: Why 422?**
A: The JSON is syntactically valid but semantically invalid. 422 gives a clear contract distinct from malformed syntax.

**Q: Does 202 mean the event is safe?**
A: No. It means it is in a bounded, process-local queue. A crash loses it. Durability requires the future Kafka/outbox path.

**Q: What happens if processing fails?**
A: The worker increments `failedCount`, logs metadata, and continues. There is no retry or dead-letter queue yet; that is a future design item.

**Q: What happens if a worker ignores interruption?**
A: The drain deadline expires, `shutdownNow` is called, the forced cleanup wait is bounded, and the runtime publishes `FORCED_STOP` with remaining events. The process does not hang forever.

**Q: Where is the virtual-thread claim verified?**
A: The integration test asserts `X-Request-Thread-Virtual: true` from the real HTTP handler, and the benchmark counts task threads by `Thread.currentThread().isVirtual()`.

## 15. Reproduce

```bash
mvn clean verify
./tools/virtual-thread-benchmark/run.sh
```

Optional local smoke:

```bash
INGESTION_PORT=18080 \
INGESTION_QUEUE_CAPACITY=1 \
INGESTION_WORKER_COUNT=1 \
INGESTION_PROCESSING_DELAY_MS=2000 \
java -jar services/ingestion-service/target/ingestion-service.jar
```

Then follow the curl examples in the README. Use `Ctrl-C`/SIGTERM to observe the bounded shutdown logs.

## 16. What I would learn/build next

1. Replace the in-memory queue with a durable transport and define delivery semantics.
2. Add idempotency/dedup before accepting duplicate event IDs as harmless.
3. Add Prometheus scraping, tracing, and request IDs; the JSON request metrics and fixed-bucket histogram now exist.
4. Run a service-level load test and find the saturation point, not just a thread microbenchmark.
5. Add authentication/authorization and a TLS edge if the service is exposed.
6. Integrate the incident/evidence path without letting the AI layer invent unsupported facts.

## 17. Virtual-thread executor and truthfully scoped metrics (2026-11-21)

### Executor change

The HTTP handler executor is now exactly:

```java
Executors.newVirtualThreadPerTaskExecutor()
```

Previously it was `Executors.newThreadPerTaskExecutor(...)` with a named
virtual-thread factory. Both run one virtual thread per request task; the
increment makes the standard Java 21 factory explicit. The processing pool is
still a fixed platform-thread pool. Virtual threads do not enlarge the queue,
add CPU capacity, or change the admission boundary.

The shutdown order is still:

1. publish `STOPPING` through the lifecycle write lock,
2. stop the HTTP listener,
3. shut down the HTTP executor,
4. drain workers with the configured deadline,
5. publish `TERMINATED` or `FORCED_STOP`.

The executor is not shut down before the server finishes submitting request
tasks. The runtime tests still cover normal drain, stopping rejection, and a
forced deadline.

### What the request metrics mean

`/healthz` now includes `requestMetrics`. The scope is deliberately `/events`
only. If `/healthz` counted itself, every read would change the numbers it
returns.

| Field | Meaning |
|---|---|
| `requestsReceived` | Every `/events` handler attempt that started, including invalid and wrong-method requests |
| `requestsAdmitted` | Subset accepted by the bounded queue; updated only after `offer` succeeds |
| `requestsRejected` | Subset not admitted; one named reason per request |
| `bytesRead` | Actual request-body bytes read; no headers; zero for a declared oversized body rejected before reading |
| `inFlightRequests` | Event handlers currently running; `AtomicInteger`, not a cumulative counter |
| `requestLatency` | One observation per completed event handler, from handler entry through exchange close |

The queue's existing `offeredCount`, `acceptedCount`, and `processedCount`
remain separate states. A request can be received and invalid without becoming
an offer; an offer can be rejected; an accepted event can still be waiting for
a worker. `202` still means queued only.

Rejection reasons are `malformed_request`, `field_validation`,
`payload_too_large`, `unsupported_media_type`, `method_not_allowed`,
`queue_full`, `stopping`, `io_error`, and `internal_error`. A response-write
failure after an event was admitted is not counted as a rejection, because the
event was already admitted.

### Latency histogram

Latency is measured with `System.nanoTime()` and reported in microseconds. The
upper bounds are inclusive: `100`, `250`, `500`, `1_000`, `2_500`, `5_000`,
`10_000`, `25_000`, `50_000`, `100_000`, `250_000`, `500_000`, `1_000_000`,
`2_500_000`, `5_000_000`, and `10_000_000` µs. Slower observations go into an
overflow bucket.

`p50Micros`, `p95Micros`, and `p99Micros` are estimates at bucket resolution:
the reported value is the bucket's upper bound, not an interpolation. An
estimate in overflow is `-1`. This is intentionally a small local histogram,
not a percentile library.

The counters and bucket counters are `LongAdder`s. Concurrent `sum()` calls are
not one atomic snapshot; while requests complete, reason totals and buckets can
be briefly inconsistent. The in-flight gauge is separate and balanced in
`finally`, including error and malformed paths. The implementation does not use
`ThreadMXBean` platform-thread counts as a virtual-thread count, or heap usage
as RSS.

### Tests and actual results

`mvn clean verify` on 2026-11-21:

```text
Tests run: 66, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

The new `LatencyHistogramTest` and `MetricsCollectorTest` cover empty state,
inclusive bucket boundaries, known quantiles, overflow, named rejections,
bytes, balanced in-flight counts, and concurrent counter updates. The HTTP
integration suite covers valid, malformed, validation-failed, oversized,
queue-full, stopping, wrong-method, and 32 concurrent requests. The queue-full
test asserts `requestsAdmitted=2` and `requestsRejected=1` for two accepted
events plus one rejected offer.

A current-JAR smoke run on port 18084 with queue capacity 1, one worker, and a
2-second processing delay returned `202/202/503` for three valid attempts, then
`400`, `422`, `413`, and `415` for malformed, invalid-field, oversized, and
unsupported requests. Health reported `requestsReceived=7`,
`requestsAdmitted=2`, `requestsRejected=5`, `inFlightRequests=0`, and the
expected five rejection reasons. SIGTERM drained both accepted events and ended
at `TERMINATED` with exit status 143.

A separate bounded host-only check is available at
`tools/http-ingestion-benchmark/run.sh`. Actual 2026-11-21 run on OpenJDK
`21.0.12.1`, 4-core Linux host:

```text
config: requests=300 concurrency=16 warmup=50@8 queue=1000 workers=4 processingDelayMs=0
http_status_counts=202:300
curl_latency_ms min=1.064 p50=8.854 p95=17.644 p99=21.841 max=34.015
wall_seconds=1.008 measured_throughput_requests_per_second=297.5
server_metrics_after requestsReceived=350 requestsAdmitted=350 requestsRejected=0 bytesRead=62650 inFlightRequests=0
server_latency_histogram unit=microseconds count=350 meanMicros=4799.797 p50Micros=5000 p95Micros=10000 p99Micros=50000 overflowCount=0
server_exit_status=143
```

The server metrics include 50 warmup requests. The `curl` throughput is
dominated by starting one short-lived client process per request, so it is not
a service-capacity result. The service histogram is a bucket estimate. The run
is not a saturation test, and no 5,000-connection or 25,000-requests/second
claim is made. The automated concurrency level is 32; the manual level is 16.

To reproduce the bounded check:

```bash
mvn clean verify
./tools/http-ingestion-benchmark/run.sh
```

Stage lower levels first and stop if statuses other than `202` appear, the queue
grows, or `inFlightRequests` does not return to zero:

```bash
CONCURRENCY=8 REQUESTS=100 ./tools/http-ingestion-benchmark/run.sh
CONCURRENCY=16 REQUESTS=300 ./tools/http-ingestion-benchmark/run.sh
```
