# Day 2 Architecture: Bounded HTTP Ingestion

**Status:** implemented and verified on 2026-11-16.
**Runtime:** Java 21.0.12.1, Maven 3.10.0, four-core Linux host.
**Scope:** one process, in-memory queue, no durable store and no external infrastructure.

> Historical Day 2 design. Day 3 adds worker-side MySQL persistence and a Redis admission limiter; the bounded HTTP/queue behavior below remains authoritative. `202` is still queue-only.

## 1. Goal and non-goal

The goal is a correct, understandable ingestion boundary that can say no:

- validate an event,
- admit it only if there is bounded queue space,
- process it with a capped number of workers,
- expose enough counters to see overload and drain behavior,
- stop without an unbounded wait.

It is **not** a durable event pipeline. A `202` means only that the event was placed in the process-local queue. A crash loses it. Kafka and durable delivery are future increments.

## 2. Component map

```text
                         one JVM process
+-------------------------------------------------------------------+
| IngestionRuntime                                                  |
|                                                                   |
|  +-------------------+       +-------------------------------+    |
|  | JDK HttpServer    |       | JVM shutdown hook            |    |
|  | virtual-thread    |       | (SIGTERM/SIGINT)             |    |
|  | executor          |       +---------------+--------------+    |
|  +---------+---------+                       |                   |
|            |                                 |                   |
|            v                                 v                   |
|  +-------------------+              +---------------------+      |
|  | HttpApi           |              | IngestionLifecycle  |      |
|  | - routing         |              | fair RW lock        |      |
|  | - status mapping  |              | RUNNING/STOPPING/.. |      |
|  | - health          |              +----------+----------+      |
|  +---------+---------+                         |                 |
|            |                                   |                 |
|            v                                   v                 |
|  +-------------------+              +---------------------+      |
|  | BoundedBodyReader |              | EventAdmissionSvc   |      |
|  | byte ceiling      |              | read lock + offer   |      |
|  +---------+---------+              +----------+----------+      |
|            |                                   |                 |
|            v                                   v                 |
|  +-------------------+              +---------------------+      |
|  | Jackson readTree  |              | BoundedEventQueue   |      |
|  | EventValidator    |              | ArrayBlockingQueue  |      |
|  | EventPayload      |              | counters            |      |
|  +---------+---------+              +----------+----------+      |
|            |                                   |                 |
|            +----------- validated event -----> |                 |
|                                                v                 |
|                                     +---------------------+      |
|                                     | fixed worker pool   |      |
|                                     | platform threads    |      |
|                                     +---------------------+      |
+-------------------------------------------------------------------+
```

There are two deliberately separate concurrency domains:

- **HTTP concurrency:** one virtual thread per request task, because handlers mostly wait on I/O/JSON work.
- **Processing concurrency:** a fixed platform-thread pool, because processing is the resource that must be bounded.

## 3. Request path

For `POST /events`:

1. **Route and method.** Only `POST` is accepted. A wrong method gets `405` with `Allow`.
2. **Media type.** The first media-type token must be `application/json`; parameters such as `charset=UTF-8` are allowed.
3. **Content encoding.** Only absent, blank, or `identity` is accepted. Other encodings get `415`.
4. **Body read.** `BoundedBodyReader` checks a declared `Content-Length` if present, then counts every byte actually read. Crossing the ceiling throws `PayloadTooLargeException`, including for chunked requests. The reader never trusts the declared length as proof of the body size.
5. **JSON parse.** `ObjectMapper.readTree` parses into a tree. Syntax errors and an empty body become `400`.
6. **Validation.** `EventValidator` checks exact field names, types, scalar lengths, timestamp syntax, payload size, and payload depth. Field/schema errors become `422`; unparseable timestamp syntax becomes `400`.
7. **Event construction.** `treeToValue` constructs `EventPayload`. The record deep-copies its `JsonNode` payload on construction and on access.
8. **Admission.** `EventAdmissionService` takes the lifecycle read lock, verifies `RUNNING`, and calls the non-blocking queue `offer` before releasing the lock.
9. **Response.**
   - accepted: `202` `{"eventId":"...","status":"QUEUED"}`;
   - queue full: `503` with `Retry-After: 1`;
   - stopping: `503` with `Retry-After: 5`.

`GET /healthz` returns a counter snapshot and `200` while running, or `503` while stopping. Unknown paths get `404`; wrong methods get `405`. Errors are RFC 7807 `application/problem+json`.

## 4. HTTP status contract

| Status | Trigger | Important nuance |
|---|---|---|
| `202` | Valid event offered to the queue | Queued only; not durable and not processed yet |
| `400` | Malformed JSON, empty body, invalid Content-Length, invalid timestamp syntax | Syntax/parse class of failure |
| `404` | Unknown path | Problem body |
| `405` | Wrong method on `/events` or `/healthz` | `Allow` header set |
| `413` | Body ceiling crossed, declared or actually read | Includes chunked requests |
| `415` | Unsupported Content-Type or Content-Encoding | Rejected before body consumption |
| `422` | Field/schema validation failure | `errors[]` lists field and message |
| `500` | Unexpected internal failure | Generic detail; stack trace only in logs |
| `503` | Queue full or stopping | `Retry-After: 1` or `Retry-After: 5` |

Why not use `201 Created`? Nothing is created durably. Why not `200`? The work is not complete; only admission happened. `202` is the most honest status for “accepted for later processing,” with the boundary documented.

## 5. Validation and limits

Accepted fields exactly:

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
- `timestamp` must parse as an ISO-8601 `Instant`.
- `payload` can be any JSON value except JSON null.
- Payload is bounded by both serialized bytes and nesting depth.
- Duplicate JSON keys are not detected; Jackson's last value wins.
- There is no deduplication by `eventId`; two requests with the same ID are two events.

Payload size is measured after Jackson serialization. That is intentional: the service bounds the value it will later hand to a processor, not just the raw request whitespace. The cost is that size is representation-dependent; the docs and error message say “after serialization.”

The Jackson parser also has a maximum nesting depth of 100. A payload deeper than the configured validation depth (default 32) but under the parser limit becomes `422`; something deeper than the parser limit fails during parsing and becomes `400`.

## 6. Immutability and defensive copying

`EventPayload` is a Java record. Records are **shallowly** immutable:

- the record's fields are final and cannot be reassigned;
- but `JsonNode` is an interface, and `ObjectNode`/`ArrayNode` are mutable;
- storing a caller's `ObjectNode` directly would let any holder mutate the event's payload later.

The record therefore does two copies:

```java
payload = payload.deepCopy();          // ingest boundary

@Override
public JsonNode payload() {
    return payload.deepCopy();         // access boundary
}
```

`timestamp` is an immutable `Instant`; strings are immutable; the defensive copy covers the only mutable reference. `toString` renders payload type/ID metadata but never payload values, because payloads may contain sensitive business data.

## 7. Bounded queue and counters

The queue is an `ArrayBlockingQueue` with a fixed capacity. Admission uses `offer` (non-blocking), not `put`.

```text
offer -> accepted? -> size++
          |
          +---- rejected? -> queue-full count++ -> HTTP 503
```

Metrics:

- `offeredCount`: admissions that reached the queue.
- `acceptedCount`: successful offers.
- `rejectedCount`: failed offers because the queue was full.
- `processedCount`: processor returned normally.
- `failedCount`: processor threw or was interrupted while processing an event.
- `shutdownRejectedCount`: admission attempts rejected because the state was not `RUNNING`.
- `queueSize` / `capacity`: current occupancy and bound.

The admission counters are updated while holding a metrics monitor, and snapshots read them under the same monitor. This preserves this invariant for every snapshot:

```text
offeredCount == acceptedCount + rejectedCount
```

`processedCount`, `failedCount`, and `shutdownRejectedCount` are monotonic `LongAdder` counters. The snapshot is a point-in-time view; it is not a transactional snapshot of worker progress.

## 8. Admission/shutdown race

A naïve `AtomicBoolean running` check followed by `offer` has a lost-admission race:

```text
thread A: check running == true
thread B: set running = false
thread A: offer(...)              // accepted after shutdown began
```

Day 2 closes that race with a fair `ReentrantReadWriteLock`:

```text
admission:
  readLock.lock()
  if state != RUNNING -> reject
  else offer()
  readLock.unlock()

shutdown:
  writeLock.lock()                  // waits for all in-flight offers
  state = STOPPING
  writeLock.unlock()
```

Properties:

- An admission that already observed `RUNNING` completes its non-blocking offer before the state can become `STOPPING`.
- Once the write lock publishes `STOPPING`, no new admission can observe `RUNNING`.
- The fair lock prevents a continuous stream of readers from starving the shutdown writer.
- The critical section contains only the state check and `ArrayBlockingQueue.offer`, not JSON parsing or processing.

The `EventAdmissionServiceTest` in-flight test blocks inside `offer`, starts shutdown, releases the offer, and verifies that the admission was still accepted, shutdown then completed, and a subsequent admission returned `STOPPING`.

## 9. Shutdown sequence and bounds

`IngestionRuntime.shutdown()` is idempotent and uses one shutdown hook for SIGTERM/SIGINT. The order is:

1. Transition `RUNNING -> STOPPING`.
2. Stop the HTTP listener with `HttpServer.stop(httpGraceSeconds)`. The listener closes; in-flight exchanges get a bounded grace period.
3. Shut down the virtual-thread HTTP executor; wait up to 2 seconds, then force it.
4. Tell workers to drain; they exit only when the queue is empty.
5. Wait up to `drainTimeoutMs` for the worker executor to terminate.
6. If the deadline expires, `shutdownNow` the workers for up to 2 more seconds.
7. Publish `TERMINATED` if the drain succeeded, otherwise `FORCED_STOP`.
8. Release the main latch and remove the shutdown hook when appropriate.

With defaults, the worst-case bound is approximately:

```text
10 s HTTP grace
+ 2 s HTTP executor cleanup
+ 8 s worker drain
+ 2 s forced worker cleanup
= 22 s (approximate upper bound)
```

Actual shutdown is usually much faster. The JAR smoke test with two events, each simulating 2 seconds of work, measured 3,953 ms from SIGTERM to process exit and logged `state=TERMINATED`.

`FORCED_STOP` is not silently treated as success. The runtime logs `remainingEvents`, `processed`, and `failed`; the queue size remains observable if the process is still alive for diagnostics.

Two important bounds remain:

- A processor that ignores interruption can keep a non-daemon worker thread alive. The runtime stops waiting after the deadline and publishes `FORCED_STOP`, but Java cannot safely kill an arbitrary stuck thread. Processors must be cooperative: honor interrupts and avoid unbounded blocking.
- A hard `SIGKILL` cannot run the shutdown hook at all. `SIGTERM`/`SIGINT` are the supported graceful paths.

Once `HttpServer.stop` closes the listener, a brand-new connection may be refused rather than receive a `503`. The `503` stopping response is verified while the lifecycle is `STOPPING` and the listener is still up; the integration test calls `beginShutdown()` without stopping the server first.

## 10. HTTP server and virtual threads

The HTTP edge is the JDK's built-in `HttpServer`:

- one context for `/`,
- a virtual-thread-per-task executor:
  `Executors.newVirtualThreadPerTaskExecutor()`,
- HTTP/1.1 only.

This choice keeps the stack small and makes the thread model visible. It is not a production edge: no TLS, no HTTP/2, no sophisticated connection management, and limited observability. The future adapter boundary is `HttpApi`, not the rest of the service.

The integration test starts the runtime with `INGESTION_DEBUG_HEADERS=true` and checks:

```text
X-Request-Thread-Virtual: true
```

on both `/healthz` and a successful `POST /events`. That verifies at runtime that the handler is executing on a virtual thread, not merely that the executor was configured.

## 11. Failure handling

- **Malformed input** is rejected before admission; it cannot consume a queue slot.
- **Queue full** is a normal overload outcome, not an exception; it returns `503` with `Retry-After`.
- **Stopping** is also a normal `503`; the request is not queued.
- **Processor failure** increments `failedCount`, logs metadata, and the worker continues with the next event. There is no in-memory retry loop.
- **Worker interrupt during drain** counts the in-flight event as failed and exits.
- **Unexpected HTTP failure** logs the stack trace and returns a generic `500` if headers have not already been sent.
- **Client disconnect/read failure** closes the exchange; the body reader does not treat `Content-Length` as authoritative.

There is no retry, dead-letter queue, or durable queue yet. A failed event is observable in counters/logs but is gone.

## 12. Test strategy

The tests avoid “sleep and hope” where possible:

- Unit tests cover record invariants, validation, config parsing, queue counter invariants, and admission results.
- A concurrent-offer test runs 500 offers against a capacity-100 queue and checks `offered = accepted + rejected` and `size = accepted`.
- An in-flight admission test uses a blocking offer test double to force the shutdown/read-lock ordering.
- Worker tests use latches and a slow processor; no timing-only assumption is used to prove queue-full or forced-drain behavior.
- HTTP integration tests use real sockets and the real server:
  - 202/202/503 queue-full sequence,
  - stopping 503 and health 503,
  - declared oversized body 413,
  - chunked oversized body 413,
  - 415 content type/encoding,
  - 422 field errors,
  - 400 malformed JSON/timestamp/empty body,
  - 405/404,
  - virtual-thread debug header.
- Runtime tests verify normal drain (`TERMINATED`) and forced drain (`FORCED_STOP`, remaining events, interrupted in-flight event).

## 13. Actual verification evidence

On 2026-11-16:

| Check | Result |
|---|---|
| `mvn clean verify` | 51 tests, 0 failures, 0 errors, `BUILD SUCCESS` |
| JAR smoke: valid/malformed/invalid/oversized/unsupported | 202 / 400 / 422 / 413 / 415 |
| JAR smoke: second admission / full queue | 202 / 503 with `Retry-After: 1` |
| JAR startup to first `/healthz` | 880 ms (50 ms polling cadence) |
| JAR RSS after readiness | 82,536 KiB |
| SIGTERM -> process exit | 3,953 ms, final state `TERMINATED` |
| Benchmark (median) | platform 1,070.7 ms / 18,679 tasks/s; virtual 85.8 ms / 233,002 tasks/s |

The benchmark is a sleep-based microbenchmark, not a service load test. Full results and caveats are in [../learning/day-02.md](../learning/day-02.md).

## 14. Evolution boundary

The next durable design should preserve these interfaces:

- `EventQueue` remains the admission/consumption abstraction.
- `EventProcessor` remains the processing replacement point.
- `IngestionLifecycle` remains the admission gate.
- `HttpApi` remains a replaceable HTTP adapter.

Kafka should not be bolted into `HttpApi`. The transport adapter must define retry/idempotency/partition semantics and change the meaning of `202` only when delivery is actually durable.

## 15. Deliberate limitations

- In-memory only; process crash loses queued events.
- No deduplication by event ID.
- No per-client rate limit or fairness.
- No authentication/TLS.
- No Prometheus/tracing/request IDs; `/healthz` exposes JSON counters and a fixed-bucket request-latency histogram only.
- No schema version negotiation.
- Logging every processed event at INFO is a demo choice and is noisy at scale.
- The JDK HTTP server is not a hardened production edge.
- The shutdown hook uses JVM process termination semantics; a hard kill (`SIGKILL`) cannot drain.

## 16. Request metrics increment (2026-11-21)

The HTTP request executor is now exactly
`Executors.newVirtualThreadPerTaskExecutor()`. The worker pool, queue capacity,
admission boundary, response contract, and stop-before-executor-shutdown order
are unchanged. Virtual threads change the cost of waiting handlers, not the
queue or processing capacity.

`MetricsCollector` is scoped to `/events` handlers:

- `requestsReceived` counts every event handler attempt, including wrong-method
  and invalid requests.
- `requestsAdmitted` increments only after the bounded queue's non-blocking
  offer returns accepted.
- `requestsRejected` counts non-admitted event attempts and records exactly one
  named reason.
- `bytesRead` counts actual request-body bytes; headers are not counted, and a
  declared oversized body rejected before reading counts zero.
- `inFlightRequests` is an `AtomicInteger` gauge incremented at handler start
  and decremented in `finally` after exchange close.
- `requestLatency` records one observation per completed event handler. Units
  are microseconds; the first finite bucket is `<=100` and the last finite
  bucket is `<=10,000,000`, with an overflow bucket. Quantiles are
  bucket-resolution estimates.

`LongAdder` is used for counters and histogram buckets. A concurrent snapshot is
not one atomic multi-counter read, so rejection breakdowns and histogram counts
can be briefly inconsistent. It is not used as an in-flight balance or a
precise percentile calculation.

`/healthz` embeds the snapshot as `requestMetrics`. Health and unknown-path
requests are excluded so the health request does not change its own response.

The new tests cover empty and boundary histogram states, known quantiles,
overflow, rejection classification, bytes, balanced in-flight counts, queue-full
non-admission, and 32 concurrent HTTP requests. `mvn clean verify` on
2026-11-21 ran 66 tests with zero failures, errors, or skips. A current-JAR
smoke with queue capacity 1 returned `202/202/503`, `400`, `422`, `413`, and
`415`; health reported 7 received, 2 admitted, 5 rejected, and zero in-flight.
A bounded manual run of 300 measured requests at concurrency 16 returned 300
`202` responses; it is documented in [the benchmark README](../../tools/http-ingestion-benchmark/README.md)
and is not a saturation claim.
