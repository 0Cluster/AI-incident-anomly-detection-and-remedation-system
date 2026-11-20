# Day 1 Readiness Audit

**Audit date:** 2026-11-20
**Baseline before this audit:** `12ee68e feat(ingestion): implement bounded java 21 ingestion service`
**Result:** Day 1 functional scope is present and verified. One Day 2 contract refinement remains deliberately different from the Day 1 brief: field/schema validation returns `422`, not `400`.

The repository was not empty when this audit started. It already contained the larger Day 2 increment, which includes every Day 1 behavior and adds virtual-thread HTTP handling, RFC 7807 problems, a benchmark, and stricter lifecycle tests. This audit therefore aligned the existing implementation instead of creating a duplicate service.

## Alignment changes made

- Added `INGESTION_BIND_ADDRESS`, default `127.0.0.1`; the listener is no longer wildcard-bound by default.
- Renamed the executable entry point to `IngestionApp` and updated the shaded-JAR main class.
- Replaced the worker `Executors.newFixedThreadPool` with a `ThreadPoolExecutor` using a `SynchronousQueue`. Exactly `workerCount` long-lived loops are submitted, so there is no hidden unbounded task queue.
- Added deterministic tests for loopback binding, FIFO queue order, and the exact body-size boundary.
- Documented the bind setting in the README.

## Acceptance mapping

| Day 1 requirement | Status | Evidence |
|---|---|---|
| Root Maven aggregator, Java 21, pinned versions | PASS | `pom.xml`, module POM |
| Executable shaded JAR with `IngestionApp` | PASS | Shade manifest and JAR smoke test |
| Immutable `EventPayload` with defensive `JsonNode` copy | PASS | `EventPayload`, `EventPayloadTest` |
| Bounded `ArrayBlockingQueue` with capacity validation | PASS | `BoundedEventQueue`, queue tests |
| Non-blocking `offer`; full queue returns `503` | PASS | `EventAdmissionService`, integration tests |
| Counter semantics: offered/accepted/rejected/processed | PASS | Snapshot invariant and tests |
| Fixed worker count; no hidden unbounded task queue | PASS | `EventWorkerPool` uses `SynchronousQueue` with exactly N submissions |
| Failed processing is not counted as processed | PASS | `EventWorkerPoolTest`, runtime test |
| `GET /healthz`: `200` running, `503` stopping | PASS | Integration tests |
| `POST /events` validates and admits atomically | PASS | Fair read/write lock in `IngestionLifecycle` |
| `202` only after successful offer | PASS | Admission return value controls the response |
| Body limit enforced while reading, including chunked | PASS | `BoundedBodyReader`, declared/chunked oversized tests, exact-boundary test |
| `413` oversized, `415` unsupported type | PASS | Integration tests |
| `400` malformed JSON / invalid timestamp | PASS | Integration tests |
| `400` invalid required fields | **DEVIATION: `422`** | Existing Day 2 contract; see below |
| Loopback bind by default | PASS | `IngestionConfig`, `IngestionRuntimeTest` |
| Explicit lifecycle and atomic shutdown/admission gate | PASS | `IngestionState`, `IngestionLifecycle`, concurrency tests |
| Bounded drain, forced-stop reporting, idempotent shutdown | PASS | `IngestionRuntimeTest`, `EventWorkerPoolTest` |
| `202` documented as in-memory only | PASS | README and project status |

## The 400 vs 422 deviation

The Day 1 brief says "HTTP 400 for malformed/invalid event" and lists "invalid required fields -> 400". The committed Day 2 contract deliberately separates:

- `400` for malformed JSON, an empty body, invalid `Content-Length`, and unparseable timestamp syntax.
- `422` for a syntactically valid JSON object that fails schema validation, with an `errors[]` array naming each field.

This is a semantic refinement, not a durability or admission difference. It was preserved to avoid silently changing the already-completed Day 2 HTTP contract. If a strict Day 1 client requires `400` for every invalid event, map `ValidationException` to `400` in `HttpApi` and update the three validation integration tests and the status tables; the admission and queue behavior are unaffected.

## Verification actually run

```bash
mvn clean verify
```

Observed on 2026-11-20:

```text
Tests run: 54, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

The executable shaded JAR is:

```text
services/ingestion-service/target/ingestion-service.jar
```

A JAR smoke run on 2026-11-20 used port `18081`, queue capacity 1, one worker, a 3 s processing delay, a 512-byte body limit, and the default bind. The listener was observed as loopback, and the HTTP checks returned:

```text
valid=202
malformed=400
invalid_field=422
oversized=413
unsupported_type=415
second_admission=202
queue_full=503, Retry-After: 1
SIGTERM exit_status=143
final state=TERMINATED, processed=2, remaining=0
```

The invalid-field response was the expected existing `422` deviation, not a `400`.

## Invariant that must remain true

`202` means **accepted into the process-local bounded queue only**. It does not mean persisted, processed, or safe from a crash. The in-memory queue is lost on JVM exit until a durable transport is introduced.
