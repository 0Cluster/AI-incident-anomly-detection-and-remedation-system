# 15-Day Capstone Roadmap

This is a scope-control plan, not a promise that every stretch item will fit. Completed work is marked **Done**; future work is marked **Planned**. Nothing future is described as implemented.

## Guiding constraints

- One host for the early days; infrastructure is added only when the previous boundary is verified.
- Each day must leave a runnable, documented increment.
- Real results only: no invented test counts, latencies, startup numbers, or benchmark claims.
- The AI incident platform and the Rust LSM engine are separate resume projects; do not blur their claims.
- Prefer correctness and observable failure behavior over feature count.

## Day-by-day plan

| Day | Focus | Deliverable / exit criterion | Status |
|---:|---|---|---|
| 1 | Foundation and decisions | Repository shape, project model, stack decisions, scope boundaries | Partially folded into Day 2; no separate committed code |
| 2 | Bounded ingestion | Java 21 HTTP service, validated events, bounded queue, workers, metrics, overload behavior, graceful shutdown, benchmark | **Done** |
| 3 | Durable transport | Kafka producer adapter behind the queue boundary; local broker setup; delivery/retry semantics documented | Planned |
| 4 | Stream processing | Consume events, normalize, deduplicate or explicitly document at-least-once semantics, basic incident-signal processing | Planned |
| 5 | Lakehouse baseline | Iceberg tables for events/incidents; schema and partition choices; Paimon only as a stretch comparison | Planned |
| 6 | Query and evidence | Trino queries over the lakehouse; dimension/fact access patterns; evidence query API or CLI | Planned |
| 7 | Incident correlation | Correlate events into incident candidates with explainable rules and timestamps | Planned |
| 8 | AI investigation | Groq-backed investigation path plus mandatory offline mock fallback; prompt/evidence boundaries | Planned |
| 9 | Retrieval | Qdrant-backed evidence retrieval; grounding and citation of retrieved artifacts | Planned |
| 10 | Rust LSM engine I | Memtable, WAL, basic put/get/delete, recovery tests | Planned |
| 11 | Rust LSM engine II | SSTable flush, read path, compaction and benchmark harness | Planned |
| 12 | Hardening | Metrics/tracing, request IDs, auth/TLS decision, load and failure tests | Planned |
| 13 | Performance and reports | Service load test; guarded vs fast AI report modes measured separately; documented trade-offs | Planned |
| 14 | Integration | End-to-end demo: ingestion to incident to investigation; failure-mode walkthrough | Planned |
| 15 | Final review | Reproducible setup, docs, benchmark evidence, limitations, interview narrative | Planned |

## Current increment: Day 2 (Done)

Evidence:

- `services/ingestion-service`: Java 21, JDK `HttpServer`, Jackson, bounded `ArrayBlockingQueue`, platform workers, virtual-thread HTTP executor.
- 51 passing tests, including real HTTP integration tests and deterministic concurrency tests.
- Executable shaded JAR smoke-tested with SIGTERM drain to `TERMINATED`.
- Standalone virtual-thread vs platform-thread benchmark with actual results.
- Architecture, learning, status, and decision records.

See [docs/architecture/day-02-ingestion.md](docs/architecture/day-02-ingestion.md) and [docs/project-status.md](docs/project-status.md).

## Planned platform decisions

- **Lakehouse baseline:** Iceberg + Trino. Paimon is a stretch comparison, not a dependency the core demo relies on.
- **AI provider:** Groq when configured; an offline deterministic mock is always available. The demo must not require network access.
- **Report modes:** guarded mode and fast mode are measured and reported separately; do not collapse them into one headline number.
- **Transport:** Kafka is the intended durable boundary after Day 2. Until then, 202 remains explicitly non-durable.
- **Rust engine:** separate module/project with its own tests and benchmarks; do not claim LSM behavior until it exists.

## Exit criteria for the capstone

The final repository should make these statements true and verifiable:

1. A reviewer can build and run the project from a clean checkout.
2. The ingestion service rejects malformed/oversized/overloaded input with the documented statuses and does not silently grow memory without bound.
3. At least one end-to-end incident investigation path is demonstrable, with evidence and a mock fallback.
4. The Rust LSM engine has tests, recovery behavior, and honest benchmarks.
5. Documentation separates implemented, verified, and planned work.
6. All performance claims include methodology and caveats.

## Explicit non-goals for the 15 days

- A production multi-tenant SaaS platform.
- Exactly-once delivery claims without the mechanism to support them.
- Kubernetes-scale deployment or a full security certification.
- Training a foundation model.
- A complete query optimizer or storage engine beyond the documented LSM scope.

## Next action after Day 2

Choose the durable transport contract before adding Kafka: event key, partition strategy, retry/idempotency policy, and what a 202 will mean once the queue can survive a process restart. Do not change the current 202 wording until that durability mechanism exists.
