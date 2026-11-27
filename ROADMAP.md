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
| 3 | Durable state and admission limits | MySQL event/incident persistence, Flyway schema, optimistic incident versions, Redis sliding-window limiter | **Done** |
| 4 | Downstream resilience and fencing | Database-enforced epoch fencing, fenced optimistic incident updates, transactional audit rollback, Resilience4j circuit breaker, real-MySQL concurrency tests | **Done** |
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

## Current increment: Day 4 (Done)

Day 4 execution was redirected from the original durable-transport plan to
downstream incident correctness and resilience. Durable transport remains a
planned, unnumbered follow-up; `202` is still not durable.

Evidence:

- Flyway `V2` adds `incidents.epoch`, `incidents.title`, and a transactional
  `incident_audit_logs` table on MySQL 8.0.40/InnoDB.
- Epoch registration is forward-only; equal epochs are idempotent and lower
  epochs are rejected.
- Protected updates require `WHERE incident_id=? AND epoch=? AND version=?`; a
  zero-row result throws a domain exception and never reports success.
- Two real MySQL sessions with a synchronization barrier produce exactly one
  winner, one `OptimisticConcurrencyException`, and one audit row.
- A stale update leaves no audit row; a forced audit failure rolls the incident
  update back, proving the shared transaction boundary.
- Resilience4j 2.4.0 uses 50% failure rate, 200 ms slow-call threshold, 50%
  slow-call rate, 10-call window, 5 minimum calls, 5 s OPEN wait, and 3
  HALF_OPEN trials. Business exceptions are excluded.
- The trusted epoch-provider seam is defined as `TrustedIncidentEpochProvider`;
  no lease-backed implementation is shipped.
- `/healthz` exposes the process-local breaker snapshot.
- 108 tests with real MySQL/Redis, 0 skipped.

Day 3 remains verified: MySQL event persistence, duplicate-ID idempotency,
Redis Lua admission limiting, and bounded shared dependencies. See
[docs/architecture/day-04-resilience-epoch-fencing.md](docs/architecture/day-04-resilience-epoch-fencing.md),
[docs/architecture/day-03-persistence-rate-limit.md](docs/architecture/day-03-persistence-rate-limit.md),
and [docs/project-status.md](docs/project-status.md).

## Planned platform decisions

- **Lakehouse baseline:** Iceberg + Trino. Paimon is a stretch comparison, not a dependency the core demo relies on.
- **AI provider:** Groq when configured; an offline deterministic mock is always available. The demo must not require network access.
- **Report modes:** guarded mode and fast mode are measured and reported separately; do not collapse them into one headline number.
- **Transport:** Kafka is still the intended durable stream boundary after the bounded queue. Day 3 MySQL persistence is worker-side and does not make `202` durable; 202 remains explicitly non-durable.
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

## Next action after Day 4

Choose the durable transport contract before adding Kafka: event key, partition
strategy, retry/idempotency policy, and what a `202` will mean once the queue can
survive a process restart. Keep the current `202` wording until that durability
mechanism exists. MySQL persists committed worker output; it does not make queue
admission durable. Before any multi-node incident writer, define the actual
epoch issuer/lease authority; the current epoch column only enforces the token,
it does not issue one.
