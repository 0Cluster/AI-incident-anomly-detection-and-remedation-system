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
| 5 | Durable transport boundary | Idempotent Kafka producer, bounded worker acknowledgement handling, local KRaft smoke verification; `202` remains queue admission | **Done** |
| 6 | Resilient transport consumer | Bounded Kafka consumer, manual next-offset commits, idempotent MySQL replay, retry/DLQ handoff, cooperative rebalance, bounded shutdown | **Done** |
| 7 | Lakehouse baseline and query (deferred follow-on) | Iceberg tables for events/incidents plus Trino access patterns; Paimon only as a stretch comparison | Planned follow-on |
| 8 | Incident correlation | Correlate events into incident candidates with explainable rules and timestamps | Day 7 (basic anomaly rules) |
| 9 | AI investigation | Groq-backed investigation path plus mandatory offline mock fallback; prompt/evidence boundaries | Planned |
| 10 | Retrieval | Qdrant-backed evidence retrieval; grounding and citation of retrieved artifacts | Planned |
| 11 | Rust LSM engine I | Memtable, WAL, basic put/get/delete, recovery tests | Planned |
| 12 | Rust LSM engine II | SSTable flush, read path, compaction and benchmark harness | Planned |
| 13 | Hardening | Metrics/tracing, request IDs, auth/TLS decision, load and failure tests | Planned |
| 14 | Performance and reports | Service load test; guarded vs fast AI report modes measured separately; documented trade-offs | Planned |
| 15 | Integration and final review | End-to-end demo: ingestion to incident to investigation; reproducible setup, benchmark evidence, limitations, interview narrative | Planned |

## Current increment: Day 6 (Done)

Day 6 adds one bounded consumer for the existing `events.raw.v1` topic. It uses
raw byte deserialization, decodes and validates in application code, persists
through the existing idempotent MySQL path, and commits explicit next offsets
only after a database success or an acknowledged retry/DLQ handoff.

Evidence:

- One owner thread performs poll/subscribe/pause/resume/seek/commit/close.
  Fixed workers process records and never touch the consumer.
- Auto-commit is disabled. The per-partition contiguous frontier preserves
  ordering and prevents a higher completion from advancing past unfinished work.
- A database success followed by a commit failure replays; the `events.event_id`
  primary key returns `DUPLICATE`. A handoff acknowledgement followed by a
  commit failure can duplicate the handoff; `x-handoff-id` is stable.
- Malformed payloads go to `events.dlq.v1` as a JSON envelope with Base64
  original bytes. Transient dependency failures go to `events.retry.v1` with
  the original bytes and bounded headers.
- The retry topic is a durable handoff only. No retry re-drive consumer, delay
  scheduler, tiered retry family, outbox, or exactly-once claim is implemented.
- Cooperative revoke drains and commits while still owned; lost partitions are
  never committed; late completions are fenced by assignment epoch. Shutdown
  uses `wakeup()` with bounded drain, commit, dispatcher, and consumer close.
- 168 default tests, 0 failures, 17 skipped; 43 focused consumer tests.
- A bounded Kafka + MySQL smoke consumed three idempotent duplicate events,
  committed next offset 3 on partition 2 with lag 0, routed one malformed record
  to the DLQ, and routed one transient database failure to the retry topic.
  SIGTERM shutdown completed in 2920 ms while MySQL was already stopped.

Day 5 remains verified: idempotent producer, bounded worker acknowledgement, and
local KRaft smoke. Day 4 remains verified: MySQL event persistence, epoch
fencing, transactional audit rollback, and the Resilience4j breaker. See
[docs/architecture/day-06-kafka-consumer.md](docs/architecture/day-06-kafka-consumer.md),
[docs/architecture/day-05-kafka-producer.md](docs/architecture/day-05-kafka-producer.md),
[docs/architecture/day-04-resilience-epoch-fencing.md](docs/architecture/day-04-resilience-epoch-fencing.md),
[docs/architecture/day-03-persistence-rate-limit.md](docs/architecture/day-03-persistence-rate-limit.md),
and [docs/project-status.md](docs/project-status.md).

## Planned platform decisions

- **Lakehouse baseline:** Iceberg + Trino. Paimon is a stretch comparison, not a dependency the core demo relies on.
- **AI provider:** Groq when configured; an offline deterministic mock is always available. The demo must not require network access.
- **Report modes:** guarded mode and fast mode are measured and reported separately; do not collapse them into one headline number.
- **Transport:** The Kafka producer and bounded consumer boundaries now exist, but retry re-drive, delay scheduling, an outbox, and queue-survival semantics do not. Day 3 MySQL persistence, Day 5 Kafka publishing, and Day 6 consumer replay are worker-side and do not make `202` durable; 202 remains explicitly non-durable.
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

## Next action after Day 6

Build the retry re-drive path before claiming automated recovery: a bounded
consumer for `events.retry.v1` that republishes the original bytes to the raw
topic with an incremented `x-retry-count`, a bounded delay scheduler (or an
explicitly documented no-delay policy), and a dedupe policy based on
`x-handoff-id`. Keep the current `202` wording until the admission queue can
survive a process restart; the consumer makes replay of broker records safer,
not admission durable. Decide whether an outbox replaces the direct MySQL write
before claiming cross-system delivery. Before any multi-node incident writer,
define the actual epoch issuer/lease authority; the current epoch column only
enforces the token, it does not issue one.
