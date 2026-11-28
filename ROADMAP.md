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
| 6 | Lakehouse baseline (deferred follow-on) | Iceberg tables for events/incidents; schema and partition choices; Paimon only as a stretch comparison | Planned follow-on |
| 7 | Query and evidence (deferred follow-on) | Trino queries over the lakehouse; dimension/fact access patterns; evidence query API or CLI | Planned follow-on |
| 8 | Incident correlation | Correlate events into incident candidates with explainable rules and timestamps | Planned |
| 9 | AI investigation | Groq-backed investigation path plus mandatory offline mock fallback; prompt/evidence boundaries | Planned |
| 10 | Retrieval | Qdrant-backed evidence retrieval; grounding and citation of retrieved artifacts | Planned |
| 11 | Rust LSM engine I | Memtable, WAL, basic put/get/delete, recovery tests | Planned |
| 12 | Rust LSM engine II | SSTable flush, read path, compaction and benchmark harness | Planned |
| 13 | Hardening | Metrics/tracing, request IDs, auth/TLS decision, load and failure tests | Planned |
| 14 | Performance and reports | Service load test; guarded vs fast AI report modes measured separately; documented trade-offs | Planned |
| 15 | Integration and final review | End-to-end demo: ingestion to incident to investigation; reproducible setup, benchmark evidence, limitations, interview narrative | Planned |

## Current increment: Day 5 (Done)

Day 5 adds a single long-lived, idempotent Kafka producer to the existing
bounded worker path. `202` remains queue admission only; the worker waits for
Kafka acknowledgement after the response. MySQL persistence remains in front of
the Kafka publish when both are enabled.

Evidence:

- `kafka-clients` 3.9.0 is the only new runtime dependency.
- The producer uses `acks=all`, `enable.idempotence=true`,
  `max.in.flight.requests.per.connection=5`, `batch.size=32768`, `linger.ms=20`,
  and `compression.type=lz4`.
- The record key is the validated event `source`; the value is the existing
  `EventPayload` JSON. String serializers are used.
- The `kafka` Compose profile runs `apache/kafka:3.9.0` in single-node KRaft
  mode, with a 768 MiB container limit and 512 MiB heap.
- A live smoke published 3 records to `events.raw.v1` (3 partitions, RF1). All
  used key `checkout-api`, landed on partition 2 in order, and were dumped with
  `compresscodec: lz4`.
- The app shut down in 107 ms after SIGTERM; worker drain and bounded producer
  close completed.
- 124 default tests, 0 failures, 17 skipped. The MySQL/Redis regression was not
  rerun for this task because only Kafka was in scope.

Day 4 remains verified: MySQL event persistence, epoch fencing, transactional
audit rollback, and the Resilience4j breaker. See
[docs/architecture/day-05-kafka-producer.md](docs/architecture/day-05-kafka-producer.md),
[docs/architecture/day-04-resilience-epoch-fencing.md](docs/architecture/day-04-resilience-epoch-fencing.md),
[docs/architecture/day-03-persistence-rate-limit.md](docs/architecture/day-03-persistence-rate-limit.md),
and [docs/project-status.md](docs/project-status.md).

## Planned platform decisions

- **Lakehouse baseline:** Iceberg + Trino. Paimon is a stretch comparison, not a dependency the core demo relies on.
- **AI provider:** Groq when configured; an offline deterministic mock is always available. The demo must not require network access.
- **Report modes:** guarded mode and fast mode are measured and reported separately; do not collapse them into one headline number.
- **Transport:** The Kafka producer boundary now exists, but the consumer, durable retry, outbox, and queue-survival semantics do not. Day 3 MySQL persistence and Day 5 Kafka publishing are worker-side and do not make `202` durable; 202 remains explicitly non-durable.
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

## Next action after Day 5

Define the consumer/durable-delivery contract before claiming Kafka makes
admission durable: consumer group, commit policy, replay, failure handling, and
whether an outbox replaces the current direct MySQL write. Keep the current `202`
wording until the queue can survive a process restart. MySQL persists committed
worker output and Kafka may hold published records, but neither makes queue
admission durable. Before any multi-node incident writer, define the actual
epoch issuer/lease authority; the current epoch column only enforces the token,
it does not issue one.
