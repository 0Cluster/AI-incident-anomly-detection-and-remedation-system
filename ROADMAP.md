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
| 7 | Stream anomaly detection | Flink 2.0 stateful job, event-time windows, RocksDB checkpoints, structured alerts | **Done** |
| 8 | Lakehouse baseline and query | Append-only Iceberg sink through the local REST catalog and MinIO; Trino snapshot/files/count/historical verification | **Done** |
| 9 | Incident correlation and AI investigation | Correlate events into incident candidates with explainable rules and timestamps; hosted investigation plus offline mock fallback | Correlation **planned**; AI analyst slice delivered under Day 11 |
| 10 | Retrieval | Qdrant-backed evidence retrieval; grounding and citation of retrieved artifacts | **Done** — dense + BM25/RRF runbook evidence retrieval |
| 11 | Rust LSM engine I | Memtable, WAL, basic put/get/delete, recovery tests | **Deferred** — Project A AI analyst slice implemented instead |
| 12 | Rust LSM engine II | SSTable flush, read path, compaction and benchmark harness | Planned |
| 13 | Hardening | Metrics/tracing, request IDs, auth/TLS decision, load and failure tests | Planned |
| 14 | Performance and reports | Service load test; guarded vs fast AI report modes measured separately; documented trade-offs | Planned |
| 15 | Integration and final review | End-to-end demo: ingestion to incident to investigation; reproducible setup, benchmark evidence, limitations, interview narrative | Planned |

## Current increment: Day 11 (Done)

Day 11 implements the Project A AI analyst vertical slice in
`services/ai-analyst/`. It authenticates a request, derives the tenant from the
trusted bearer token, retrieves up to three distinct runbooks from Qdrant using
dense + BM25 prefetch with RRF and tenant filters, assembles a bounded
source-attributed prompt, and streams a grounded answer over SSE through a
configurable provider.

Evidence:

- `uv run ruff format --check .`, `uv run ruff check .`, and
  `uv run mypy ai_analyst`: PASS (24 source files).
- `uv run pytest -q`: 80 passed, 0 failures, 0 skipped while Qdrant
  `v1.20.3` and Redis `7.4.2-alpine` were running. Four tests are live
  integration tests; the rest are offline.
- A host-run `curl -N` smoke with the deterministic mock provider returned
  `meta`, 31 `token`, `usage`, and `done` events. Retrieval was
  `hybrid`/`degraded=false`, the three sources were distinct runbooks, usage
  was labelled `estimated` with cost `not_configured`, and `done.citations`
  contained only `S1`, the source actually cited.
- Hosted OpenAI-compatible LLM/embedding calls were **NOT RUN** without
  credentials. They are implemented and tested with `httpx.MockTransport`.
- The optional Redis quota adapter is atomic and tested but disabled by
  default. The Compose `ai` profile starts only Qdrant; the FastAPI app is
  host-run for this low-memory increment.

The hash embedding is lexical, not a semantic model. No retrieval-quality,
load, or production claim is made. Details and limitations are in
[docs/architecture/day-11-ai-analyst.md](docs/architecture/day-11-ai-analyst.md)
and [services/ai-analyst/README.md](services/ai-analyst/README.md).

## Day 8 (historical, Done)

Day 8 adds an append-only Apache Iceberg sink for the existing Day 7 alert
stream. The job appends `IncidentAlert` rows to
`lakehouse.events_summary` through the local Iceberg REST catalog and MinIO. The
table is Iceberg format v2, partitioned by `day(window_start)`, and uses Avro
data files because the stock Flink image has no Hadoop classes. Trino 476 reads
the table for snapshot, file, count, aggregate, and historical verification.

Evidence:

- Flink 2.0.0 and Iceberg 1.11.0 client/runtime; the local REST fixture server
  is 1.10.1. The used catalog operations worked across that pair; this is not a
  supported production version matrix.
- The sink uses `DistributionMode.NONE`, no equality fields, no upsert, and no
  deduplication. Every committed checkpoint appends new files and a snapshot.
- The smoke source stays open after the deterministic fixture so the job cannot
  finish before a checkpoint. The main thread waits for a newer snapshot with a
  real `flink.max-committed-checkpoint-id`; `9223372036854775807` is treated as
  the end-of-input sentinel, not checkpoint evidence.
- `mvn clean verify`: ingestion-service 168 tests (17 skipped), detection-engine
  31 tests; 0 failures/errors, `BUILD SUCCESS`.
- A bounded live smoke wrote snapshot `4327753570220745749` on Flink checkpoint
  `1` with parent `4773087280978265476`: 2 added rows, 4 total rows, 2 Avro
  files. The parent was an earlier end-of-input commit (2 rows, 1 file) and is
  retained to show append-only history.
- Trino passed: 2 append snapshots, latest checkpoint ID 1, current rows=4
  distinct_alerts=2 total=1040 errors=1040, per-rule 2 rows each with
  260/260/1.0/52.0, and historical snapshot `4773087280978265476` returned
  2 rows / 520 / 520.
- The table is append-only, so the two runs duplicate alert rows. No snapshot
  expiration, orphan-file deletion, Parquet/Hadoop runtime, or end-to-end
  Kafka-to-Iceberg exactly-once claim is implemented.

Day 7 remains done: Flink 2.0 migration, event-time windows, RocksDB
checkpointing, Kafka alerts, late-event handling, and the tested restore path.
Day 6 remains verified historically: bounded consumer, manual offsets,
idempotent MySQL replay, retry/DLQ handoff, cooperative rebalance, and bounded
shutdown. See
[docs/architecture/day-08-iceberg-lakehouse.md](docs/architecture/day-08-iceberg-lakehouse.md),
[docs/architecture/day-07-flink-anomaly-detection.md](docs/architecture/day-07-flink-anomaly-detection.md),
[docs/architecture/day-06-kafka-consumer.md](docs/architecture/day-06-kafka-consumer.md),
and [docs/project-status.md](docs/project-status.md).

## Planned platform decisions

- **Lakehouse baseline:** Iceberg + Trino, implemented in Day 8 with a local REST catalog and MinIO. Paimon remains a stretch comparison, not a dependency the core demo relies on.
- **AI provider:** one OpenAI-compatible hosted adapter when configured (usable with OpenAI or Groq); an offline deterministic mock is always available. The default demo does not require network access. Hosted calls remain unverified until credentials are supplied.
- **Retrieval:** Qdrant dense + BM25 with RRF and tenant filters is implemented for runbook evidence. It is not a semantic-quality claim; the default hash embedding is lexical.
- **Report modes:** guarded mode and fast mode are measured and reported separately; do not collapse them into one headline number. No such measurement was run in Day 11.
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

## Next action after Day 11

Define the incident-correlation contract and decide how `service_name` is
derived, because the current event schema still has only `source` and
`eventType`; the Day 11 API accepts an incident request but does not correlate
events into incidents. If the Rust LSM engine is resumed, start with the
memtable/WAL/recovery increment and keep its claims separate from the AI
analyst. Hosted provider/embedding verification requires credentials and an
explicit cost decision. Still open from earlier increments: the retry re-drive
consumer for `events.retry.v1` with a bounded delay policy and `x-handoff-id`
dedupe; an outbox or equivalent before claiming cross-system delivery; and an
actual epoch issuer/lease authority before any multi-node incident writer.
Keep the current `202` wording until the admission queue can survive a process
restart.
