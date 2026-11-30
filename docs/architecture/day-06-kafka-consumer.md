# Day 6: Bounded, Resilient Kafka Consumer

**Status:** implemented and verified on 2026-11-29 with Java 21.0.12.1, `kafka-clients` 3.9.0, `apache/kafka:3.9.0`, and an ephemeral MySQL 8.0.40 container. The final full suite was rerun on 2026-11-30 after the last assignment-resume and shutdown-bound edits.

## Scope

Day 6 adds a single long-lived consumer for the existing `events.raw.v1`
topic. It decodes raw bytes in application code, validates with the existing
`EventValidator`, persists through the existing `JdbcEventProcessor` /
`EventStore` path, and hands permanent or transient failures to a documented
retry/DLQ contract.

The guarantee is **at-least-once**, not exactly-once:

- a database success followed by a commit failure can replay the record; the
  `events.event_id` primary key makes that replay idempotent;
- an acknowledged retry/DLQ handoff followed by a commit failure can duplicate
  the handoff; the stable `x-handoff-id` lets a future re-drive consumer
  deduplicate it;
- no outbox, Kafka transaction, or cross-system atomic commit exists.

This increment writes a durable retry handoff. It does **not** ship a retry
re-drive consumer, a delay scheduler, or a backoff-tier topic family. The retry
topic is a handoff boundary for future work, not an automatic recovery loop.

## Topic contract

| Topic | Role | Key | Value | Notes |
|---|---|---|---|---|
| `events.raw.v1` | Source | Event `source` string bytes | Event JSON bytes | Existing Day 5 producer contract. The consumer uses `ByteArrayDeserializer` and validates in application code. |
| `events.retry.v1` | Durable transient-failure handoff | Original raw key bytes | Original raw value bytes | No delay tiers. A future re-drive must republish to the raw topic with an incremented `x-retry-count`. |
| `events.dlq.v1` | Permanent-failure envelope | Original raw key bytes | JSON `DlqEnvelope` | Original key/value are Base64 encoded, so malformed UTF-8 or JSON is preserved. |

The local Compose broker has topic auto-creation enabled and creates new topics
with 3 partitions and replication factor 1. Shared environments should create
the three topics explicitly with the same partition count. The names are
versioned with `.v1`; there are no overlapping `events.retry.10s.v1` or similar
families in this increment.

### Handoff headers

Headers are bounded and contain no stack traces, SQL statements, credentials, or
payload contents.

| Header | Meaning |
|---|---|
| `x-handoff-kind` | `retry` or `dlq` |
| `x-handoff-id` | Stable `originTopic:partition:offset:attempt` identity |
| `x-original-topic` | Source topic |
| `x-original-partition` | Source partition |
| `x-original-offset` | Source offset |
| `x-timestamp` | Source record timestamp as ISO-8601, when present |
| `x-original-timestamp` | Source record timestamp in epoch milliseconds |
| `x-event-id` | Decoded event id when available |
| `x-retry-count` | Attempt number for this handoff |
| `x-retry-max-attempts` | Configured maximum (`3` by default) |
| `x-error-class` | Bounded exception class name |
| `x-error-reason` | Sanitized, single-line reason capped at 512 characters |
| `x-correlation-id` | Existing correlation id, else event id, else handoff id |
| `x-content-type` | `application/json` |

`DlqEnvelope` repeats the routing fields and includes
`originalKeyBase64`, `originalValueBase64`, `eventId`, optional event type and
event timestamp, `retryCount`, `errorClass`, `errorReason`, `correlationId`, and
`handoffId`. Null optional fields are omitted by the service's Jackson
configuration.

## Components

| Component | Responsibility |
|---|---|
| `KafkaConsumerConfig` | Environment parsing, defaults, bounds, and topic-separation validation |
| `KafkaConsumerClient` | One `KafkaConsumer<byte[], byte[]>`; classic group protocol plus `CooperativeStickyAssignor` |
| `KafkaConsumerLoop` | Sole owner thread: subscribe, poll, pause/resume, seek, commit, close |
| `BoundedWorkerDispatcher` | Fixed workers plus bounded `ArrayBlockingQueue`; non-blocking submit from the owner |
| `EventDecoder` | Byte-size check, JSON parse, existing schema validation, permanent-vs-unexpected classification |
| `ConsumerRecordProcessor` | Worker-side persist/handoff policy and acknowledgement wait |
| `KafkaHandoffPublisher` | Separate raw-byte producer for retry/DLQ, `acks=all`, idempotence, bounded delivery |
| `HandoffRecordFactory` | Retry bytes and DLQ envelope, headers, stable handoff id, sanitized reasons |
| `PartitionOffsetFrontier` | Contiguous next-offset tracking; out-of-order safe |
| `ConsumerMetrics` / `ConsumerMetricsSnapshot` | Process-local counters and gauges exposed through `/healthz` |

## Threading model

Only `KafkaConsumerLoop`'s owner thread calls `KafkaConsumer` methods. Workers
receive a `ConsumerRecord` and return an immutable `ConsumerOutcome` through a
bounded completion queue. Workers never call `subscribe`, `poll`, `pause`,
`resume`, `seek`, `commit`, or `close`.

Per partition, at most one record is in flight. The pending queue is bounded
(`50` records by default). If a poll would exceed it, the owner seeks back to the
unaccepted record and pauses the partition; no record is dropped and no worker
is blocked by the owner.

The dispatcher queue is bounded (`8` by default). A rejected submit pauses the
partition. High aggregate load pauses partitions; low load resumes them. The
owner continues polling for heartbeats and completion events even while
partitions are paused.

## Offset and idempotency mechanics

For each assigned partition the loop keeps:

- the broker-committed offset (or no offset);
- a contiguous completion frontier whose value is the next offset safe to
  commit;
- one optional in-flight offset and the assignment epoch that owns it.

A record becomes complete only when:

1. the database insert/duplicate succeeds, or
2. the retry handoff is acknowledged by the broker, or
3. the DLQ handoff is acknowledged by the broker.

Only then does the owner advance the partition frontier. It commits an explicit
`Map<TopicPartition, OffsetAndMetadata>` containing the **next** offset, never
the processed offset. Auto-commit is disabled. A higher completion cannot move
the frontier past an unfinished lower offset; the frontier test covers this
out-of-order case.

Replay cases:

| Failure point | Result | Safety mechanism |
|---|---|---|
| DB succeeds, commit fails | Record replays | `events.event_id` primary key returns `DUPLICATE`; no second row |
| Handoff acknowledged, commit fails | Handoff may duplicate | Same `x-handoff-id` for the same origin and attempt |
| Handoff publish fails/timeouts | No source commit | Partition is paused/blocked; owner never commits past the record |
| Worker interrupted | No source commit | Completion is not marked safe; shutdown drain is bounded |
| Partition revoked after DB success | Commit is attempted while still owned | Revoke callback pauses, drains, commits safe offsets, then removes state |
| Partition lost | No commit | State removed immediately; late completion is stale and ignored |

## Failure classification

| Condition | Route |
|---|---|
| Empty, oversized, malformed JSON, invalid UTF-8, schema/field validation failure | `events.dlq.v1` |
| Transient database/dependency failure after `JdbcEventProcessor` retries | `events.retry.v1` |
| Retry attempt exceeds `INGESTION_CONSUMER_RETRY_MAX_ATTEMPTS` | `events.dlq.v1` |
| Retry/DLQ broker acknowledgement failure or timeout | No commit; partition blocked |
| Unexpected worker exception | No commit; partition blocked |

Database authentication, schema, and pool failures are dependency failures, not
malformed payloads. They are routed to retry rather than DLQ.

## Rebalance behavior

The consumer group uses `group.protocol=classic` and
`CooperativeStickyAssignor`; it does not use `group.protocol=consumer`.

- **Assigned:** read the broker-committed offset, initialize the frontier, create
  a new assignment epoch, and start accepting records.
- **Revoked:** mark partitions revoking, pause them, drain in-flight work within
  `INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS`, commit safe next offsets while
  still owned, then remove state.
- **Lost:** remove state immediately without committing. A late worker completion
  has an old epoch and is counted as stale.
- **Stale completion:** ignored; it cannot advance a new assignment's frontier.

The revoke drain does not call `poll` recursively. It waits on the bounded
completion queue and then returns to Kafka's rebalance callback.

## Shutdown

`close()` sets the shutdown flag and calls `wakeup()`. The owner catches
`WakeupException`, stops polling, marks all owned partitions revoking, drains
in-flight work within the configured deadline, commits safe offsets, closes the
worker dispatcher, and closes the consumer. The caller joins the owner with a
bound of `shutdownTimeout + rebalanceDrainTimeout + 2 * commitTimeout +
closeTimeout + 1 s`, covering a rebalance callback that was already in progress
when `wakeup()` arrived.

There is no `Thread.sleep()` in the poll thread and no unbounded flush or join.
If a worker ignores interruption, the process can still outlive the deadline;
Java cannot safely kill that thread.

## Metrics and logging

`/healthz` includes `consumerMetrics` when the consumer is wired. The supplier
reads cached counters only; it never calls Kafka from the HTTP thread.

| Signal | Meaning |
|---|---|
| `recordsConsumed`, `dispatched`, `recordsProcessed` | Poll and worker progress |
| `permanentFailures`, `processingFailures` | Decode/validation vs dependency failures |
| `retryPublished`, `dlqPublished`, `handoffFailures` | Handoff outcomes |
| `noCommit`, `interrupted`, `staleCompletions` | Unsafe or fenced outcomes |
| `commitSuccesses`, `commitFailures`, `commitLatencyNanos` | Explicit commit behavior; latency is cumulative |
| `pollCount`, `pollErrors`, `lastPollGapNanos`, `maxPollGapNanos` | Poll liveness |
| `assignedPartitions`, `revokedPartitions`, `lostPartitions` | Rebalance participation |
| `duplicateSkipped` | Already-completed offsets skipped during replay |
| `pauseCount`, `pauseNanos`, `pausedPartitions` | Backpressure behavior |
| `workerQueueDepth`, `activeWorkers` | Bounded worker load |
| `lagByPartition` | Owner-thread `currentLag` observations |

Logs use topic/partition/offset/event id/attempt and sanitized reasons. They do
not log payloads or stack traces in Kafka headers. Handoff failure and no-commit
outcomes are warning-level because they require operator attention.

## Configuration

The consumer starts only when `INGESTION_CONSUMER_ENABLED=true`,
`INGESTION_PERSISTENCE_ENABLED=true`, and `INGESTION_KAFKA_ENABLED=true`.
Otherwise it is disabled with a logged reason; there is no silent fallback.

| Variable | Default | Bound |
|---|---:|---|
| `INGESTION_CONSUMER_ENABLED` | `true` | boolean |
| `INGESTION_CONSUMER_GROUP_ID` | `ingestion-service-consumer` | non-blank |
| `INGESTION_CONSUMER_CLIENT_ID` | `ingestion-consumer` | non-blank |
| `INGESTION_CONSUMER_RAW_TOPIC` | `INGESTION_KAFKA_TOPIC` (`events.raw.v1`) | valid topic, distinct |
| `INGESTION_CONSUMER_RETRY_TOPIC` | `events.retry.v1` | valid topic, distinct |
| `INGESTION_CONSUMER_DLQ_TOPIC` | `events.dlq.v1` | valid topic, distinct |
| `INGESTION_CONSUMER_MAX_POLL_RECORDS` | `25` | 1–100 |
| `INGESTION_CONSUMER_MAX_POLL_INTERVAL_MS` | `120000` | 1,000–600,000 |
| `INGESTION_CONSUMER_WORKER_COUNT` | `4` | 1–32 |
| `INGESTION_CONSUMER_DISPATCH_QUEUE_CAPACITY` | `8` | 1–1,000 |
| `INGESTION_CONSUMER_PENDING_PER_PARTITION` | `50` | ≥ max poll records, ≤ 1,000 |
| `INGESTION_CONSUMER_POLL_TIMEOUT_MS` | `500` | 10–5,000 |
| `INGESTION_CONSUMER_COMMIT_TIMEOUT_MS` | `5000` | 100–30,000 |
| `INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS` | `5000` | 100–30,000 |
| `INGESTION_CONSUMER_SHUTDOWN_TIMEOUT_MS` | `10000` | 100–60,000 |
| `INGESTION_CONSUMER_MAX_RECORD_BYTES` | `65536` | 1,024–1,048,576 |
| `INGESTION_CONSUMER_RETRY_MAX_ATTEMPTS` | `3` | 1–10 |

The consumer also uses `enable.auto.commit=false`,
`auto.offset.reset=earliest`, `ByteArrayDeserializer`, and 1 MiB fetch limits.

## Verification

Default suite:

```text
mvn clean verify
Tests run: 168, Failures: 0, Errors: 0, Skipped: 17
BUILD SUCCESS
```

The 17 skips are the existing MySQL/Redis integration classes gated by
`-Dday3.it=true`. The focused consumer suite is 43 tests:

```bash
mvn -pl services/ingestion-service \
  -Dtest='com.platform.ingestion.consumer.*Test' test
```

Acceptance coverage:

| Requirement | Test evidence |
|---|---|
| Valid payload persisted idempotently | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| DB success then commit failure replays safely | `KafkaConsumerLoopTest.databaseSuccessThenCommitFailureReplaysWithoutDuplicateBusinessEffect` |
| Malformed payload to DLQ | `EventDecoderTest`, `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Transient DB failure to retry | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Handoff failure/timeout does not commit | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Duplicate handoff identity is stable | `HandoffRecordFactoryTest`, `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Contiguous frontier is out-of-order safe | `PartitionOffsetFrontierTest` |
| Per-partition ordering | `KafkaConsumerLoopTest.samePartitionProcessesInOffsetOrder` |
| Different partitions can proceed independently | `KafkaConsumerLoopTest.differentPartitionsCanBeDispatchedConcurrently` |
| Bounded queue pauses and resumes | `KafkaConsumerLoopTest.boundedQueuePausesAndThenResumesPartitions` |
| Revoke/lost fencing | `KafkaConsumerLoopTest.revokeDrainsWithinDeadlineAndCommitsOnlySafeOffsets`, `lostPartitionIsNeverCommittedAndLateCompletionIsFenced` |
| Bounded wakeup shutdown | `KafkaConsumerLoopTest.shutdownWakesOwnerAndClosesConsumer` |

### Live Kafka + MySQL smoke

The smoke used an isolated topic family and an ephemeral MySQL container with no
named volume. Redis was disabled. Kafka used the existing local KRaft profile and
retained named volume. Commands were run from the repository root with the
packaged JAR:

```bash
docker compose --env-file .env.example --profile kafka up -d --wait kafka
docker run -d --rm --name capstone-day6-mysql \
  -e MYSQL_ROOT_PASSWORD=... -e MYSQL_DATABASE=incidents \
  -e MYSQL_USER=incident -e MYSQL_PASSWORD=... \
  -p 127.0.0.1:13306:3306 mysql:8.0.40 ...

INGESTION_PORT=18086 \
INGESTION_DB_URL='jdbc:mysql://127.0.0.1:13306/incidents?...' \
INGESTION_DB_USER=incident \
INGESTION_DB_PASSWORD=... \
INGESTION_RATE_LIMIT_ENABLED=false \
INGESTION_KAFKA_TOPIC=events.raw.smoke.v1 \
INGESTION_CONSUMER_RAW_TOPIC=events.raw.smoke.v1 \
INGESTION_CONSUMER_RETRY_TOPIC=events.retry.smoke.v1 \
INGESTION_CONSUMER_DLQ_TOPIC=events.dlq.smoke.v1 \
INGESTION_CONSUMER_GROUP_ID=ingestion-day6-smoke \
java -jar services/ingestion-service/target/ingestion-service.jar
```

Observed:

- Three HTTP `202` events were inserted by the HTTP worker, then consumed again
  by the consumer. The consumer logged three `event persistence duplicate`
  outcomes, `/healthz` reported `recordsConsumed=3`, `recordsProcessed=3`, and
  the group committed next offset `3` on partition 2 with lag `0`.
- A raw `not-json` record produced `permanentFailures=1`, `dlqPublished=1`, and
  a DLQ envelope with `x-handoff-id=events.raw.smoke.v1:2:3:0`,
  `x-error-reason=malformed JSON`, original key `checkout-api`, and Base64
  original value `bm90LWpzb24=`. The group committed next offset `4`.
- MySQL was stopped, then a valid raw record was produced directly. The consumer
  logged `SQLException[SQLState=08S01]`, published to
  `events.retry.smoke.v1` with `x-handoff-id=...:2:4:1`, and committed next
  offset `5`. No source offset was committed before the retry acknowledgement.
- SIGTERM shutdown completed in **2920 ms**. Hikari waited about 2 seconds because
  MySQL was already stopped; consumer wakeup, owner join, handoff producer close,
  raw producer close, and DB close all completed within their bounds.

Cleanup used `docker compose --profile kafka down` without `-v`; the ephemeral
MySQL container was removed by `--rm`. No Docker volume was deleted. The retained
Kafka volume now contains the smoke topics; they were intentionally not deleted
as part of this run.

## Limitations

- No retry re-drive consumer, delay scheduler, or tiered backoff. The retry topic
  is a durable handoff only.
- No outbox, Kafka transaction, or exactly-once DB+Kafka claim. `202` remains
  queue admission only.
- No production readiness, multi-node HA, broker failover, or replication claim.
  The local broker is one KRaft node with replication factor 1.
- No sustained-load, p99, crash-recovery, or network-partition test. The smoke was
  bounded to a few records.
- The Day 3/4 MySQL/Redis regression was not rerun for Day 6; the live check used
  MySQL only and disabled Redis.
- Handoff producer idempotence is process-local; a new producer session has new
  idempotent state. Stable `x-handoff-id` is the application-level duplicate
  signal for a future re-drive.
- DLQ Base64 encoding increases stored size; it is chosen to preserve arbitrary
  malformed bytes.
- The consumer is process-local and has no shared metrics registry, tracing, or
  alerting integration.

## Malformed-to-DLQ reproduction

```bash
printf 'checkout-api:not-json\n' |
  docker exec -i capstone-kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server 127.0.0.1:9092 \
    --topic events.raw.v1 \
    --property parse.key=true --property key.separator=:

docker exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic events.dlq.v1 --from-beginning --max-messages 1 \
  --property print.key=true --property print.partition=true \
  --property print.offset=true --property print.headers=true
```

Expected: one DLQ record with `x-handoff-kind=dlq`, a stable handoff id, a
bounded error reason, and a JSON envelope containing Base64 original bytes.
