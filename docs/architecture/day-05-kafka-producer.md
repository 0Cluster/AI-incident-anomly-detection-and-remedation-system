# Day 5 — Kafka Producer Boundary

## Scope

Day 5 adds one long-lived Kafka producer to the existing Java 21 ingestion
service and publishes validated events to `events.raw.v1`. It does not change
the HTTP API and does not make queue admission durable.

The increment is deliberately small:

- one shared `KafkaProducer<String, String>` per service process;
- an asynchronous publish method with an explicit success/failure future;
- worker-side acknowledgement waiting and failure accounting;
- a bounded close path owned by the existing lifecycle;
- a local single-node KRaft broker for verification.

It is not a Kafka consumer, outbox, transaction coordinator, HA deployment, or
exactly-once DB+Kafka design.

## Data flow and acknowledgement boundary

```text
HTTP request
  -> validation and rate limiting
  -> bounded in-memory queue
  -> HTTP 202 {"status":"QUEUED"}

worker
  -> MySQL insert (when persistence is enabled)
  -> Kafka publish with key = event.source
  -> wait for broker acknowledgement or failure
  -> queue.recordProcessed() or queue.recordFailed()
```

`202` is returned as soon as the event is offered to the bounded queue. It does
not wait for the MySQL commit or the Kafka acknowledgement. A process crash can
still lose an accepted-but-unprocessed event.

When persistence is enabled, the worker writes MySQL first and then publishes to
Kafka. These operations are not atomic. A successful MySQL insert followed by a
Kafka failure is counted as a failed worker operation even though the row exists.
A database failure prevents the Kafka publish. There is no outbox and no durable
retry queue, so the failure windows are:

- crash after queue admission, before MySQL: event lost from both systems;
- crash after MySQL commit, before Kafka acknowledgement: row exists, record may
  be absent;
- Kafka retry after an ambiguous producer outcome: Kafka idempotence covers its
  supported producer retry path, not arbitrary duplicate business events;
- process restart: the process-local queue and producer session are lost.

## Producer configuration

`KafkaProducerWrapper` builds the producer from `KafkaConfig` and applies these
fixed settings:

| Setting | Value |
|---|---:|
| `acks` | `all` |
| `enable.idempotence` | `true` |
| `max.in.flight.requests.per.connection` | `5` |
| `batch.size` | `32768` |
| `linger.ms` | `20` |
| `compression.type` | `lz4` |
| `key.serializer` | `StringSerializer` |
| `value.serializer` | `StringSerializer` |

The configured topic is `events.raw.v1` by default. The key is the event's
validated `source`; the value is the JSON representation of `EventPayload` from
the service's existing Jackson `ObjectMapper`. No payload is logged.

The wrapper also sets bounded producer waits:

- `delivery.timeout.ms` = `INGESTION_KAFKA_PUBLISH_TIMEOUT_MS` (default 5000);
- `request.timeout.ms` = `INGESTION_KAFKA_REQUEST_TIMEOUT_MS` (default 3000);
- `max.block.ms` = `INGESTION_KAFKA_PUBLISH_TIMEOUT_MS`;
- close timeout = `INGESTION_KAFKA_CLOSE_TIMEOUT_MS` (default 5000).

`KafkaConfig` rejects a request timeout that cannot fit inside the delivery
timeout plus the fixed 20 ms linger. The producer is created once at service
startup and reused by all workers.

## Serialization and ordering

The value serializer is `StringSerializer` because the application serializes
the existing `EventPayload` record with Jackson before calling the producer.
This preserves the event schema already used by the HTTP endpoint and the MySQL
`events` table.

Using `source` as the record key means the default partitioner normally sends all
records for one source to the same partition. The smoke test confirmed that three
events with source `checkout-api` landed on partition 2 in offset order. This is
per-key ordering, not global topic ordering. Changing the partition count or
partitioner can change the mapping; no consumer or ordering guarantee beyond the
producer/broker mechanics is claimed.

Kafka idempotence deduplicates supported producer retries within the producer
session. It does not make an arbitrary repeated HTTP event exactly-once, and it
cannot include the MySQL write in a transaction.

## Callback and failure behavior

`KafkaProducerWrapper.publish()` returns a `CompletableFuture<Void>` and uses the
Kafka callback to complete it. Synchronous send exceptions and callback failures
complete the future exceptionally; they are never converted to success.

`KafkaEventProcessor` adapts the future to the existing blocking worker contract.
The worker thread waits for acknowledgement (not the HTTP thread). On success it
records a processed event. On failure or timeout it throws `KafkaPublishException`,
the worker increments `failedCount`, and the failure is logged with event id,
source, elapsed time, and the exception type/message. Payloads and secrets are
not logged.

There is no application-level retry, fallback success, or dead-letter queue.
Kafka's own producer retries remain enabled as required by idempotence, but a
permanent serialization/configuration failure is not retried indefinitely by the
application.

## Lifecycle and shutdown

`Day3Resources` owns the producer for the process lifetime. On shutdown the
runtime stops HTTP, drains workers within `INGESTION_DRAIN_TIMEOUT_MS`, then
closes Redis, Kafka, and the Hikari pool. Kafka close uses the configured bounded
`close(Duration)` and is idempotent; a second close is a no-op. There is no
unbounded `flush()` call.

A worker that ignores interruption can still outlive the drain deadline, just as
before Day 5. If the producer cannot close within its timeout, the close call
returns or reports failure rather than hanging the whole shutdown indefinitely.

## Local broker

The repository did not contain an `infra-lite` profile or Kafka service before
Day 5. A separate `kafka` Compose profile was added rather than assuming one
existed.

| Item | Value |
|---|---|
| Image | `apache/kafka:3.9.0` |
| Mode | single-node KRaft, broker + controller |
| Host listener | `127.0.0.1:9092` |
| Topic | `events.raw.v1` |
| Partitions | 3 |
| Replication factor | 1 |
| Heap | 256 MiB initial / 512 MiB maximum |
| Container memory limit | 768 MiB |
| Log retention | 24 hours or 512 MiB |
| Volume | named `capstone-kafka-data` |

Replication factor 1 is not HA. Losing the broker or its volume loses the local
records. The broker is plaintext and loopback-only; there is no TLS or
authentication.

## Verification

### Unit/default suite

Command:

```bash
mvn clean verify
```

Result on 2026-11-28: **124 tests, 0 failures, 0 errors, 17 skipped**,
`BUILD SUCCESS`. The skipped classes are the existing MySQL/Redis integration
classes gated by `-Dday3.it=true`; the Day 5 producer tests do not need a broker.

Focused Day 5 tests:

```bash
mvn -pl services/ingestion-service \
  -Dtest=KafkaProducerWrapperTest,KafkaEventProcessorTest,KafkaConfigTest,CompositeEventProcessorTest \
  test
```

These cover the exact producer properties, topic/key/value serialization,
callback success/failure, bounded idempotent close, use-after-close, the
worker handoff, asynchronous failure accounting, and processor ordering.

### Live Kafka smoke

Only Kafka was started. MySQL and Redis were not started.

```bash
cp .env.example .env
docker compose --profile kafka up -d --wait kafka
docker exec capstone-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic events.raw.v1 \
  --partitions 3 --replication-factor 1
mvn -DskipTests package
INGESTION_PERSISTENCE_ENABLED=false \
INGESTION_RATE_LIMIT_ENABLED=false \
java -jar services/ingestion-service/target/ingestion-service.jar
```

Three fixed events were posted. Each returned HTTP `202` with
`{"status":"QUEUED"}`. After the worker acknowledged all three, `/healthz`
reported `offeredCount=3`, `acceptedCount=3`, `processedCount=3`,
`failedCount=0`.

Topic inspection:

```text
Topic: events.raw.v1  PartitionCount: 3  ReplicationFactor: 1
Partition: 0  Leader: 1  Replicas: 1  Isr: 1
Partition: 1  Leader: 1  Replicas: 1  Isr: 1
Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

Console consumer output (3 records):

```text
Partition:2  Offset:3  checkout-api  {"eventId":"evt-kafka-final-1", ...}
Partition:2  Offset:4  checkout-api  {"eventId":"evt-kafka-final-2", ...}
Partition:2  Offset:5  checkout-api  {"eventId":"evt-kafka-final-3", ...}
```

Broker log dump evidence:

```text
baseOffset: 3 ... compresscodec: lz4 ...
| offset: 3 ... key: checkout-api payload: {"eventId":"evt-kafka-final-1", ...}
baseOffset: 4 ... compresscodec: lz4 ...
baseOffset: 5 ... compresscodec: lz4 ...
```

SIGTERM shutdown evidence: the final process exited in **215 ms**. The worker drain
reported `drained=true`, `remaining=0`, `processed=3`, `failed=0`, and the Kafka
producer closed with `timeoutMillis = 5000 ms`.

Cleanup used:

```bash
docker compose --profile kafka down
```

This removed the broker container and network but intentionally kept the named
Kafka volume. No `down -v` or destructive volume cleanup was run.

## Known limitations and unverified risks

- `202` does not prove Kafka acknowledgement, MySQL persistence, or crash
  survival.
- DB and Kafka are not atomic. There is no outbox, transactional producer, or
  cross-system exactly-once claim.
- Kafka idempotence is not business-event deduplication.
- The worker waits for each acknowledgement, so throughput is bounded by worker
  count, broker round trips, and the configured delivery timeout. No throughput
  or p99 benchmark was run.
- A publish that completes after the worker timeout may still reach Kafka; the
  worker records a failure, and no business dedupe is added.
- Ordering is per source/partition as provided by the producer and broker, not
  global. The local broker has one node and replication factor 1.
- There is no consumer, consumer group, manual commit, DLQ, retry queue, outbox,
  or replay tooling.
- There is no Kafka authentication, TLS, ACL, multi-node replication, failover,
  network-partition test, sustained-load test, or HA claim.
- `/healthz` is not a Kafka readiness probe. A Kafka failure increments
  `failedCount` but does not change health status.
- The producer is process-local and its idempotent session state is lost on
  restart.

## Reproduction and cleanup

```bash
cp .env.example .env
docker compose --profile kafka up -d --wait kafka
docker exec capstone-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic events.raw.v1 \
  --partitions 3 --replication-factor 1
mvn -DskipTests package
INGESTION_PERSISTENCE_ENABLED=false \
INGESTION_RATE_LIMIT_ENABLED=false \
java -jar services/ingestion-service/target/ingestion-service.jar
```

Send the sample from the README, then consume:

```bash
docker exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic events.raw.v1 --from-beginning --max-messages 3 \
  --property print.key=true --property print.partition=true --property print.offset=true
```

Stop without deleting the volume:

```bash
docker compose --profile kafka down
```

Only run `docker compose --profile kafka down -v` when deliberately discarding
the local Kafka data.
