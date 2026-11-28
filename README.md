# Distributed AI Event & Incident Intelligence Platform

A 15-day capstone monorepo with two resume projects:

1. **Distributed AI incident platform**: event ingestion, incident persistence, lakehouse analytics, and an AI-assisted investigation workflow.
2. **Rust LSM-tree key-value engine**: a storage engine written from first principles.

The repository is built in small, verifiable increments. The current increment is **Day 5: a long-lived, idempotent Kafka producer boundary that publishes validated events to `events.raw.v1`**.

> **202 still means queued only.** A worker may persist accepted events to MySQL and publish them to Kafka after the response, but `202` does not wait for either the database commit or a broker acknowledgement. A crash can still lose an accepted-but-unprocessed event. There is no outbox or exactly-once claim.
>
> **Kafka idempotence is not business exactly-once.** `enable.idempotence=true` deduplicates Kafka's supported producer retries within its producer-session semantics. It does not deduplicate arbitrary repeated business events and cannot atomically include the MySQL insert.
>
> **429 means the Redis admission quota rejected the request.** It is not a durable database or Kafka rejection. The default quota is 100 validated requests per event `source` per rolling 1-second window, using Redis server time.
>
> **Epoch fencing is not leader election.** `incidents.epoch` stores a monotonic fencing token, but no lease authority, Raft implementation, or distributed lock exists here. The caller must obtain the epoch from an external owner before protected writes.

## Current status

Verified on 2026-11-28 with Java 21.0.12.1, Kafka client 3.9.0, and the `apache/kafka:3.9.0` single-node KRaft broker:

- `mvn clean verify`: **124 tests discovered, 107 executed, 17 skipped** (integration classes are gated). `BUILD SUCCESS`.
- Kafka producer unit tests cover the exact producer properties, topic/key/value serialization, callback success/failure, bounded idempotent close, and worker accounting of failed asynchronous publishes.
- A bounded live smoke published 3 events to `events.raw.v1`. The broker topic had 3 partitions and replication factor 1; all 3 records used key `checkout-api`, landed on partition 2, and were consumed in order. The broker log dump showed `compresscodec: lz4`.
- The final app exited in 215 ms after SIGTERM; worker drain and Kafka close both completed within their configured bounds.
- The Day 3/4 MySQL and Redis integration regression was **not rerun for Day 5** because this task's scope explicitly limited live dependencies to Kafka. Day 4's verified results remain in [docs/project-status.md](docs/project-status.md).
- Flyway, epoch fencing, optimistic incident writes, transactional audit rollback, and the Resilience4j `incident-db-write` breaker remain implemented as verified on Day 4.
- Full Day 5 details and limitations are in [docs/architecture/day-05-kafka-producer.md](docs/architecture/day-05-kafka-producer.md).

## Quick start

Requirements: JDK 21, Maven 3.10+, Docker Compose (or Podman with a Compose provider), and the local images named in [compose.yaml](compose.yaml).

### Day 5 Kafka-only smoke (no MySQL or Redis)

The `kafka` profile is a single-node KRaft broker. It is not HA, and its topic
replication factor is 1.

```bash
cp .env.example .env
# .env is required by Compose interpolation even when only Kafka starts.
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

This starts only Kafka. Kafka publishing is enabled by default with bootstrap
servers `127.0.0.1:9092`; the two disabled flags keep MySQL and Redis out of the
smoke. The JAR runs on the host and binds to loopback by default. HTTP `202`
still means bounded-queue admission, not a Kafka acknowledgement.

Submit a valid event:

```bash
curl -i -X POST http://127.0.0.1:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "eventId": "evt-101",
    "eventType": "payment.failed",
    "timestamp": "2026-11-16T12:00:00Z",
    "source": "checkout-api",
    "payload": {"amount": 42, "currency": "USD"}
  }'
```

Expected:

```http
HTTP/1.1 202 Accepted
Content-Type: application/json; charset=utf-8

{"eventId":"evt-101","status":"QUEUED"}
```

Read process/queue metrics:

```bash
curl -s http://127.0.0.1:8080/healthz
```

Consume the record from the broker (the key should be `checkout-api`):

```bash
docker exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic events.raw.v1 --from-beginning --max-messages 1 \
  --property print.key=true --property print.partition=true --property print.offset=true
```

Stop only the Kafka profile (keeps the named Kafka volume):

```bash
docker compose --profile kafka down
```

Use `docker compose --profile kafka down -v` only when intentionally discarding
the local Kafka log volume.

### Full stack with MySQL and Redis

```bash
set -a
. ./.env
set +a

docker compose --profile db up -d mysql redis
docker compose --profile kafka up -d --wait kafka
mvn -Dday3.it=true clean verify
java -jar services/ingestion-service/target/ingestion-service.jar
```

With defaults, the JAR needs MySQL, Redis, and Kafka. Flyway creates/updates the
schema at startup. The Day 4 MySQL-only fencing/concurrency tests need only
MySQL; start Redis separately when running the Day 3 limiter regression.

Query a durable event row after persistence is enabled:

```bash
docker exec -it capstone-mysql \
  mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" \
  -e "SELECT event_id, event_type, event_timestamp, source, JSON_EXTRACT(payload, '$.amount') AS amount, ingested_at FROM events;"
```

Stop only the database profile (keeps the named MySQL volume):

```bash
docker compose --profile db down
```

Delete containers and the named MySQL volume (destructive):

```bash
docker compose --profile db down -v
```

Redis has no volume and is intentionally disposable; losing it loses current limiter entries. MySQL and Kafka data remain until their named volumes are removed.

## Configuration

All runtime configuration is environment-driven; `IngestionConfig`, `Day3Config`, and `KafkaConfig` are the readers. The Day 4 breaker and the Kafka durability settings below are fixed production values with no environment override.

| Environment variable | Default | Meaning |
|---|---:|---|
| `INGESTION_PORT` | `8080` | HTTP port; `0` selects an ephemeral port |
| `INGESTION_BIND_ADDRESS` | `127.0.0.1` | Bind address; no auth/TLS, so loopback by default |
| `INGESTION_BACKLOG` | `1024` | TCP accept backlog |
| `INGESTION_QUEUE_CAPACITY` | `1000` | Bounded in-memory event queue capacity |
| `INGESTION_WORKER_COUNT` | `4` | Fixed platform-thread processing workers |
| `INGESTION_MAX_BODY_BYTES` | `65536` | Hard HTTP body ceiling, enforced while reading |
| `INGESTION_MAX_PAYLOAD_BYTES` | `32768` | Maximum serialized `payload` size |
| `INGESTION_MAX_PAYLOAD_DEPTH` | `32` | Maximum nesting depth of `payload` |
| `INGESTION_POLL_TIMEOUT_MS` | `250` | Worker queue poll timeout |
| `INGESTION_PROCESSING_DELAY_MS` | `0` | Placeholder delay when persistence is disabled |
| `INGESTION_HTTP_GRACE_SECONDS` | `10` | `HttpServer.stop` grace for in-flight HTTP |
| `INGESTION_DRAIN_TIMEOUT_MS` | `8000` | Worker drain deadline before forced interrupt |
| `INGESTION_DEBUG_HEADERS` | `false` | Adds `X-Request-Thread-Virtual` for verification |
| `INGESTION_PERSISTENCE_ENABLED` | `true` | Worker writes events to MySQL |
| `INGESTION_DB_URL` | local `incidents` URL | JDBC URL; defaults to loopback, no TLS, UTC |
| `INGESTION_DB_USER` | `incident` | Application DB user |
| `INGESTION_DB_PASSWORD` | required when persistence is enabled | Application DB password; never committed |
| `INGESTION_DB_POOL_SIZE` | `4` | HikariCP maximum pool size |
| `INGESTION_DB_CONNECTION_TIMEOUT_MS` | `2000` | HikariCP connection acquisition timeout |
| `INGESTION_PERSISTENCE_MAX_ATTEMPTS` | `3` | Bounded transient-SQL retry attempts per event |
| `INGESTION_RATE_LIMIT_ENABLED` | `true` | Enables the Redis limiter on `POST /events` |
| `INGESTION_REDIS_HOST` | `127.0.0.1` | Redis host |
| `INGESTION_REDIS_PORT` | `6379` | Redis port |
| `INGESTION_REDIS_PASSWORD` | empty | Optional Redis password |
| `INGESTION_REDIS_DATABASE` | `0` | Redis database index |
| `INGESTION_REDIS_TIMEOUT_MS` | `250` | Jedis connect/socket timeout |
| `INGESTION_RATE_LIMIT_WINDOW_MS` | `1000` | Rolling window |
| `INGESTION_RATE_LIMIT_QUOTA` | `100` | Distinct request IDs allowed per source per window |
| `INGESTION_RATE_LIMIT_FAIL_OPEN` | `false` | If true, dependency failure allows with a degraded metric; default fails closed |
| `INGESTION_KAFKA_ENABLED` | `true` | Publish validated events through the shared Kafka producer |
| `INGESTION_KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Host-resolvable Kafka bootstrap servers |
| `INGESTION_KAFKA_TOPIC` | `events.raw.v1` | Destination topic |
| `INGESTION_KAFKA_CLIENT_ID` | `ingestion-service` | Producer client id |
| `INGESTION_KAFKA_PUBLISH_TIMEOUT_MS` | `5000` | Delivery timeout and worker acknowledgement wait |
| `INGESTION_KAFKA_REQUEST_TIMEOUT_MS` | `3000` | Per-request timeout; must fit inside the delivery timeout |
| `INGESTION_KAFKA_CLOSE_TIMEOUT_MS` | `5000` | Bounded producer close/flush on shutdown |

The local MySQL, Redis, and Kafka dependencies have resource bounds in `compose.yaml`: MySQL 512 MiB / 1 CPU with a 128 MiB InnoDB buffer pool, Redis 128 MiB / 0.5 CPU with no disk persistence, and Kafka 768 MiB / 1 CPU with a 512 MiB heap and 24-hour / 512 MiB log retention. These are local-development bounds, not production sizing.

### Kafka producer boundary

`KafkaProducerWrapper` owns exactly one `KafkaProducer<String, String>` for the
service lifecycle. The worker calls `KafkaEventProcessor`, which waits for the
returned future; the HTTP request thread never waits for Kafka. The key is the
validated event `source`, and the value is the JSON form of `EventPayload` using
the service's existing `ObjectMapper`.

| Producer setting | Value |
|---|---:|
| `acks` | `all` |
| `enable.idempotence` | `true` |
| `max.in.flight.requests.per.connection` | `5` |
| `batch.size` | `32768` |
| `linger.ms` | `20` |
| `compression.type` | `lz4` |
| key/value serializers | `StringSerializer` |

When persistence and Kafka are both enabled, the worker writes MySQL first and
then publishes Kafka; these are two separate operations, not one transaction. A
database success followed by a Kafka failure is counted as a failed worker
operation even though the MySQL row exists. A database failure prevents the
Kafka publish. There is no outbox, durable retry queue, dead-letter queue, or
exactly-once DB+Kafka claim.

Kafka's producer retries and idempotence deduplicate supported producer retries;
they do not deduplicate repeated business events. Records for one `source`
normally share a partition, so ordering is preserved for that key as far as the
producer and single broker provide; there is no global topic ordering claim.
The local broker is a single KRaft node with replication factor 1, so it does not
provide HA or broker-failure durability.

If Kafka is disabled, the worker falls back to MySQL-only or logging behavior.
If persistence is disabled, Kafka can be exercised without MySQL or Redis. A
failed or timed-out publish throws out of the worker processor, increments the
queue `failedCount`, and is logged with event id/source but not the payload.

### Incident write circuit breaker

The breaker lives at `ResilientIncidentWriter`, around every incident `create`,
`registerEpoch`, and `updateProtected` call. The Day 4 production values are
fixed in `IncidentResilienceConfig`; tests use short durations instead of
changing production behavior.

| Setting | Value |
|---|---:|
| Failure rate threshold | 50% |
| Slow call duration | 200 ms |
| Slow call rate threshold | 50% |
| Sliding window | 10 calls (count-based) |
| Minimum calls | 5 |
| Wait in OPEN | 5 seconds |
| Permitted HALF_OPEN trials | 3 |

Only `IncidentPersistenceException`/`SQLException` count as infrastructure
failures. Stale epoch, optimistic conflict, not found, and invalid input are
ignored. OPEN rejects with `IncidentCircuitOpenException` and never invokes
JDBC; there is no fallback or retry.

The bounded shutdown path is: stop HTTP, stop the HTTP executor, drain workers within the deadline, then close the Redis pool, Kafka producer, and Hikari pool. Kafka close uses `INGESTION_KAFKA_CLOSE_TIMEOUT_MS`; there is no unbounded `flush()`. A worker that ignores interruption can still outlive the deadline; Java cannot safely kill it.

## HTTP contract

| Status | When | Body |
|---|---|---|
| `202` | Validated event was offered to the bounded queue; MySQL persistence and Kafka publishing are asynchronous | `{"eventId":"...","status":"QUEUED"}` |
| `400` | Malformed JSON, empty body, invalid `Content-Length`, or invalid timestamp syntax | RFC 7807 `problem+json` |
| `404` | Unknown path | RFC 7807 `problem+json` |
| `405` | Wrong method for a known path | RFC 7807 `problem+json` with `Allow` |
| `413` | Body exceeded `INGESTION_MAX_BODY_BYTES`, including chunked requests | RFC 7807 `problem+json` |
| `415` | Unsupported `Content-Type` or non-identity `Content-Encoding` | RFC 7807 `problem+json` |
| `422` | Field-level validation failure | RFC 7807 `problem+json` with `errors[]` |
| `429` | Redis quota exceeded for the validated event `source`; `Retry-After` is seconds | RFC 7807 `problem+json` |
| `500` | Unexpected internal failure | RFC 7807 `problem+json` |
| `503` | Queue full (`Retry-After: 1`), limiter unavailable under fail-closed (`Retry-After: 1`), or stopping (`Retry-After: 5`) | RFC 7807 `problem+json` |

`GET /healthz` returns `200` while `RUNNING` and `503` while `STOPPING`, with queue counters and `requestMetrics`. When persistence is enabled it also includes the process-local `incidentCircuitBreaker` snapshot (`CLOSED`/`OPEN`/`HALF_OPEN`, rates, buffered/failed/slow/not-permitted counts). It reports process state only; it is not a MySQL, Redis, or Kafka readiness probe. A Kafka failure increments `failedCount` but does not change the health status.

The event `source` is used as the limiter tenant key because the existing event schema has no authenticated tenant field. A client controls `source`; this is not a security boundary and can be evaded by changing it. Authentication/authorization remain future work.

### Request metrics

`requestMetrics` covers `/events` handlers. `/healthz`, unknown paths, and the health request itself are excluded.

| Field | Definition |
|---|---|
| `requestsReceived` | `/events` requests entering the handler, including rejected and failed requests |
| `requestsAdmitted` | subset accepted by the bounded queue after limiter/validation checks |
| `requestsRejected` | subset that did not reach queue admission, broken down in `rejectionsByReason` |
| `bytesRead` | request-body bytes actually read; headers are excluded |
| `inFlightRequests` | event handlers currently executing; `AtomicInteger` gauge |
| `rateLimiterDegraded` | admitted only because explicit fail-open policy overrode a Redis outage |
| `requestLatency` | one observation per completed `/events` handler, in microseconds |

Rejection reasons are `malformed_request`, `field_validation`, `payload_too_large`, `unsupported_media_type`, `method_not_allowed`, `rate_limited`, `limiter_unavailable`, `queue_full`, `stopping`, `io_error`, and `internal_error`.

Latency is recorded in **microseconds** with inclusive fixed bounds: `100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 2_500_000, 5_000_000, 10_000_000` µs, then an overflow bucket. Quantiles are bucket-resolution estimates; `-1` means the estimate is in overflow. `LongAdder` counters are not an atomic ledger; concurrent snapshots can be briefly inconsistent. The queue's `offeredCount` is still `accepted + rejected`, while `requestsAdmitted` is the HTTP-level subset.

## Durable schema

When persistence is enabled, Flyway applies [V1__create_events_and_incidents.sql](services/ingestion-service/src/main/resources/db/migration/V1__create_events_and_incidents.sql) and [V2__add_incident_epoch_and_audit.sql](services/ingestion-service/src/main/resources/db/migration/V2__add_incident_epoch_and_audit.sql) before the listener starts. Kafka has no database schema in this increment; the topic is created by the runbook or by broker auto-creation.

### `events`

| Column | Type | Notes |
|---|---|---|
| `event_id` | `VARCHAR(128)` PK | Durable idempotency key |
| `event_type` | `VARCHAR(128)` | Validated event type |
| `event_timestamp` | `DATETIME(6)` | Event time, stored as UTC |
| `source` | `VARCHAR(128)` | Source/tenant-like key |
| `payload` | `JSON` | Event payload; not logged |
| `ingested_at` | `DATETIME(6)` | MySQL `UTC_TIMESTAMP(6)` commit-adjacent time |

No extra event index was added because this increment has no source/time event query. Duplicate IDs keep the first row; the second insert returns `DUPLICATE` and is idempotent. That is the durable guard. No Redis `SET NX PX` marker is used, so there is no cross-system claim.

### `incidents`

| Column | Type | Notes |
|---|---|---|
| `incident_id` | `VARCHAR(128)` PK | Incident identity |
| `service_name` | `VARCHAR(128)` | Matches the roadmap service query |
| `status` | `VARCHAR(32)` | Current state; no public incident API yet |
| `title` | `VARCHAR(255) NOT NULL DEFAULT ''` | Short human-readable summary; new writes require non-blank |
| `version` | `BIGINT NOT NULL DEFAULT 0` | Optimistic revision token |
| `epoch` | `BIGINT NOT NULL DEFAULT 0` | Ownership fencing token; forward-only |
| `created_at` | `DATETIME(6)` | UTC |
| `updated_at` | `DATETIME(6)` | UTC |

`idx_incidents_service_created (service_name, created_at)` supports the only incident list query in the repository: `findRecentByService`.

Incident transitions are internal repository operations, not a new public API. Epoch registration is `UPDATE ... WHERE epoch < ?`; a lower epoch is rejected and the same epoch is an explicit idempotent result. A protected transition is one conditional update requiring both `epoch` and `version`. Zero rows throws `StaleEpochException` or `OptimisticConcurrencyException` (or `IncidentNotFoundException`), never success.

`incident_audit_logs` records each successful fenced transition. The audit row and the incident update commit or roll back together. The table is justified by the Day 4 transactional-rollback contract; a stale update adds no audit row, and a forced audit failure rolls the incident update back. A test also holds `SELECT ... FOR UPDATE` and proves `FOR UPDATE NOWAIT` observes the lock on a second connection.

The version increment and the epoch are deliberately separate. A new version does not prove ownership, and a new epoch does not revise the row. No distributed lease authority, Raft implementation, or lock service exists in this project. The trusted seam is the `TrustedIncidentEpochProvider` interface; it must resolve the epoch from real ownership infrastructure, never from request data, and no concrete lease-backed implementation is shipped.

## Repository layout

```text
.
├── compose.yaml                    # db profile: MySQL + Redis; kafka profile: KRaft
├── services/ingestion-service/     # Java 21 service
│   └── src/main/resources/db/migration/
├── tools/virtual-thread-benchmark/ # Standalone thread microbenchmark
├── tools/http-ingestion-benchmark/ # Bounded host-only Day 2 HTTP check
├── docs/
│   ├── architecture/               # Day 2 through Day 5 design notes
│   ├── learning/                   # Walkthroughs and measurements
│   ├── day-01-readiness.md
│   └── project-status.md
├── AGENT_PROMPT.md
├── PROJECT_MODEL.md
└── ROADMAP.md
```

## Why minimal Java instead of Spring Boot?

The original Day 2 brief mentioned Spring Boot/MVC/Tomcat. The project deliberately uses Java 21 + Maven + the JDK's `com.sun.net.httpserver.HttpServer` instead:

- It keeps the ingestion hot path small and inspectable.
- It avoids bringing a framework lifecycle into a project whose main learning goal is admission control, backpressure, and shutdown ordering.
- It still uses virtual threads for HTTP request handling and platform threads for bounded processing.

The Day 3 additions are deliberately explicit libraries (HikariCP, Flyway, MySQL Connector/J, Jedis), not a framework. Day 4 adds only the Resilience4j circuit-breaker module, and Day 5 adds only `kafka-clients`; there is still no Spring or application container.

## Testing

```bash
# Unit/default suite; MySQL/Redis integration classes report as skipped.
mvn clean verify

# Focused Day 5 producer/worker tests; no live broker is required.
mvn -pl services/ingestion-service \
  -Dtest=KafkaProducerWrapperTest,KafkaEventProcessorTest,KafkaConfigTest,CompositeEventProcessorTest \
  test

# Historical Day 4 MySQL-backed fencing, concurrency, rollback, and breaker tests.
# Start only mysql first; Redis-dependent Day 3 tests report as skipped.
docker compose --profile db up -d mysql
mvn -Dday3.it=true verify

# Historical full regression including the existing Redis limiter tests.
docker compose --profile db up -d redis
mvn -Dday3.it=true verify

# Historical Day 2 bounded HTTP check; it disables Day 3 dependencies.
./tools/http-ingestion-benchmark/run.sh

# Historical thread microbenchmark.
./tools/virtual-thread-benchmark/run.sh
```

The Day 5 default suite was **124 tests, 0 failures, 0 errors, 17 skipped**.
The Day 4 default suite was **108 tests, 0 failures, 0 errors, 17 skipped**; with
MySQL and Redis running it was **108 tests, 0 failures, 0 errors, 0 skipped**.
The Day 3/4 MySQL/Redis regression was not rerun for Day 5 because the task
scope limited live dependencies to Kafka; those results remain historical, not
Day 5 evidence.

Integration tests create uniquely named disposable MySQL databases and drop them afterward. Redis tests use database 15 and unique key prefixes; they do not flush the server. The 150/100 Day 3 test measured **186 ms** on the earlier host run, so it stayed inside the configured 1-second window. Concurrent distinct requests still admitted exactly 100 of 150.

The Day 2 benchmark is not a Day 4/5 DB, Redis, or Kafka benchmark. The earlier run sent 300 measured HTTP requests at concurrency 16, all `202`, with 50 warmup requests; client p50 `8.854 ms`, p95 `17.644 ms`, p99 `21.841 ms`; service histogram p50 `5,000 µs`, p95 `10,000 µs`, p99 `50,000 µs`. The reported 297.5 req/s was curl process-startup dominated. Those are historical in-memory measurements, not MySQL/Redis/Kafka capacity claims.

The Day 5 live smoke was bounded to 3 records. It did not measure throughput,
p99 latency, compression ratio, broker failover, or multi-node behavior. No
service load test, sustained test, crash/recovery test, network-partition test,
or HA test was run for Day 5.

## Documentation

- [Architecture: Day 5 Kafka producer boundary](docs/architecture/day-05-kafka-producer.md)
- [Architecture: Day 4 epoch fencing and circuit breaker](docs/architecture/day-04-resilience-epoch-fencing.md)
- [Learning: Day 4](docs/learning/day-04.md)
- [Architecture: Day 3 persistence and limiting](docs/architecture/day-03-persistence-rate-limit.md)
- [Learning: Day 3](docs/learning/day-03.md)
- [Architecture: Day 2 ingestion](docs/architecture/day-02-ingestion.md)
- [Learning: Day 2](docs/learning/day-02.md)
- [Project status](docs/project-status.md)
- [Day 1 readiness audit](docs/day-01-readiness.md)
- [Project model](PROJECT_MODEL.md)
- [Roadmap](ROADMAP.md)

## What is intentionally absent

Kafka **consumer groups**, Flink, Iceberg/Paimon, Trino, Qdrant, MongoDB, Cassandra, Kubernetes, a frontend, and LLM calls remain future work. The producer boundary exists, but there is no consumer, outbox, Kafka transaction, dead-letter queue, durable retry queue, or cross-system exactly-once claim. No app container, multi-instance deployment, replication, failover, HA, TLS, authentication, per-tenant authorization, or Prometheus/tracing is implemented. MySQL, Redis, and Kafka are single local containers on loopback. Event persistence and Kafka publishing are asynchronous behind the bounded queue; `202` is still only queue admission. Kafka idempotence covers producer retries, not repeated business events. Epoch fencing is database-enforced, but no distributed epoch issuer, leader election, or lease service exists. The incident write circuit breaker and Kafka producer are process-local.
