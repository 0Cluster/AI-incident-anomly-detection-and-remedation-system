# Distributed AI Event & Incident Intelligence Platform

A 15-day capstone monorepo with two resume projects:

1. **Distributed AI incident platform**: event ingestion, incident persistence, lakehouse analytics, and an AI-assisted investigation workflow.
2. **Rust LSM-tree key-value engine**: a storage engine written from first principles.

The repository is built in small, verifiable increments. The current increment is **Day 8: an append-only Apache Iceberg sink for the Day 7 alert stream, with MinIO, a local REST catalog, and Trino verification**. Day 7's Flink 2.0 stateful anomaly detection job and Day 6's bounded Kafka consumer remain in the repository.

> **202 still means queued only.** A worker may persist accepted events to MySQL and publish them to Kafka after the response, but `202` does not wait for either the database commit or a broker acknowledgement. A crash can still lose an accepted-but-unprocessed event. There is no outbox or exactly-once claim.
>
> **Kafka idempotence is not business exactly-once.** `enable.idempotence=true` deduplicates Kafka's supported producer retries within its producer-session semantics. It does not deduplicate arbitrary repeated business events and cannot atomically include the MySQL insert.
>
> **The Day 6 consumer is at-least-once.** A database success followed by a commit failure replays; `events.event_id` makes the second insert an idempotent duplicate. An acknowledged retry/DLQ handoff followed by a commit failure can duplicate the handoff; `x-handoff-id` is the stable application-level identity. There is no outbox, Kafka transaction, exactly-once claim, retry re-drive consumer, or delay scheduler in this increment.
>
> **429 means the Redis admission quota rejected the request.** It is not a durable database or Kafka rejection. The default quota is 100 validated requests per event `source` per rolling 1-second window, using Redis server time.
>
> **Epoch fencing is not leader election.** `incidents.epoch` stores a monotonic fencing token, but no lease authority, Raft implementation, or distributed lock exists here. The caller must obtain the epoch from an external owner before protected writes.
>
> **Iceberg commits are checkpoint-scoped, not end-to-end exactly-once.** The Day 8 sink commits a snapshot when a Flink checkpoint completes. The smoke verifies that commit path with a fixture source; it does not verify a Kafka-source-to-Iceberg exactly-once pipeline. Kafka transactions still cover the Kafka sink only.
>
> **The Day 8 table is append-only.** There is no primary key, equality field, upsert, merge, or deduplication. Re-running the fixture appends duplicate alert rows and doubles the aggregate sums.
>
> **The local REST catalog is a development fixture.** It is not a production catalog service, and the server is 1.10.1 while the client/runtime is 1.11.0. No snapshot expiration, orphan-file deletion, HA, TLS, or authentication is implemented for this slice.

## Current status

Day 8 was verified on 2026-12-01 with Java 21.0.12.1, Maven 3.10.0, Flink
2.0.0, Iceberg 1.11.0, the `apache/iceberg-rest-fixture:1.10.1` REST catalog,
MinIO `RELEASE.2025-10-15T17-29-55Z`, and Trino 476:

- `mvn clean verify`: **ingestion-service 168 tests, 0 failures, 0 errors,
  17 skipped; detection-engine 31 tests, 0 failures, 0 errors**. `BUILD
  SUCCESS`.
- The shaded detection jar is about 170 MiB and contains the Iceberg runtime,
  REST catalog, `S3FileIO`, and AWS SDK classes. Flink core/table API artifacts
  are provided by the Flink image; Kafka connector and RocksDB classes are
  bundled.
- A bounded local Flink MiniCluster smoke wrote the Day 7 alert stream to
  `lakehouse.events_summary` through the REST catalog. Snapshot
  `4773087280978265476` was an earlier end-of-input commit (2 rows, 1 Avro
  file); snapshot `4327753570220745749` was committed by Flink checkpoint `1`
  with parent `4773087280978265476`, 2 added rows, 4 total rows, and 2 Avro
  files.
- Trino 476 passed: 2 append snapshots, latest checkpoint ID `1`, 2 Avro
  files / 4 records, current rows=4 distinct_alerts=2 total_count=1040
  error_count=1040, and per-rule `ERROR_RATIO=2`, `ERROR_RATE=2` with
  total=260, errors=260, ratio=1.0, rate=52.0. A historical read pinned to
  snapshot `4773087280978265476` returned 2 rows / 520 / 520.
- The first snapshot is not checkpoint evidence; it is retained to show the
  end-of-input sentinel and append-only history. The second snapshot verifies
  the sink's checkpoint commit. The smoke source is a fixture, so no
  end-to-end Kafka-to-Iceberg exactly-once claim is made.
- The REST fixture server is 1.10.1 while the client/runtime is 1.11.0. The
  operations used by this slice worked, but this is not a supported production
  version matrix. Avro data files are used because the stock Flink image lacks
  Hadoop classes; Parquet was not verified in this environment.
- Full details and limitations are in
  [docs/architecture/day-08-iceberg-lakehouse.md](docs/architecture/day-08-iceberg-lakehouse.md).

Day 7's Flink 2.0 migration is documented in its architecture note; Day 6's
consumer evidence remains in [docs/project-status.md](docs/project-status.md)
and its architecture note. No Day 6 live smoke was rerun for Day 8.

## Quick start

Requirements: JDK 21, Maven 3.10+, Docker Compose (or Podman with a Compose provider), and the local images named in [compose.yaml](compose.yaml).

### Day 8 Iceberg + Trino smoke

The Day 8 smoke uses the local Flink MiniCluster rather than the Compose Flink
cluster. It starts MinIO and the REST catalog, creates or verifies the Iceberg
table, runs the real Day 7 aggregation against a deterministic fixture, and
waits for a checkpoint-committed snapshot. The Trino verification starts Trino
and reads the table without mutating it.

```bash
cp .env.example .env
# Replace the local MinIO credentials; do not commit .env.

scripts/day8-lakehouse-smoke.sh
scripts/day8-trino-verify.sh
```

The default table is `lakehouse.events_summary`. A clean table produces two
alerts and 520/520 aggregate totals. Repeated smoke runs append duplicate rows;
pass `DAY8_EXPECTED_ROWS`, `DAY8_EXPECTED_DISTINCT`, `DAY8_EXPECTED_TOTAL`,
`DAY8_EXPECTED_ERRORS`, and `DAY8_EXPECTED_RULE_ROWS` to match the current table.
`DAY8_TABLE` selects another table.

The smoke uses a temporary checkpoint directory under `/tmp`, a `-Xmx1536m`
JVM, and the configured MinIO/REST endpoints. The Compose `flink` profile
contains the production wiring but was not run as an end-to-end
Kafka -> Flink -> Iceberg -> Trino smoke for this increment.

Stop the lake services while keeping the named volumes:

```bash
docker compose --profile lake down
```

Do not use `docker compose down -v`, `docker volume prune`, or snapshot
expiration unless the data is intentionally being discarded.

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

### Day 6 consumer smoke with MySQL

The consumer starts only when persistence and Kafka are both enabled. The
Kafka-only Day 5 smoke above intentionally disables persistence, so it does not
start the consumer. For a bounded consumer check:

```bash
cp .env.example .env
# Edit local passwords; INGESTION_DB_PASSWORD must match MYSQL_PASSWORD.
set -a
. ./.env
set +a

docker compose --profile db up -d mysql
docker compose --profile kafka up -d --wait kafka

for topic in events.raw.v1 events.retry.v1 events.dlq.v1; do
  docker exec capstone-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server 127.0.0.1:9092 \
    --create --if-not-exists --topic "$topic" \
    --partitions 3 --replication-factor 1
done

mvn -DskipTests package
INGESTION_RATE_LIMIT_ENABLED=false \
  java -jar services/ingestion-service/target/ingestion-service.jar
```

Post a valid event, then inspect the consumer counters:

```bash
curl -s http://127.0.0.1:8080/healthz | python3 -m json.tool
```

`consumerMetrics.recordsProcessed` should increase after the HTTP worker's MySQL
insert and the consumer's idempotent duplicate both complete. The same event may
appear once in the queue metrics and once in the consumer metrics; that is two
different processing paths, not two database rows.

Produce a malformed raw record and read the DLQ:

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

Expected: a DLQ envelope with `x-handoff-kind=dlq`, a stable handoff id, a
bounded error reason, and Base64 original key/value bytes. A transient database
failure routes the original bytes to `events.retry.v1`; it is a durable handoff,
not an automatic re-drive in this increment. See
[docs/architecture/day-06-kafka-consumer.md](docs/architecture/day-06-kafka-consumer.md)
for the full contract.

Stop the profiles without deleting the named volumes:

```bash
docker compose --profile kafka down
docker compose --profile db down
```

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

All runtime configuration is environment-driven; `IngestionConfig`, `Day3Config`, `KafkaConfig`, and `KafkaConsumerConfig` are the readers. The Day 4 breaker and the Kafka durability settings below are fixed production values with no environment override.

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
| `INGESTION_CONSUMER_ENABLED` | `true` | Enable the Day 6 consumer; also requires persistence and Kafka |
| `INGESTION_CONSUMER_GROUP_ID` | `ingestion-service-consumer` | Consumer group id |
| `INGESTION_CONSUMER_CLIENT_ID` | `ingestion-consumer` | Consumer client id |
| `INGESTION_CONSUMER_RAW_TOPIC` | `INGESTION_KAFKA_TOPIC` | Raw source topic; defaults to `events.raw.v1` |
| `INGESTION_CONSUMER_RETRY_TOPIC` | `events.retry.v1` | Durable transient-failure handoff topic |
| `INGESTION_CONSUMER_DLQ_TOPIC` | `events.dlq.v1` | Permanent-failure envelope topic |
| `INGESTION_CONSUMER_MAX_POLL_RECORDS` | `25` | Records per poll; 1–100 |
| `INGESTION_CONSUMER_MAX_POLL_INTERVAL_MS` | `120000` | Max poll interval; 1,000–600,000 ms |
| `INGESTION_CONSUMER_WORKER_COUNT` | `4` | Fixed consumer workers; 1–32 |
| `INGESTION_CONSUMER_DISPATCH_QUEUE_CAPACITY` | `8` | Bounded worker dispatch queue |
| `INGESTION_CONSUMER_PENDING_PER_PARTITION` | `50` | Bounded per-partition pending queue |
| `INGESTION_CONSUMER_POLL_TIMEOUT_MS` | `500` | Poll timeout; 10–5,000 ms |
| `INGESTION_CONSUMER_COMMIT_TIMEOUT_MS` | `5000` | Explicit commit timeout |
| `INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS` | `5000` | Revoke drain deadline |
| `INGESTION_CONSUMER_SHUTDOWN_TIMEOUT_MS` | `10000` | Owner drain and dispatcher shutdown deadline |
| `INGESTION_CONSUMER_MAX_RECORD_BYTES` | `65536` | Raw value ceiling before DLQ |
| `INGESTION_CONSUMER_RETRY_MAX_ATTEMPTS` | `3` | Attempts before retry exhaustion routes to DLQ |

### Day 8 lakehouse configuration

`LakehouseConfig` reads the following environment values. The S3 credentials
are required and are redacted from `toString()`; catalog properties are never
logged.

| Environment variable | Default | Meaning |
|---|---|---|
| `MINIO_ROOT_USER` | required | Local MinIO root identity, also used as the S3 access key |
| `MINIO_ROOT_PASSWORD` | required | Local MinIO root password, also used as the S3 secret |
| `MINIO_REGION` | `us-east-1` | Local S3 region |
| `DETECTION_LAKEHOUSE_CATALOG_NAME` | `lakehouse` | REST catalog name |
| `DETECTION_LAKEHOUSE_CATALOG_URI` | `http://127.0.0.1:8181` | REST catalog endpoint |
| `DETECTION_LAKEHOUSE_WAREHOUSE` | `s3://lakehouse/warehouse` | Iceberg warehouse |
| `DETECTION_LAKEHOUSE_NAMESPACE` | `lakehouse` | Iceberg namespace |
| `DETECTION_LAKEHOUSE_TABLE` | `events_summary` | Iceberg table |
| `DETECTION_LAKEHOUSE_S3_ENDPOINT` | `http://127.0.0.1:9000` | S3 endpoint |
| `DETECTION_LAKEHOUSE_S3_ACCESS_KEY` | required | S3 access key; use the MinIO root user locally |
| `DETECTION_LAKEHOUSE_S3_SECRET_KEY` | required | S3 secret; use the MinIO root password locally |
| `DETECTION_LAKEHOUSE_S3_REGION` | `us-east-1` | S3 client region |
| `DETECTION_LAKEHOUSE_S3_PATH_STYLE_ACCESS` | `true` | Path-style S3 addressing |
| `DETECTION_LAKEHOUSE_WRITE_PARALLELISM` | `1` | Iceberg sink write parallelism, 1–8 |
| `DAY8_TABLE` | `events_summary` | Smoke/verification table override |
| `DAY8_CHECKPOINT_DIR` | temporary `/tmp` directory | Smoke checkpoint storage |
| `DAY8_SMOKE_LOG` | `/tmp/day8-iceberg-smoke.log` | Smoke output log |
| `DAY8_EXPECTED_*` | clean-fixture values | Verification expectations for repeat runs |

The local MySQL, Redis, Kafka, MinIO, REST catalog, Trino, and Flink services
have resource bounds in `compose.yaml`: MySQL 512 MiB / 1 CPU with a 128 MiB
InnoDB buffer pool, Redis 128 MiB / 0.5 CPU with no disk persistence, Kafka
768 MiB / 1 CPU with a 512 MiB heap and 24-hour / 512 MiB log retention, MinIO
384 MiB / 0.5 CPU, REST catalog 512 MiB / 0.75 CPU, and Trino 1536 MiB / 1.5
CPU. The Compose Flink profile adds a 1024 MiB JobManager and 1536 MiB
TaskManager. These are local-development bounds, not production sizing.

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
Kafka publish. The producer path itself has no outbox or exactly-once DB+Kafka
claim. Day 6 adds a separate consumer-side retry/DLQ handoff, but it is not a
replacement for an outbox and does not make `202` durable.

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

### Kafka consumer boundary

`KafkaConsumerLoop` owns exactly one `KafkaConsumer<byte[], byte[]>`. Only its
owner thread calls `subscribe`, `poll`, `pause`, `resume`, `seek`, `commit`, or
`close`. A fixed worker pool processes records and returns an immutable outcome;
workers never call the consumer. Auto-commit is disabled, and the owner commits
an explicit next-offset map only after the database write or retry/DLQ handoff
has been acknowledged.

The consumer group uses `group.protocol=classic` with
`CooperativeStickyAssignor`, `auto.offset.reset=earliest`, and
`ByteArrayDeserializer`. JSON decoding and validation happen in application code
so malformed bytes remain available for the DLQ.

Each partition has a bounded pending queue and at most one in-flight record. A
contiguous `PartitionOffsetFrontier` tracks the next safe offset. A higher
completion cannot move the commit point past an unfinished lower offset. The
per-partition serial lane preserves ordering; different partitions can proceed
in parallel within the bounded worker queue. If the dispatcher or pending queue
is full, the owner pauses partitions and keeps polling for heartbeats and
completions.

| Failure | Route |
|---|---|
| Empty/oversized/malformed JSON, invalid UTF-8, schema/field validation | `events.dlq.v1` |
| Transient database/dependency failure after bounded JDBC retries | `events.retry.v1` |
| Retry attempt exceeds the configured maximum | `events.dlq.v1` |
| Retry/DLQ publish failure or acknowledgement timeout | No source commit; partition blocked |
| Unexpected worker failure or interruption | No source commit |

Retry records preserve the original key/value bytes. DLQ records use a JSON
envelope with Base64 original key/value plus bounded metadata. Both carry
`x-handoff-id` = `originTopic:partition:offset:attempt`; this is the stable
application-level identity if a commit failure duplicates the handoff. Headers
are bounded and contain no stack traces, SQL statements, secrets, or payload
contents. See [the Day 6 architecture note](docs/architecture/day-06-kafka-consumer.md)
for the full schema.

Replay safety is at-least-once, not exactly-once:

- DB success then commit failure -> replay; `events.event_id` primary key
  returns `DUPLICATE` and keeps one row.
- Handoff acknowledgement then commit failure -> handoff may duplicate; the
  stable `x-handoff-id` lets a future re-drive deduplicate.
- Handoff publish failure -> the partition is paused/blocked; the owner never
  commits past the unfinished record.

On cooperative revoke, the consumer pauses the revoked partitions, drains
in-flight work within `INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS`, commits
safe offsets while still owned, and removes the state. On lost partitions it
commits nothing; late completions are fenced by the assignment epoch. Shutdown
uses `wakeup()`, drains within `INGESTION_CONSUMER_SHUTDOWN_TIMEOUT_MS`, commits
safe offsets, closes the dispatcher, and closes the consumer. There is no
`Thread.sleep()` in the poll thread and no unbounded flush.

The retry topic is a **durable handoff only** in this increment. There is no
retry re-drive consumer, delay scheduler, tiered backoff family, or outbox. A
future re-drive must republish the original bytes to the raw topic and increment
`x-retry-count`. The consumer is disabled when persistence or Kafka is disabled,
because its durable replay path requires MySQL.

### Iceberg lakehouse boundary

`LakehouseSink` appends the existing alert stream to
`lakehouse.events_summary`. The table is Iceberg format v2, partitioned by
`day(window_start)`, and uses Avro data files. The sink is configured with
`DistributionMode.NONE`, no equality fields, and no upsert semantics.

The Iceberg committer writes a snapshot when a Flink checkpoint completes. The
snapshot summary carries `flink.max-committed-checkpoint-id`; a real checkpoint
ID is the checkpoint evidence, while `9223372036854775807` is the end-of-input
sentinel. The Day 8 smoke keeps its fixture source open and waits for a newer
snapshot with a real checkpoint ID before cancelling, so the sink commit is
checkpoint-scoped rather than end-of-input.

This is not an end-to-end exactly-once claim. The smoke source is a fixture, not
Kafka, and Kafka transactions still cover only the Kafka sink. The table is
append-only: repeated runs duplicate rows, and no snapshot expiration or
orphan-file cleanup is implemented. Trino 476 reads the table through the
generated REST/S3 catalog for row-count, aggregate, `$snapshots`, `$files`, and
historical-snapshot checks.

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

The bounded shutdown path is: stop HTTP, stop the HTTP executor, drain workers within the deadline, then close the Kafka consumer, Redis pool, Kafka handoff producer, raw producer, and Hikari pool. The consumer owner is woken with `wakeup()`, drains in-flight records, commits safe offsets, and closes within its configured bounds. Kafka close uses `INGESTION_KAFKA_CLOSE_TIMEOUT_MS`; there is no unbounded `flush()`. A worker that ignores interruption can still outlive the deadline; Java cannot safely kill it.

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

`GET /healthz` returns `200` while `RUNNING` and `503` while `STOPPING`, with queue counters and `requestMetrics`. When persistence is enabled it also includes the process-local `incidentCircuitBreaker` snapshot (`CLOSED`/`OPEN`/`HALF_OPEN`, rates, buffered/failed/slow/not-permitted counts). When the consumer is enabled it includes `consumerMetrics`: records consumed/processed, permanent and transient failures, retry/DLQ handoffs, handoff failures, no-commit and stale outcomes, commits, poll gaps, assigned/revoked/lost partitions, pause behavior, worker depth, and per-partition lag. The health request only reads cached counters; it never calls Kafka. `/healthz` reports process state only; it is not a MySQL, Redis, or Kafka readiness probe. A Kafka failure increments `failedCount` but does not change the health status.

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

When persistence is enabled, Flyway applies [V1__create_events_and_incidents.sql](services/ingestion-service/src/main/resources/db/migration/V1__create_events_and_incidents.sql) and [V2__add_incident_epoch_and_audit.sql](services/ingestion-service/src/main/resources/db/migration/V2__add_incident_epoch_and_audit.sql) before the listener starts. Kafka has no database schema in this increment; `events.raw.v1`, `events.retry.v1`, and `events.dlq.v1` are created by the runbook or by broker auto-creation. The retry/DLQ topics are transport contracts, not database tables.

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
├── compose.yaml                    # db, kafka, flink, lake, and trino profiles
├── deploy/
│   ├── iceberg-rest/               # Writable local REST fixture image
│   └── trino/                      # Catalog entrypoint and verification SQL
├── scripts/                        # Day 8 smoke and Trino verification
├── services/ingestion-service/     # Java 21 service
│   └── src/main/resources/db/migration/
├── services/detection-engine/      # Flink 2.0 detection and Iceberg sink
├── tools/virtual-thread-benchmark/ # Standalone thread microbenchmark
├── tools/http-ingestion-benchmark/ # Bounded host-only Day 2 HTTP check
├── docs/
│   ├── architecture/               # Day 2 through Day 8 design notes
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

The Day 3 additions are deliberately explicit libraries (HikariCP, Flyway, MySQL Connector/J, Jedis), not a framework. Day 4 adds only the Resilience4j circuit-breaker module, Day 5 adds only `kafka-clients`, and Day 6 adds no new runtime dependency. Day 7/8 add Flink and Iceberg runtime dependencies for the detection/lakehouse jobs; the ingestion service still has no Spring or application container.

## Testing

```bash
# Unit/default suite; MySQL/Redis integration classes report as skipped.
mvn clean verify

# Focused Day 8 detection/lakehouse unit tests; no live dependencies.
mvn -pl services/detection-engine test

# Day 8 bounded Iceberg smoke and Trino verification; starts local containers.
scripts/day8-lakehouse-smoke.sh
scripts/day8-trino-verify.sh

# Focused Day 6 consumer tests; no live broker or MySQL is required.
mvn -pl services/ingestion-service \
  -Dtest='com.platform.ingestion.consumer.*Test' test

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

The Day 8 default suite was **199 tests, 0 failures, 0 errors, 17 skipped**
(168 ingestion-service + 31 detection-engine). The historical Day 6 default
suite was **168 tests, 0 failures, 0 errors, 17 skipped**; Day 5 was **124
tests**, and Day 4 was **108 tests**. The Day 3/4 MySQL/Redis regression was not
rerun for Day 8. Those results remain historical, not Day 8 evidence.

Integration tests create uniquely named disposable MySQL databases and drop them afterward. Redis tests use database 15 and unique key prefixes; they do not flush the server. The 150/100 Day 3 test measured **186 ms** on the earlier host run, so it stayed inside the configured 1-second window. Concurrent distinct requests still admitted exactly 100 of 150.

The Day 2 benchmark is not a Day 4/5/6 DB, Redis, or Kafka benchmark. The earlier run sent 300 measured HTTP requests at concurrency 16, all `202`, with 50 warmup requests; client p50 `8.854 ms`, p95 `17.644 ms`, p99 `21.841 ms`; service histogram p50 `5,000 µs`, p95 `10,000 µs`, p99 `50,000 µs`. The reported 297.5 req/s was curl process-startup dominated. Those are historical in-memory measurements, not MySQL/Redis/Kafka capacity claims.

The Day 6 live smoke was bounded to three valid HTTP events, one malformed raw
record, and one transient-database-failure raw record. It did not measure
throughput, p99 latency, retry re-drive, broker failover, or multi-node behavior.
No service load test, sustained test, crash/recovery test, network-partition
test, or HA test was run for Day 6. The Day 5 live smoke was separately bounded
to 3 records.

The Day 8 smoke was bounded to one deterministic fixture per run. It verified
the Iceberg sink's checkpoint commit and Trino reads of snapshots, files, current
aggregates, and a historical snapshot. It did not run the Compose Flink cluster
against Kafka, measure throughput or query latency, test snapshot expiration or
orphan cleanup, or claim end-to-end exactly-once. The current table contains
duplicate rows from two runs because the sink is append-only.

## Documentation

- [Architecture: Day 8 Iceberg lakehouse and Trino verification](docs/architecture/day-08-iceberg-lakehouse.md)
- [Architecture: Day 7 Flink anomaly detection](docs/architecture/day-07-flink-anomaly-detection.md)
- [Architecture: Day 6 bounded Kafka consumer](docs/architecture/day-06-kafka-consumer.md)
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

The Day 6 consumer group exists, but the following remain future work: a retry **re-drive consumer**, delay scheduler, tiered retry families, outbox, and cross-system exactly-once claim. Day 7's Flink job uses Kafka transactions for `incidents.v1` only; it does not make MySQL or Redis exactly-once. Day 8's Iceberg sink is append-only and checkpoint-committed; it does not make Kafka or MySQL exactly-once. Paimon, Fluss, Qdrant, MongoDB, Cassandra, Kubernetes, a frontend, and LLM calls remain future work. The Iceberg/Trino baseline exists, but snapshot expiration, orphan-file cleanup, Parquet/Hadoop runtime support, and an end-to-end Kafka -> Flink -> Iceberg exactly-once test do not. No app container, multi-instance deployment, replication, failover, HA, TLS, authentication, per-tenant authorization, or Prometheus/tracing is implemented. MySQL, Redis, and Kafka are single local containers on loopback; MinIO, the REST catalog, and Trino are single local containers too. Event persistence and Kafka publishing are asynchronous behind the bounded queue; `202` is still only queue admission. Kafka idempotence covers producer retries, not repeated business events. Epoch fencing is database-enforced, but no distributed epoch issuer, leader election, or lease service exists. The incident write circuit breaker, Kafka producer, consumer, Flink job, and Iceberg sink are process-local or single-node.
