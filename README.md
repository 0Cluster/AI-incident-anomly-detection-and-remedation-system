# Distributed AI Event & Incident Intelligence Platform

A 15-day capstone monorepo with two resume projects:

1. **Distributed AI incident platform**: event ingestion, incident persistence, lakehouse analytics, and an AI-assisted investigation workflow.
2. **Rust LSM-tree key-value engine**: a storage engine written from first principles.

The repository is built in small, verifiable increments. The current increment is **Day 3: MySQL event/incident persistence, optimistic incident versions, and a Redis sliding-window limiter**.

> **202 still means queued only.** A worker persists accepted events to MySQL after the response, but `202` does not wait for that commit. MySQL is the durable source of truth only for rows that committed; a crash can still lose an accepted-but-unpersisted event. There is no Kafka/outbox or exactly-once claim.
>
> **429 means the Redis admission quota rejected the request.** It is not a durable database rejection. The default quota is 100 validated requests per event `source` per rolling 1-second window, using Redis server time.

## Current status

Verified on 2026-11-24 with Java 21.0.12.1, MySQL 8.0.40, Redis 7.4.2, on a 4-core Linux host:

- `mvn clean verify`: **94 tests discovered, 80 executed, 14 skipped** (the MySQL/Redis integration classes are gated). `BUILD SUCCESS`.
- `mvn -Dday3.it=true verify` with the `db` profile running: **94 tests, 0 failures, 0 errors, 0 skipped**. `BUILD SUCCESS`.
- The schema is applied by Flyway migration `V1__create_events_and_incidents.sql` to a clean database; the application runs it before opening the HTTP listener.
- Event rows are idempotent by primary key `event_id`; a duplicate insert is recorded as a duplicate and does not create a second row.
- Incident updates use `WHERE incident_id = ? AND version = ?`; zero affected rows is a stale conflict.
- The Redis limiter is one Lua script using `TIME`, `ZREMRANGEBYSCORE`, `ZCARD`, `ZSCORE`, `ZADD`, and `PEXPIRE`.
- The 150-distinct-request/100-quota test admitted 100 and denied 50 in **186 ms**, so all 150 hit the same 1-second window. That was a local correctness test, not a throughput claim.
- A real HTTP/Redis test returned `202`, `202`, `429` for three requests with a quota of two.
- Full build/test/smoke details are in [docs/project-status.md](docs/project-status.md).

## Quick start

Requirements: JDK 21, Maven 3.10+, Docker Compose (or Podman with a Compose provider), and the local images named in [compose.yaml](compose.yaml).

```bash
cp .env.example .env
# Replace the local-only passwords in .env. .env is ignored by git.
set -a
. ./.env
set +a

docker compose --profile db up -d
mvn clean verify
java -jar services/ingestion-service/target/ingestion-service.jar
```

The `db` profile starts only MySQL and Redis. The ingestion JAR runs on the host and binds to loopback by default. Flyway creates/updates the schema at startup.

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

Query the durable row:

```bash
docker exec -it capstone-mysql \
  mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" \
  -e "SELECT event_id, event_type, event_timestamp, source, JSON_EXTRACT(payload, '$.amount') AS amount, ingested_at FROM events;"
```

Stop only (keeps the named MySQL volume):

```bash
docker compose --profile db down
```

Delete containers and the named MySQL volume (destructive):

```bash
docker compose --profile db down -v
```

Redis has no volume and is intentionally disposable; losing it loses current limiter entries. MySQL data remains until the volume is removed.

## Configuration

All runtime configuration is environment-driven. The Day 3 configuration lives in `Day3Config`.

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

The local MySQL and Redis dependencies have resource bounds in `compose.yaml`: MySQL 512 MiB / 1 CPU with a 128 MiB InnoDB buffer pool, Redis 128 MiB / 0.5 CPU with no disk persistence. These are local-development bounds, not production sizing.

The bounded shutdown path is unchanged: stop HTTP, stop the HTTP executor, drain workers within the deadline, then close the Redis pool and Hikari pool. A worker that ignores interruption can still outlive the deadline; Java cannot safely kill it.

## HTTP contract

| Status | When | Body |
|---|---|---|
| `202` | Validated event was offered to the bounded queue; persistence is asynchronous | `{"eventId":"...","status":"QUEUED"}` |
| `400` | Malformed JSON, empty body, invalid `Content-Length`, or invalid timestamp syntax | RFC 7807 `problem+json` |
| `404` | Unknown path | RFC 7807 `problem+json` |
| `405` | Wrong method for a known path | RFC 7807 `problem+json` with `Allow` |
| `413` | Body exceeded `INGESTION_MAX_BODY_BYTES`, including chunked requests | RFC 7807 `problem+json` |
| `415` | Unsupported `Content-Type` or non-identity `Content-Encoding` | RFC 7807 `problem+json` |
| `422` | Field-level validation failure | RFC 7807 `problem+json` with `errors[]` |
| `429` | Redis quota exceeded for the validated event `source`; `Retry-After` is seconds | RFC 7807 `problem+json` |
| `500` | Unexpected internal failure | RFC 7807 `problem+json` |
| `503` | Queue full (`Retry-After: 1`), limiter unavailable under fail-closed (`Retry-After: 1`), or stopping (`Retry-After: 5`) | RFC 7807 `problem+json` |

`GET /healthz` returns `200` while `RUNNING` and `503` while `STOPPING`, with queue counters and `requestMetrics`. It reports process/queue state only; it is not a MySQL or Redis readiness probe.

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

Flyway applies [V1__create_events_and_incidents.sql](services/ingestion-service/src/main/resources/db/migration/V1__create_events_and_incidents.sql) before the listener starts.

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
| `version` | `BIGINT NOT NULL DEFAULT 0` | Optimistic token |
| `created_at` | `DATETIME(6)` | UTC |
| `updated_at` | `DATETIME(6)` | UTC |

`idx_incidents_service_created (service_name, created_at)` supports the only incident list query in the repository: `findRecentByService`. The service-name mismatch is resolved by including the column and query together. No `incident_events` or `audit_logs` table was added because the current contract has no relationship or audit query.

Incident transitions are internal repository operations, not a new public API. The SQL is `UPDATE ... SET status = ?, version = version + 1 WHERE incident_id = ? AND version = ?`. Zero rows returns `STALE_VERSION` or `NOT_FOUND`; it is never success. A test also holds `SELECT ... FOR UPDATE` and proves `FOR UPDATE NOWAIT` observes the lock on a second connection.

## Repository layout

```text
.
├── compose.yaml                    # db profile: MySQL 8.0.40 + Redis 7.4.2
├── services/ingestion-service/     # Java 21 service
│   └── src/main/resources/db/migration/
├── tools/virtual-thread-benchmark/ # Standalone thread microbenchmark
├── tools/http-ingestion-benchmark/ # Bounded host-only Day 2 HTTP check
├── docs/
│   ├── architecture/               # Day 2 and Day 3 design notes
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

The Day 3 additions are deliberately explicit libraries (HikariCP, Flyway, MySQL Connector/J, Jedis), not a framework.

## Testing

```bash
# Unit/default suite; integration classes report as skipped.
mvn clean verify

# Real MySQL + Redis suite. Start the db profile and source .env first.
mvn -Dday3.it=true verify

# Historical Day 2 bounded HTTP check; it disables Day 3 dependencies.
./tools/http-ingestion-benchmark/run.sh

# Historical thread microbenchmark.
./tools/virtual-thread-benchmark/run.sh
```

Integration tests create uniquely named disposable MySQL databases and drop them afterward. Redis tests use database 15 and unique key prefixes; they do not flush the server. The 150/100 test measured **186 ms** on this host, so it stayed inside the configured 1-second window. Concurrent distinct requests still admitted exactly 100 of 150.

The Day 2 benchmark is not a Day 3 DB/Redis benchmark. The earlier run sent 300 measured HTTP requests at concurrency 16, all `202`, with 50 warmup requests; client p50 `8.854 ms`, p95 `17.644 ms`, p99 `21.841 ms`; service histogram p50 `5,000 µs`, p95 `10,000 µs`, p99 `50,000 µs`. The reported 297.5 req/s was curl process-startup dominated. Those are historical in-memory measurements, not MySQL/Redis capacity claims.

No service load test, high-connection test, sustained p99 test, crash/recovery test, or HA test was run for Day 3.

## Documentation

- [Architecture: Day 3 persistence and limiting](docs/architecture/day-03-persistence-rate-limit.md)
- [Learning: Day 3](docs/learning/day-03.md)
- [Architecture: Day 2 ingestion](docs/architecture/day-02-ingestion.md)
- [Learning: Day 2](docs/learning/day-02.md)
- [Project status](docs/project-status.md)
- [Day 1 readiness audit](docs/day-01-readiness.md)
- [Project model](PROJECT_MODEL.md)
- [Roadmap](ROADMAP.md)

## What is intentionally absent

Kafka, Flink, Iceberg/Paimon, Trino, Qdrant, MongoDB, Cassandra, Kubernetes, a frontend, and LLM calls remain future work. No app container, multi-instance deployment, replication, failover, HA, TLS, authentication, per-tenant authorization, Prometheus/tracing, dead-letter queue, durable retry queue, or cross-system exactly-once claim is implemented. MySQL and Redis are single local containers on loopback. Event persistence is asynchronous behind the bounded queue.
