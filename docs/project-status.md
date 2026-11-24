# Project Status

**Snapshot date:** 2026-11-24
**Current increment:** Day 3 — MySQL persistence, optimistic incident versions, Redis sliding-window admission limiting
**Overall status:** Day 3 implemented and verified against real MySQL 8.0.40 and Redis 7.4.2. Day 2 bounded ingestion remains the admission layer. Kafka/stream/lakehouse/AI and the Rust engine remain planned.

This file separates what was actually verified from what is planned or unverified. Do not read a planned feature as implemented.

## 1. Verified today

Environment:

```text
openjdk version "21.0.12.1" 2026-08-18
Apache Maven 3.10.0
Linux 7.2.9-zen1-1-zen x86_64
4 available processors
MySQL Community Server 8.0.40 (InnoDB, default storage engine)
Redis 7.4.2 (standalone)
```

Local Compose profile `db`:
- `mysql:8.0.40`, loopback `127.0.0.1:3306`, named volume `capstone_capstone-mysql-data`, 512 MiB / 1 CPU limit, 128 MiB InnoDB buffer pool, max connections 40.
- `redis:7.4.2-alpine`, loopback `127.0.0.1:6379`, no volume, no disk persistence, 128 MiB / 0.5 CPU limit, 96 MiB maxmemory, `noeviction`.
- No application container; the shaded JAR runs on the host.

### Build and tests

Command:

```bash
mvn clean verify
```

Result:

```text
Tests run: 94, Failures: 0, Errors: 0, Skipped: 14
BUILD SUCCESS
```

The 14 skipped tests are the MySQL/Redis integration classes. They are gated behind:
`-Dday3.it=true`.

Command with the `db` profile running and `.env` sourced:

```bash
mvn -Dday3.it=true test
```

Result:

```text
Tests run: 94, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

The shaded executable JAR remains:

```text
services/ingestion-service/target/ingestion-service.jar
```

### Schema and migration

Flyway migration:
`services/ingestion-service/src/main/resources/db/migration/V1__create_events_and_incidents.sql`.

A clean disposable database test asserted:
- MySQL reports `8.0.x`;
- tables are exactly `events`, `incidents`, and `flyway_schema_history`;
- `events.payload` is MySQL `JSON`;
- `incidents.version` is `BIGINT NOT NULL`;
- `idx_incidents_service_created` exists;
- Flyway version 1 succeeded;
- no `incident_events` or `audit_logs` table exists yet.

The application runs Flyway before opening the HTTP listener. Startup log:

```text
database ready: product=MySQL version=8.0.40 poolSize=4 connectionTimeoutMs=2000
```

### Event persistence and rollback

Verified against real MySQL:
- valid event insert and read-back preserve ID, type, timestamp, source, payload;
- duplicate event ID returns `DUPLICATE` and leaves exactly one row with the first payload;
- an explicit transaction that inserts a row and then hits a duplicate key rolls back completely; the first row is absent;
- HTTP requests `202` twice with the same event ID produce one durable row and two successful worker completions;
- worker persistence retries only transient SQL states, up to the configured bound; permanent SQL errors are not retried.

### Incident optimistic concurrency

Verified against real MySQL:
- two clients read the same incident version 0;
- the first update to version 0 succeeds and increments to version 1;
- the second update with version 0 returns `STALE_VERSION`, not success;
- status remains the first write's value;
- missing incident returns `NOT_FOUND`;
- a separate transaction holding `SELECT ... FOR UPDATE` causes a second connection's `FOR UPDATE NOWAIT` to fail with MySQL error 3572. This demonstrates the row lock; optimistic versioning is still the transition mechanism.

No public incident route was added. The repository is internal until an incident API/correlation contract exists.

### Redis sliding-window limiter

The limiter is one Lua script using Redis server `TIME`, millisecond sorted-set scores, the event ID as member, `ZREMRANGEBYSCORE`, `ZCARD`, `ZSCORE`, `ZADD`, and `PEXPIRE`. The key is per event `source`.

Actual integration results:

| Test | Result |
|---|---|
| 150 distinct requests, quota 100, 1s window | 100 admitted, 50 denied, **186 ms elapsed**, therefore all hit the same window |
| 150 concurrent distinct requests, quota 100, 16 callers | exactly 100 admitted, 50 denied |
| Same admitted ID retried while present | allowed, `duplicate=true`, count stayed 1; no extra slot |
| Two tenants, each quota 2 | each tenant independently admitted 2; no shared quota |
| Expiry, window 150 ms | second request denied; after a measured 250 ms sleep, next request admitted |
| Redis unavailable, fail-closed | `UNAVAILABLE`, no admission |
| Redis unavailable, fail-open opt-in | `ALLOWED`, `degraded=true` |
| Existing HTTP route with quota 2 in 5s | `202`, `202`, `429`; `Retry-After` present |
| Docker/Jedis/MySQL shutdown | Redis pool and Hikari pool close after workers drain |

The 186 ms result is a correctness observation on this host, not a throughput or
capacity claim. The limiter is not a security boundary because `source` is
client-supplied and there is no authenticated tenant identity.

### Final JAR smoke with MySQL + Redis

Configuration: port `18086`, queue capacity `100`, 2 workers, persistence enabled,
rate-limit quota `2` in a `5000` ms window, fail-closed.

```text
valid_1_status=202
valid_2_status=202
valid_3_status=429 (Retry-After: 5)
duplicate_evt_final3_1_status=202
malformed_status=400
health.status=RUNNING
health.processedCount=3
health.failedCount=0
requestMetrics.requestsReceived=5
requestMetrics.requestsAdmitted=3
requestMetrics.requestsRejected=2
requestMetrics.inFlightRequests=0
requestMetrics.rateLimiterDegraded=0
rejectionsByReason.rate_limited=1
mysql row for evt-final3-1=1 (duplicate did not add a row)
process_exit_status=143
shutdown: state=TERMINATED, remainingEvents=0, processed=3, failed=0
shutdown closed Redis then Hikari (`database pool closed`)
```

The 429 is an admission rejection by Redis, not a durable database rejection.
The duplicate 202 was allowed by the limiter's existing-member fast path and was
an idempotent duplicate at MySQL.

### Resource observations

After the test suite, `docker stats --no-stream` reported:

```text
capstone-mysql   182.2 MiB / 512 MiB   (35.58% memory limit), 0.77% CPU sample
capstone-redis   8.758 MiB / 128 MiB   (6.84% memory limit), 6.07% CPU sample
```

These are idle/shortly-after-test observations, not sustained-load measurements.
The host had about 7.6 GiB total RAM. No CPU or memory benchmark was run for the
DB/Redis path.

### Historical Day 2 evidence

Day 2 remains verified but is not the current increment:
- bounded queue and fixed workers;
- virtual-thread HTTP executor;
- request/admission/latency metrics;
- 66-test baseline before Day 3 (now 94 tests including Day 3 unit tests);
- historical 300-request/concurrency-16 all-202 check, client p50 `8.854 ms`,
  p95 `17.644 ms`, p99 `21.841 ms`, curl-process dominated;
- SIGTERM drain to `TERMINATED`.

The Day 2 HTTP benchmark now explicitly starts the JAR with
`INGESTION_PERSISTENCE_ENABLED=false` and `INGESTION_RATE_LIMIT_ENABLED=false`, so
its historical in-memory result is still reproducible and does not require the
`db` profile.

## 2. Unverified or not measured

- **No Day 3 load test.** The 150/100 and concurrency tests are correctness tests. No sustained throughput, p50/p95/p99 under load, connection saturation, or long-running soak test was run.
- **No 5,000-connection or 25,000-request/second claim.** The automated HTTP concurrency remains 32; the limiter concurrency test used 16 callers.
- **No crash/recovery test.** Redis contains disposable limiter entries and MySQL is a single local container. Queue admission is still volatile.
- **No HA, replication, failover, or multi-instance deployment.** Multiple app instances sharing one Redis key are enforced by the Lua script, but no multi-instance HTTP deployment was tested.
- **No exactly-once or cross-system atomicity.** Redis and MySQL can fail independently. A 202 is not a durable commit.
- **No MySQL outage test via a destructive host change.** Retry behavior is unit-tested with simulated transient `SQLException`; the final JAR smoke used a healthy MySQL.
- **No auth/TLS/tenant authentication.** `source` is client-controlled.
- **No incident public API, incident-event link, or audit log.**
- **No large payload/fuzz testing beyond the existing Day 2 examples.**
- **No Windows/macOS verification.**
- **No Prometheus/tracing/dashboard.** JSON `/healthz` only.

## 3. Not implemented

| Area | Status | Notes |
|---|---|---|
| Kafka / durable transport | Not implemented | Queue remains process-local |
| Outbox / durable retry / dead-letter | Not implemented | Worker has bounded retry only |
| Stream processing / Flink | Not implemented | Planned |
| Iceberg/Paimon lakehouse | Not implemented | Iceberg + Trino baseline; Paimon stretch |
| Trino queries | Not implemented | Planned |
| Qdrant retrieval | Not implemented | Planned |
| Groq/LLM investigation | Not implemented | Offline mock fallback planned with it |
| Public incident API | Not implemented | Repository/table only |
| incident_events / audit_logs | Not implemented | No current relationship/audit contract |
| Redis dedup gate | Not implemented | MySQL PK is the durable guard |
| HA/multi-instance deployment | Not implemented | Single local dependencies |
| Authentication/TLS | Not implemented | Limiter is not an auth boundary |
| Prometheus/tracing | Not implemented | JSON metrics only |
| Rust LSM engine | Not implemented | Separate future resume project |

## 4. Known limitations and risks

1. **202 is still not durable.** A crash after queue admission and before worker commit loses the event. This is the central remaining reliability gap.
2. **Worker persistence failures are counted and lost.** The bounded retry is not a durable retry queue or DLQ.
3. **No incident API.** The durable incident model and optimistic transition are internal foundations.
4. **Limiter identity is spoofable.** `source` is supplied by the client; different sources use different keys, but this is not authenticated tenant isolation.
5. **Redis is disposable.** No AOF/RDB persistence, no HA. Restarting Redis resets the active window.
6. **Default fail-closed can make the service unavailable.** If Redis is down, validated requests return `503`; operators must choose fail-open explicitly if that trade-off is acceptable.
7. **Single MySQL instance.** No replication/failover/backup tested.
8. **No transaction spanning incident + related rows.** Current writes are one statement; future multi-row workflows must use explicit transactions and rollback.
9. **Metrics are process-local and approximate.** `LongAdder` snapshots are not atomic; latency quantiles are fixed-bucket estimates; `/healthz` does not probe MySQL/Redis.
10. **Bounded shutdown depends on cooperative processors.** A JDBC/Redis call that ignores interruption can outlive the drain deadline.
11. **Local Compose limits are not production sizing.**
12. **The Day 1 `422`-vs-`400` deviation remains documented.** Day 3 preserves the existing status contract.

## 5. Day 3 acceptance checklist

| Requirement | Status |
|---|---|
| Clean-database schema/migration | Done; Flyway, MySQL 8.0.40 |
| Event persistence expected values | Done |
| Duplicate event ID handled | Done; one row, duplicate outcome |
| Rollback leaves no partial rows | Done |
| Two clients / one optimistic winner | Done |
| Stale update is not success | Done |
| `SELECT ... FOR UPDATE` demonstrated | Done; `NOWAIT` error 3572 test |
| N admitted, N+1 denied | Done; 100/150 |
| Concurrent distinct requests bounded by quota | Done; 100 admitted |
| Same admitted ID retry does not charge twice | Done |
| Different tenants have separate keys | Done |
| Expiry removes old entry | Done; 150 ms window, 250 ms sleep |
| Redis-down policy tested | Done; fail-closed and explicit fail-open |
| 429 through existing API | Done; real Redis HTTP test and JAR smoke |
| MySQL unique event ID is durable guard | Done |
| 429 not called a DB rejection | Done |
| JDBC/Redis resources close | Done; shutdown logs/test |
| No DB transaction during external calls | Done; no external calls, single-statement writes |
| No secrets committed | Done; `.env` ignored, required password env |
| 150/100 inside one second | Done; 186 ms, reported |
| Load-test claims | Not claimed; no Day 3 load test |

## 6. Reproduce

```bash
cp .env.example .env
# edit local-only passwords
set -a
. ./.env
set +a

docker compose --profile db up -d
docker compose --profile db ps

mvn clean verify
mvn -Dday3.it=true test
java -jar services/ingestion-service/target/ingestion-service.jar
```

Check the migration:

```bash
docker exec capstone-mysql \
  mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" \
  -e "SELECT version, description, success FROM flyway_schema_history;"
```

## 7. Cleanup

Stop only and keep the named MySQL volume:

```bash
docker compose --profile db down
```

Stop, remove containers, and delete the named MySQL volume:

```bash
docker compose --profile db down -v
```

Redis has no volume. The volume deletion is destructive and removes all local
`events`/`incidents` rows; run a backup first if those rows matter. The untracked
`.env` file can be removed separately:

```bash
rm -f .env
```

This verification run used `down -v`, removed the local `.env`, and confirmed no
`day3_it_*` databases or `day3test:*` Redis keys remained. The podman/docker
images `mysql:8.0.40` and `redis:7.4.2-alpine` were retained in the local image
cache; remove them separately if disk reclamation is needed.
