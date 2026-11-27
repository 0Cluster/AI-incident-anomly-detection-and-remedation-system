# Day 3 Architecture: MySQL Persistence and Redis Admission Limits

> **Historical Day 3 record.** Day 4 supersedes the incident transition section
> with epoch fencing, a transactional audit row, and a Resilience4j write
> breaker. See [day-04-resilience-epoch-fencing.md](day-04-resilience-epoch-fencing.md).

**Status:** implemented and verified on 2026-11-24 against MySQL 8.0.40 and Redis 7.4.2.
**Scope:** the smallest persistent-state and admission-limiting increment on top of the Day 2 bounded ingestion service.

## 1. Boundary and request flow

Day 2 remains the admission layer. The Day 3 additions do not put a database
transaction on the HTTP hot path and do not make the bounded queue durable.

```text
POST /events
  -> method / Content-Type / Content-Encoding checks
  -> BoundedBodyReader (byte ceiling)
  -> Jackson parse
  -> EventValidator + EventPayload
  -> RedisSlidingWindowRateLimiter                              [Day 3]
       ALLOWED -> continue
       DENIED  -> 429, Retry-After
       UNAVAILABLE -> 503, Retry-After (fail-closed default)
  -> EventAdmissionService (lifecycle read lock)
  -> BoundedEventQueue non-blocking offer
       accepted -> 202 {"status":"QUEUED"}
       full/stopping -> 503
  -> fixed platform worker pool
       -> JdbcEventProcessor                                   [Day 3]
            -> HikariCP -> MySQL events insert
```

`202` still means that the event is in the process-local bounded queue. A worker
attempts MySQL persistence afterwards. A crash between the response and commit
can lose the event, and a final MySQL failure is counted as `failedCount`; there
is no Kafka, outbox, or durable retry queue. MySQL is the source of truth for
rows that actually committed, not for queue admission.

The limiter runs after validation so malformed/oversized requests do not consume
quota. It runs before queue admission so a denied request never enters the queue.
A denied request counts as `requestsRejected` with reason `rate_limited`; it is
not described as a database rejection.

## 2. MySQL schema

Flyway resource:
`services/ingestion-service/src/main/resources/db/migration/V1__create_events_and_incidents.sql`.

The application runs Flyway migration before opening the HTTP listener.
`Database.connect` creates the Hikari pool, applies the migration, reads MySQL
version for the startup log, and returns the owned repositories. A migration or
pool-start failure aborts startup.

### `events`

| Column | Type | Purpose |
|---|---|---|
| `event_id` | `VARCHAR(128)` primary key | Durable idempotency key; at most one row |
| `event_type` | `VARCHAR(128)` not null | Event classification |
| `event_timestamp` | `DATETIME(6)` not null | Event time in UTC |
| `source` | `VARCHAR(128)` not null | Source and limiter tenant-like key |
| `payload` | `JSON` not null | Payload; never logged |
| `ingested_at` | `DATETIME(6)` not null | `UTC_TIMESTAMP(6)` at insert |

No extra index is added: this increment has no source/time event query. Primary
key lookup is the only event query.

### `incidents`

| Column | Type | Purpose |
|---|---|---|
| `incident_id` | `VARCHAR(128)` primary key | Incident identity |
| `service_name` | `VARCHAR(128)` not null | Matches the service query |
| `status` | `VARCHAR(32)` not null | State token; no public API yet |
| `version` | `BIGINT NOT NULL DEFAULT 0` | Optimistic token |
| `created_at` | `DATETIME(6)` not null | UTC |
| `updated_at` | `DATETIME(6)` not null | UTC |

`idx_incidents_service_created (service_name, created_at)` is justified by
`JdbcIncidentRepository.findRecentByService`, which queries exactly those
columns with `ORDER BY created_at DESC LIMIT ?`.

The repository originally referred to a roadmap query using `service_name` but
had no supplied incident DDL or query. The implementation resolves the mismatch
by adding the field and the single query together. No event/incident link table
or audit table is added because no current contract/F2 relationship defines one.

### Timestamp policy

Timestamps are `DATETIME(6)` values written as UTC. The local MySQL container
uses `--default-time-zone=+00:00`; the JDBC URL uses `connectionTimeZone=UTC`;
`ingested_at`, `created_at`, and `updated_at` use `UTC_TIMESTAMP(6)`.

## 3. HikariCP pool and transaction boundaries

`Database` owns exactly one `HikariDataSource` with:

- configurable JDBC URL/user/password,
- maximum pool size from `INGESTION_DB_POOL_SIZE` (default 4),
- acquisition timeout from `INGESTION_DB_CONNECTION_TIMEOUT_MS` (default 2000 ms),
- minimum idle 1, auto-commit true, UTC session initialization,
- pool name `ingestion-mysql`.

Every repository method uses try-with-resources for connections, statements,
and result sets. Production event inserts and incident updates are single
statements, so InnoDB atomicity is the transaction boundary; no transaction is
held while an HTTP/LLM call happens. The rollback test uses two statements in an
explicit transaction to prove that a failure after an earlier write leaves no
partial rows.

`Database.close()` is idempotent and is called by `Day3Resources` after the HTTP
listener and executor stop and workers drain.

## 4. Event idempotency and bounded retry

`JdbcEventRepository.insert` uses plain `INSERT` and catches only duplicate-key
SQLState `23000`/error `1062` as `EventInsertOutcome.DUPLICATE`. The first stored
payload is retained; duplicate insert is not a worker failure.

`JdbcEventProcessor` retries only transient SQL states (`08...` connection/pool
failures and `40...` deadlock/rollback) up to
`INGESTION_PERSISTENCE_MAX_ATTEMPTS` (default 3, maximum 10) with a short bounded
backoff. The event primary key makes re-apply safe. A permanent SQL error is not
retried. A final failure is thrown to `EventWorkerPool`, which increments
`failedCount`; it is not silently accepted as durable. There is deliberately no
unbounded retry loop and no durable dead-letter queue in this increment.

No Redis `SET NX PX` marker is written. Redis is not an authoritative
persistence gate; the MySQL unique event ID is the durable guard. This avoids a
cross-system success marker that could survive a MySQL failure.

## 5. Incident optimistic locking

`JdbcIncidentRepository.updateStatus(incidentId, expectedVersion, newStatus)`
executes:

```sql
UPDATE incidents
SET status = ?, version = version + 1, updated_at = UTC_TIMESTAMP(6)
WHERE incident_id = ? AND version = ?
```

- one affected row: `UPDATED`, version incremented;
- zero affected rows: never success. A follow-up read classifies `STALE_VERSION`
  if the row still exists, otherwise `NOT_FOUND`;
- more than one affected row: an internal error.

The follow-up read is only for classification; the conditional update itself is
the concurrency decision. A stale client cannot overwrite a newer version.

The `SELECT ... FOR UPDATE` behavior is demonstrated separately in a test: one
transaction locks the row, and a second connection's `FOR UPDATE NOWAIT` fails
with MySQL error 3572. This is a locking demonstration, not a replacement for
optimistic locking; the join/transition path remains version-based.

## 6. Redis Lua sliding window

One key per event `source`:

```text
ingestion:ratelimit:<source>
```

The sorted-set member is the event ID. The score is Redis server time in
milliseconds. The single script is:

```lua
local key = KEYS[1]
local window = tonumber(ARGV[1])
local quota = tonumber(ARGV[2])
local member = ARGV[3]

if window == nil or window <= 0 or quota == nil or quota <= 0 then
  return redis.error_reply('invalid rate-limit arguments')
end
if member == nil or member == '' then
  return redis.error_reply('request id must not be empty')
end

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local cutoff = now_ms - window

redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
local count = redis.call('ZCARD', key)

local existing_score = redis.call('ZSCORE', key, member)
if existing_score then
  return {1, count, 0, 1}
end

if count >= quota then
  local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  local retry_ms = window
  if oldest[2] then
    retry_ms = (tonumber(oldest[2]) + window) - now_ms
    if retry_ms < 1 then
      retry_ms = 1
    end
  end
  return {0, count, retry_ms, 0}
end

redis.call('ZADD', key, now_ms, member)
redis.call('PEXPIRE', key, window)
return {1, count + 1, 0, 0}
```

Properties:

- `TIME` comes from Redis, so app-host clock skew does not decide admission.
- Prune, count, duplicate check, add, and expire occur atomically relative to
  normal Redis commands.
- A repeated admitted ID still in the window returns `ALLOWED` with
  `duplicate=true` and does not add another member.
- `PEXPIRE` is bounded by the window. Redis is configured with no disk
  persistence, so a Redis restart loses active limiter entries; that is
  documented, not treated as durable state.
- Different `source` values use different keys. This is not authenticated tenant
  isolation because the client supplies `source`.

### Failure policy

- Default: `INGESTION_RATE_LIMIT_FAIL_OPEN=false`. Connection, timeout, script,
  or unexpected Redis errors produce `UNAVAILABLE` and HTTP `503` with
  `Retry-After: 1`; the event is not queued.
- Optional fail-open: `INGESTION_RATE_LIMIT_FAIL_OPEN=true` allows the request,
  logs a warning, and increments `rateLimiterDegraded`. It is never silent.
- Disabled: `INGESTION_RATE_LIMIT_ENABLED=false` explicitly uses
  `NoopRateLimiter`; that is a configuration choice, not a Redis fallback.

The `/healthz` response is process/queue health, not a MySQL/Redis readiness
probe. A Redis outage is visible through request outcomes and degraded metrics.

## 7. Shutdown and resource ownership

The runtime shutdown order is:

1. transition `RUNNING -> STOPPING`;
2. stop the HTTP listener with the configured grace;
3. stop the virtual-thread HTTP executor;
4. drain/interrupt workers within the deadline;
5. mark `TERMINATED` or `FORCED_STOP`;
6. close the Redis limiter pool;
7. close the Hikari data source;
8. release the main latch.

`Day3Resources.close()` is idempotent. A worker that ignores interruption can
outlive the drain deadline; Java cannot safely kill it, and the Hikari close
might then interact with its in-flight connection. That limitation is inherited
from the Day 2 cooperative-shutdown contract.

## 8. Observability and privacy

New structured log context uses key=value fields:

- rate-limit denied/unavailable: `tenant`, `eventId`, count/quota, retry seconds;
- degraded fail-open: tenant/event ID and a warning;
- persistence retry: event ID/source/attempt/SQLState;
- pool/connection failure: event ID/source and SQLState class;
- migration/startup: database product/version, pool size, timeout.

Payload contents and passwords are never logged. The event `source` is a service
identifier; no authenticated tenant secret exists yet.

`requestMetrics` adds `rateLimiterDegraded` and rejection reasons
`rate_limited`/`limiter_unavailable`. Worker DB failures remain visible as
queue `failedCount`, not as HTTP rejections.

## 9. Explicit limitations

- Queue admission is still volatile; MySQL does not make `202` durable.
- No outbox, Kafka, durable retry queue, dead-letter queue, or replay.
- No cross-system atomicity between Redis and MySQL.
- Redis is disposable and has no HA; MySQL is a single local container.
- `source` is client-controlled and not an authenticated tenant.
- No public incident route, incident-event relationship, or audit table.
- No sustained load, crash recovery, failover, or exactly-once test.
- The local Compose limits are not production sizing.
