# Day 3 Learning: Durable State Without Pretending 202 Is Durable

> **Historical Day 3 record.** The version-only incident transition described
> here was replaced in Day 4 by epoch+version fencing and a transactional audit
> row. See [Day 4](../architecture/day-04-resilience-epoch-fencing.md).

**Date:** 2026-11-24
**Environment:** Java 21.0.12.1, Maven 3.10.0, MySQL 8.0.40, Redis 7.4.2, Linux, 4 CPUs.

## What was added

1. A `db` Compose profile with local MySQL 8.0.40 and Redis 7.4.2 containers.
2. Flyway schema for `events` and `incidents`.
3. HikariCP datasource ownership and worker-side event persistence.
4. Durable event-ID idempotency and bounded transient retries.
5. Optimistic incident version updates and a `FOR UPDATE` lock demonstration.
6. An atomic Redis Lua sliding-window limiter on the existing `/events` route.
7. Tests, metrics, docs, and a reproducible final JAR smoke.

## The key design decision: where does MySQL write?

The existing service deliberately said `202` means "in the bounded queue only".
The Day 3 requirement says MySQL is the durable source of truth. Those are in
tension if `202` is changed to wait for a database commit.

The chosen increment keeps the Day 2 contract and puts persistence behind the
existing `EventProcessor` seam:

```text
HTTP validation -> rate limit -> bounded queue -> 202
                                      |
                                      v
                               worker -> MySQL
```

Consequences:

- The queue remains bounded and HTTP remains independent of DB latency.
- `202` is still not durable. A crash can lose an accepted event.
- MySQL is the source of truth for rows that committed, not for queue
  admission.
- A worker DB failure increments `failedCount`; bounded retries reduce transient
  loss but do not provide a durable retry queue.
- This is honest but incomplete as a reliability story. Kafka/outbox remains
  future work.

The alternative would be a synchronous DB insert before `202`, changing the API
meaning, latency profile, and failure behavior. That would need a separate
decision and contract update.

## Schema choices

### Events

Primary key `event_id` is the durable idempotency key. A plain insert plus
duplicate-key handling is simpler and less ambiguous than MySQL's
`ON DUPLICATE KEY UPDATE` affected-row count, which depends on driver flags.
The first row wins; a duplicate is an idempotent success at the worker.

`event_timestamp` is `DATETIME(6)` and stored as UTC. `ingested_at` uses MySQL
`UTC_TIMESTAMP(6)`. The JDBC URL, session, and container are UTC.

No source/time index was added because there is no event query that needs it.
Indexes should follow actual query access patterns, not guesses.

### Incidents

The repository had no incident DDL or query despite the task referring to a
roadmap query using `service_name`. The increment defines `service_name` and a
single real query, `findRecentByService`, then indexes the exact
`(service_name, created_at)` pair. That avoids shipping a query/schema mismatch.

No `incident_events` or `audit_logs` table was added. There is no current
relationship or audit contract; unused tables would imply APIs that do not exist.

## Optimistic locking

Transition SQL:

```sql
UPDATE incidents
SET status = ?, version = version + 1, updated_at = UTC_TIMESTAMP(6)
WHERE incident_id = ? AND version = ?
```

Zero affected rows is a conflict. A follow-up `findById` distinguishes
`STALE_VERSION` from `NOT_FOUND`; the conditional update is still the decision.
The test has two clients read version 0, lets one win, and asserts the second
gets `STALE_VERSION` and the status remains the first writer's value.

`SELECT ... FOR UPDATE` is demonstrated separately. One connection locks the row;
another uses `FOR UPDATE NOWAIT` and gets MySQL error 3572. That proves the lock
behavior without pretending it is the same as the optimistic test.

## Why one Lua script

Separate `ZCARD` + `ZADD` calls can race across application instances. The script
does prune/count/duplicate-check/reject-or-add/expire in one atomic invocation.

- `TIME` is Redis server time. The app host clock is irrelevant.
- Scores are milliseconds.
- The member is the event ID, not just a timestamp. Two requests at the same
  millisecond would otherwise collide.
- Prune uses `now - window`.
- A repeated admitted ID still in the set returns allowed with `duplicate=true`
  and does not consume a slot.
- `PEXPIRE` uses the window length, so the key cannot live forever.
- The script validates window/quota/member before mutating.

The script does not use `SET NX PX` as a persistence marker. A Redis marker is
not proof that MySQL committed. MySQL's primary key remains the durable guard.

## Failure policy

### Redis

Default: fail closed. `UNAVAILABLE` maps to HTTP `503`, never approval. The
message says the event was not queued. `Retry-After: 1` is returned.

Optional: `INGESTION_RATE_LIMIT_FAIL_OPEN=true` allows the event, but logs and
increments `rateLimiterDegraded`. This is explicit, not silent.

### MySQL

- Duplicate key: idempotent, no worker failure.
- Transient SQL states `08`/`40`: retry up to 3 by default.
- Permanent SQL error or exhausted retries: throw; worker counts failed.
- Pool acquisition timeout: Hikari/JDBC exception, bounded retry, then failed.
- No DB transaction is open while an external HTTP/LLM call runs (there are no
  such calls in this increment).

## Measurements

Command with real dependencies:

```bash
mvn -Dday3.it=true test
```

Result:

```text
Tests run: 94, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

The 150 distinct request/100 quota test:

```text
day3-150-request-test elapsedMs=186
```

The calls all used one source key and one 1-second window. 100 were admitted and
50 denied. This proves the quota behavior for the run; it is not a throughput
claim.

Concurrent variant: 150 distinct requests from 16 callers with quota 100 admitted
exactly 100.

Expiry: a 150 ms window denied the second request; after a measured 250 ms sleep
the next request was admitted.

Redis outage: the fail-closed limiter returned `UNAVAILABLE`; the explicit
fail-open limiter returned degraded `ALLOWED`.

HTTP 429: real Redis, quota 2 in a 5s window, three requests -> `202`, `202`, `429`.

Final JAR smoke:

```text
202, 202, 429, 202-duplicate, 400-malformed
requestMetrics received=5 admitted=3 rejected=2 inFlight=0 rateLimiterDegraded=0
requestMetrics.rejectionsByReason.rate_limited=1
processed=3 failed=0
MySQL row for evt-final3-1=1
SIGTERM exit=143
TERMINATED, remainingEvents=0, Redis pool closed, Hikari pool closed
```

## What this does not prove

- `202` durability
- exactly-once delivery
- Redis/MySQL HA, failover, replication
- sustained throughput or p99 under load
- authenticated tenant isolation
- crash recovery or durable retry
- cross-system atomicity
- public incident workflow

## Interview summary

The honest story is: "I added a bounded Hikari/MySQL persistence path for
accepted events, an optimistic incident version token, and an atomic Redis Lua
admission window that returns 429 on the existing endpoint. I deliberately did
not make 202 mean committed because that would change the admission contract; I
documented the remaining non-durable window and tested the actual failure and
concurrency cases."

That is more useful than claiming a durable pipeline that still loses events on
process death.
