# Day 4 Architecture: Epoch Fencing and a Resilience4j Incident Write Breaker

**Status:** implemented and verified on 2026-11-27 against MySQL 8.0.40.
**Scope:** database-enforced stale-owner protection for the internal incident write path, plus a Resilience4j circuit breaker around that path.

## 1. Boundary

Day 4 does not add a public incident HTTP route and does not change the event
ingestion contract. The protected path is the internal incident write boundary
exposed by `Database.incidentWriter()`:

```text
application / future incident service
  -> ResilientIncidentWriter             [Resilience4j]
       -> JdbcIncidentWriter             [transaction owner]
            -> JdbcIncidentRepository    [package-private write primitives]
                 -> MySQL/InnoDB
```

Reads (`findById`, `findRecentByService`) remain direct repository calls. All
mutating operations (`create`, `registerEpoch`, `updateProtected`) go through
the resilient writer.

`Database.incidents()` therefore has no public version-only update method. The
old Day 3 `updateStatus` API was replaced because it could not enforce a fencing
epoch. There is deliberately no bypass that silently keeps the old behavior.

## 2. Epoch and version are different mechanisms

| Token | Meaning | Changed by | Protects against |
|---|---|---|---|
| `epoch` | Monotonic ownership/fencing token supplied by the current authorized owner | `registerEpoch` only | An old owner or stale worker acting after ownership moved |
| `version` | Revision of the incident row | Every successful protected update | Two current writers racing on the same revision |

A version increment is **not** proof of distributed leadership. It only says
that one row was revised. Conversely, a higher epoch is not a row revision. Both
conditions are required atomically by the protected `UPDATE`.

The repository does not issue epochs and does not implement Raft, a lease
service, or a distributed lock. The complete leadership/lease authority remains
outside this implementation. The explicit seam is
`TrustedIncidentEpochProvider`: an implementation must obtain the token from
trusted ownership infrastructure and must never derive it from an HTTP header,
body, or other client input. No concrete provider is shipped because a local
fake would make single-JVM state look like distributed leadership.

Today the caller is trusted infrastructure code. The database enforces the token
it is given, but it cannot prove that the caller was entitled to receive it.
`IncidentWriter` also exposes a default protected-update overload that resolves
the epoch through this provider, so an application path does not need to accept
the token from an untrusted request.

## 3. Migration and schema

Flyway resource:
`services/ingestion-service/src/main/resources/db/migration/V2__add_incident_epoch_and_audit.sql`.

```sql
ALTER TABLE incidents
    ADD COLUMN title VARCHAR(255) NOT NULL DEFAULT '' AFTER status,
    ADD COLUMN epoch BIGINT     NOT NULL DEFAULT 0  AFTER version,
    ADD CONSTRAINT chk_incidents_epoch CHECK (epoch >= 0);
```

`version` was already `BIGINT NOT NULL DEFAULT 0` from Day 3. Existing rows
receive `epoch = 0` and an empty title; new writes require a non-blank title.

The migration also creates `incident_audit_logs` with `incident_id`, the fencing
epoch, from/to versions, the new status/title, and a UTC timestamp. The foreign
key to `incidents` requires the only index on this table. No speculative audit
search index or incident-event link table was added because Day 4 defines no
such query or relationship.

## 4. Epoch registration

`JdbcIncidentWriter.registerEpoch(incidentId, newEpoch)` executes:

```sql
UPDATE incidents
SET epoch = ?, updated_at = UTC_TIMESTAMP(6)
WHERE incident_id = ? AND epoch < ?
```

The database condition makes the move strictly forward. The writer then
classifies zero rows:

- row missing -> `IncidentNotFoundException`;
- stored epoch equals the requested epoch -> `EpochRegistrationResult.IDEMPOTENT`
  and the transaction is rolled back (no row changed);
- stored epoch is higher -> `StaleEpochException`;
- a lower epoch never replaces a higher stored epoch.

A successful registration increments nothing else; it does not touch `version`.
A failed registration also cannot authorize a write: protected updates compare
the supplied epoch to the stored epoch, not to a caller-local value.

## 5. Protected update

`JdbcIncidentWriter.updateProtected(...)` executes one atomic conditional update:

```sql
UPDATE incidents
SET status = ?, title = ?, version = version + 1,
    updated_at = UTC_TIMESTAMP(6)
WHERE incident_id = ? AND epoch = ? AND version = ?
```

Consequences:

- current epoch + current version -> one row updated, version incremented;
- stale epoch -> zero rows -> `StaleEpochException`;
- current epoch + stale version -> zero rows -> `OptimisticConcurrencyException`;
- missing row -> `IncidentNotFoundException`;
- more than one affected row is treated as an internal SQL failure.

Zero affected rows is never returned as success. The classification read happens
in the same transaction before rollback, so it observes the row the failed
update examined.

## 6. Transaction and rollback guarantees

Successful protected updates use this sequence on one JDBC connection:

```text
setAutoCommit(false)
  UPDATE ... WHERE incident_id = ? AND epoch = ? AND version = ?
  INSERT incident_audit_logs(...)
  SELECT updated incidents row
  COMMIT
```

If the conditional update is rejected, classification throws and the
transaction is rolled back. If the audit insert fails, the update is rolled back
with it. If reading the updated row fails, both changes are rolled back. There is
no fallback that reports a failed write as successful.

The integration test proves the rollback in both directions:

1. a stale-version update throws and adds no audit row;
2. a deliberately failing audit trigger (`SIGNAL SQLSTATE '45000'`) makes an
   otherwise valid update throw; the incident keeps its old status, title, and
   version, and no audit row remains.

The transaction never contains an external HTTP, Redis, LLM, or other remote
call. Only the three local SQL statements execute inside it.

## 7. Resilience4j placement and configuration

Dependency: `io.github.resilience4j:resilience4j-circuitbreaker:2.4.0`, managed
in the root `pom.xml`. No Spring Boot or other framework was added.

`Database` constructs the breaker once per process with
`IncidentResilienceConfig.production()` and wraps the JDBC writer:

```text
ResilientIncidentWriter
  create / registerEpoch / updateProtected
    -> IncidentCircuitBreaker.execute(...)
         -> JdbcIncidentWriter
```

Production configuration:

| Setting | Value |
|---|---:|
| Failure rate threshold | 50% |
| Slow call duration threshold | 200 ms |
| Slow call rate threshold | 50% |
| Sliding window | 10 calls, count-based |
| Minimum number of calls | 5 |
| Wait duration in OPEN | 5 seconds |
| Permitted calls in HALF_OPEN | 3 |

`waitDurationInOpenState` is the time spent OPEN before a call may trigger the
HALF_OPEN transition. It is not a maximum duration inside HALF_OPEN.

### State behavior

- **CLOSED:** calls run normally; outcomes and slow-call durations are recorded.
- **OPEN:** `CircuitBreaker` rejects immediately; `ResilientIncidentWriter`
  throws `IncidentCircuitOpenException`; the JDBC operation is not invoked.
- **HALF_OPEN:** after the wait, at most three trial calls are permitted.
  Successful trials close the breaker; failed trials reopen it. No fallback
  claims success while the database is unavailable.

The breaker is process-local. It does not coordinate across JVMs and is not a
substitute for a database health check or a distributed lease.

## 8. Failure classification

Recorded as infrastructure failures:

- `IncidentPersistenceException`, which wraps connection acquisition, SQL
  execution, commit, and rollback-adjacent JDBC failures;
- raw `SQLException` if a future writer exposes it directly.

Ignored by the breaker (expected business outcomes):

- `StaleEpochException`;
- `OptimisticConcurrencyException`;
- `IncidentNotFoundException`;
- `IllegalArgumentException` (invalid input/validation);
- `IncidentCircuitOpenException`.

Slow successful calls are counted by Resilience4j's slow-call metrics and can
open the breaker through the slow-call rate. There is no automatic retry loop in
this increment; circuit breaking and retrying are separate mechanisms.

## 9. Health and observability

`GET /healthz` includes an `incidentCircuitBreaker` object when persistence is
enabled:

```json
{
  "name": "incident-db-write",
  "state": "CLOSED",
  "failureRate": -1.0,
  "slowCallRate": -1.0,
  "bufferedCalls": 0,
  "successfulCalls": 0,
  "failedCalls": 0,
  "slowCalls": 0,
  "notPermittedCalls": 0
}
```

Resilience4j returns `-1.0` when there are too few calls to compute a rate. The
field is omitted when persistence is disabled. This is a process-local breaker
snapshot, not a MySQL readiness probe.

Structured logs cover epoch registration, protected updates, persistence
failures, and breaker rejection. Incident titles and statuses are not secrets,
but credentials and event payloads are never logged.

## 10. Verification

Commands and actual results are recorded in
[docs/project-status.md](../project-status.md). The focused evidence is:

- default suite: **108 tests, 0 failures, 0 errors, 17 skipped**;
- real MySQL + Redis suite: **108 tests, 0 failures, 0 errors, 0 skipped**;
- epoch registration sequence 10 -> 11 -> idempotent 11 -> rejected 9;
- stale epoch 10 write rejected, epoch 11 write succeeds to version 1;
- two concurrent workers with the same version: exactly one update and one
  `OptimisticConcurrencyException`, with exactly one audit row;
- `SELECT ... FOR UPDATE NOWAIT` lock observation still returns MySQL error 3572;
- circuit breaker unit tests cover CLOSED, OPEN, HALF_OPEN success/failure,
  business-exception exclusion, and slow-call opening;
- a real MySQL test proves business conflicts do not open the breaker and a
  closed pool opens it after the configured failures.

## 11. Explicit limitations

- No genuine distributed epoch issuer, Raft, leader election, or distributed
  lock exists. The caller must obtain epochs from a real authority outside this
  repository before this can be called multi-node safe.
- The epoch and write path are internal; there is no public incident API,
  authentication, or authorization boundary.
- The breaker is per JVM and resets on restart. It is not shared cluster state.
- Only MySQL 8.0/InnoDB was tested. No multi-node, replication, failover, or
  network-partition test was run.
- There is no retry, queue, or outbox for incident writes. A rejected write must
  be retried by a future caller with a fresh read.
- The audit table records successful transitions only. Failed attempts are
  logged but are not durable audit records because their transaction rolls back.
- The `epoch` column does not prove that the caller is the legitimate owner; it
  proves only that the caller supplied the current stored token. A real lease
  authority must enforce who may register a newer token.
- The five-second OPEN wait and three HALF_OPEN probes are production defaults
  from this task, not tuned throughput values.
