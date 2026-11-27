# Day 4 Learning: Fencing Tokens, Optimistic Versions, and Circuit Breaking

**Date:** 2026-11-27
**Environment:** Java 21.0.12.1, Maven 3.10.0, MySQL 8.0.40/InnoDB, Resilience4j 2.4.0, Linux.

## What was added

1. Flyway `V2` with `incidents.epoch`, `incidents.title`, and a transactional
   `incident_audit_logs` table.
2. Strict forward-only epoch registration with an explicit idempotent result.
3. A protected update requiring both `epoch` and `version` in one SQL statement.
4. Domain exceptions for stale epoch, optimistic conflict, not found, and
   infrastructure failure.
5. A Resilience4j circuit breaker around every incident write.
6. Health exposure, focused unit tests, and real MySQL concurrency/rollback tests.

## The main distinction

The task brief included this SQL:

```sql
SET epoch = epoch + 1
WHERE incident_id = :id
  AND epoch = :expectedEpoch
```

That is compare-and-swap optimistic locking. It stops two writers using the same
expected epoch from both winning, but it does not prove that the writer is the
current owner. Ownership requires an external authority that issues a
monotonically increasing token and refuses to issue it to the old owner.

Day 4 keeps the mechanisms separate:

- `registerEpoch` moves a stored epoch forward only if the new value is greater.
  Equal is idempotent; lower is rejected.
- `updateProtected` requires the supplied epoch to equal the stored epoch and
  the supplied version to equal the stored version, then increments only the
  version.
- A version increment never changes the epoch. An epoch change never implies a
  row revision.

The implementation is honest about the missing piece: there is no Raft,
lease service, or distributed lock. The caller must obtain the epoch from a real
authority outside this repository. The code exposes that seam as
`TrustedIncidentEpochProvider`; it deliberately ships no local implementation
that could be mistaken for a real lease authority.

## Why remove the old update method

The Day 3 repository exposed `updateStatus(incidentId, expectedVersion, status)`.
Keeping it would leave a version-only write that bypasses the fencing epoch.
That is worse than an API break inside an internal module.

The replacement is:

```text
Database.incidentWriter()
  -> ResilientIncidentWriter
       -> JdbcIncidentWriter
            -> package-private repository write primitives
```

The repository's write methods are package-private. Read queries stay public.

## Why an audit table now

Day 3 deliberately avoided an audit table because no contract needed one. Day 4
requires a transactional side effect that must roll back with a rejected update.
The audit row is now a real requirement, so the table is justified.

The successful update and audit insert use one connection and one transaction.
A rejected conditional update throws before the audit insert and rolls back. A
deliberate audit-trigger failure proves the reverse direction: the incident
update also rolls back when the audit write fails.

This test matters because a circuit breaker or exception handler that mishandles
the transaction boundary can leave a durable audit entry for a transition that
never committed.

## Circuit breaker choices

The breaker wraps every mutating incident operation, not just `updateProtected`.
Epoch registration is also a write to the same dependency, so leaving it outside
the breaker would be inconsistent.

Production settings are explicit in `IncidentResilienceConfig`:

```text
failure rate 50%, slow call 200 ms, slow rate 50%
window 10 calls, minimum 5 calls
OPEN wait 5 s, HALF_OPEN permits 3 trials
```

Business exceptions are ignored with
`ignoreExceptionsPrecedenceEnabled(true)`, so they neither count as failures nor
dilute the failure rate as successes. Infrastructure failures are recorded.

The breaker has no fallback and no retry. If it is OPEN, callers receive
`IncidentCircuitOpenException` and the database is not touched. A fallback that
returned an optimistic incident object would be a correctness bug.

Unit tests use a 10 ms OPEN wait and a 4-call window. They do not wait the
production five seconds. The half-open test keeps three trial calls blocked so
the fourth is deterministically rejected, then releases them and observes the
transition back to CLOSED.

One subtlety learned from the Resilience4j implementation: in HALF_OPEN, the
minimum number of calls is effectively capped by the permitted trial count, so a
failed probe may not reopen immediately on the first failure. The test submits
the configured three failing probes and then asserts OPEN; the documentation
says "failed probes cause the breaker to reopen," not "the first failed probe
reopens it."

## Concrete evidence

Default suite:

```text
Tests run: 108, Failures: 0, Errors: 0, Skipped: 17
BUILD SUCCESS
```

Real MySQL + Redis:

```text
Tests run: 108, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

Focused MySQL outcomes:

- epoch 10 registered, epoch 11 registered, repeated 11 idempotent;
- epoch 9 rejected with stored epoch still 11;
- epoch 10 protected write rejected; epoch 11 write succeeded at version 1;
- two workers read version 0, released a barrier, exactly one succeeded and one
  received `OptimisticConcurrencyException`; exactly one audit row remained;
- a stale update added no audit row;
- a forced audit failure rolled the incident row back to its old version;
- `FOR UPDATE NOWAIT` on a second connection still failed with MySQL 3572;
- real business conflicts left the breaker CLOSED; closing the Hikari pool made
  the breaker OPEN and the next call was rejected without touching the pool.

## What this does not prove

- No genuine distributed epoch issuer or multi-node leadership.
- No Raft, lease service, or distributed lock.
- No multi-instance deployment, replication, failover, or partition test.
- No shared circuit-breaker state across JVMs.
- No public incident API or authenticated owner identity.
- No retry/outbox for rejected incident writes.
- No claim that the epoch value is trustworthy if an attacker can call the
  internal writer directly; authorization is future work.

## Interview summary

The honest story is: "I made the database enforce two independent conditions on
an incident write: the current fencing epoch and the expected row version. Epoch
registration is forward-only and idempotent, and a rejected update rolls back
its audit row in the same transaction. I wrapped the write boundary in a
Resilience4j circuit breaker that counts only dependency failures, leaves stale
epoch and optimistic conflicts out of the failure rate, and fails closed when
open. I did not implement leader election; the epoch issuer remains an external
lease authority, and the docs say so."
