# Java Control-Plane REST Facade

**Status:** Implemented and tested as a local JDK `HttpServer` service with an
in-memory repository by default and an optional MySQL-backed repository. It is
not connected to the Rust agent transport and does not derive identity from
production authentication. It pins the versioned REST contract, deterministic
policy decisions, human-approval boundaries, and a transactional job/outbox
write.

## 1. Service boundaries

`services/operations-service` exposes `/api/v1/...`:

```text
GET  /operations
GET  /policies
GET  /playbooks          (explicitly status=not_implemented)
GET  /jobs
POST /jobs
GET  /jobs/{jobId}
POST /jobs/{jobId}/approve | /reject | /cancel
GET  /approvals
GET  /approvals/{approvalId}
GET  /audit
```

`X-Tenant-Id` is required on every request; a body-level `tenant_id` that
disagrees is rejected with 403. `X-Operator-Id` is required for approvals.
Those headers are a test seam: a deployment must derive both from verified
credentials.

## 2. Deterministic policy

Registered operations carry an ID, version, risk class, capability, and
approval requirement. Evaluation is versioned (`POLICY_VERSION = 3`):

```text
R0          -> ALLOW
R4          -> DENY (no job is created)
R1/R2/R3    -> REQUIRE_APPROVAL
```

Submission computes a SHA-256 digest over the canonical job intent. Repeating
an identical intent returns the existing job instead of minting a second
grant. A missing or unknown operation/version fails before a job is created.

## 3. Approval and grant boundaries

An approval requires:

- an authenticated distinct approver (`approver != proposer`);
- the exact expected request digest;
- a job currently in `AWAITING_APPROVAL`.

Self-approval, a mismatched digest, or an unknown job is rejected. Approval
records are immutable and every decision emits an audit event. A grant
reference is created only after ALLOW or a successful approval. The reference
is opaque: this facade holds no signing key and does not claim a real signed
grant.

`config.apply` (R4) is denied without creating a job. `service.restart` (R3)
waits for a human decision.

## 4. MySQL-backed adapter

`V3__create_operations.sql` defines normalized tables for operation
definitions, jobs, approvals, tenant-scoped audit events, and a transactional
outbox, with a unique intent constraint per tenant. `JdbcOperationsRepository`
uses HikariCP and runs every mutation in one transaction:

- creating a job inserts the job row, its audit events, and its
  `job.authorized` outbox row together;
- an approval decision inserts the approval, updates the job, and upserts the
  authorization outbox row together;
- a rollback leaves no partial job, approval, audit, or outbox row.

This is one MySQL transaction. It is not a distributed transaction across
Kafka, gRPC, or a remote host.

`OpsApp` selects the JDBC repository when `OPS_DB_URL` is set (with
`OPS_DB_USER`/`OPS_DB_PASSWORD`) and otherwise uses the in-memory repository.

## 5. Outbox relay

`OutboxRelay` reads undispatched outbox rows in primary-key order, publishes
each one, and marks it dispatched only after the broker acknowledges it:

```text
audit.*        -> operations.audit.v1
job.authorized -> jobs.requested.v1
message key    = outbox id (stable consumer dedupe key)
```

A crash between the acknowledgement and the database mark republishes the row
on the next run. That is at-least-once delivery, not exactly-once; consumers
must deduplicate on the key. `KafkaOutboxPublisher` uses `acks=all` and an
idempotent producer, which prevents broker-side duplicates from producer
retries within one session but does not make the database mark and broker ack
atomic. There is no consumer, retry/DLQ policy, or scheduling loop in this
increment.

## 6. Outbox consumer

`OutboxProcessor` handles one message with a bounded retry policy (1–5
attempts, 0–5 s backoff) and a process-local dedupe cache keyed by the stable
outbox id. A permanent failure is dead-lettered; if the dead-letter publish
fails the record is not acknowledged. `OutboxConsumer` polls one bounded batch,
processes it, and commits offsets only after each record is handled or
dead-lettered. It seeks back and stops on a delivery failure.

The guarantee is at-least-once: the dedupe cache does not survive a restart, so
a duplicate is possible after a crash. There is no transactional
consume-process-produce and no exactly-once claim.

## 7. Tests

```bash
mvn -q test
```

Full Java reactor: **216 tests, 0 failures, 0 errors** (23 opt-in/skipped by
default: 17 historical ingestion integration tests, 4 MySQL/JDBC tests, and 2
Kafka tests). The operations service contributes six loopback HTTP tests. With local
MySQL 8.0.40 and Kafka 3.9.0 containers and the opt-in flags set:

- 4 JDBC tests passed: job/outbox/audit rows commit together, intent
  resubmission is idempotent across reconnect, approval is durable and
  digest-bound with separation of duties enforced after reload, the relay
  publishes in order and marks rows, and a failed mark replays at least once;
- 2 Kafka tests passed: a message published by the real producer was consumed
  back from the broker with the same key and payload; and the bounded consumer
  handled one record, dead-lettered a permanently failing one, and committed
  offsets so nothing was redelivered.

The relay-plus-Kafka composition is covered by two separate tests (relay with a
recording publisher, Kafka publisher round trip), not one end-to-end test.

## 8. Remaining work

- Derive tenant and operator identity from authenticated credentials.
- Replace opaque grant references with signed grants from a protected authority.
- Wire the facade to the Rust control API/gRPC transport and MCP gateway.
- Add pagination, rate limits, request schemas, and error-code documentation.
- Add an outbox relay scheduling loop, consumer, retry/DLQ policy, and a
  combined relay-to-Kafka end-to-end test.
