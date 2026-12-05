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

## 5. Tests

```bash
mvn -q test
```

Full Java reactor: **207 tests, 0 failures, 0 errors** (the two MySQL
integration tests are skipped unless `OPS_IT=true`). The operations service
contributes six loopback HTTP tests and two JDBC tests. With a local MySQL
8.0.40 container and `OPS_IT=true`, both JDBC tests passed: job/outbox/audit
rows commit together, intent resubmission is idempotent across a repository
reconnect, and an approval is durable and digest-bound with separation of
duties enforced after reload.

## 6. Remaining work

- Derive tenant and operator identity from authenticated credentials.
- Replace opaque grant references with signed grants from a protected authority.
- Wire the facade to the Rust control API/gRPC transport and MCP gateway.
- Add pagination, rate limits, request schemas, and error-code documentation.
- Add an outbox relay that publishes committed outbox rows to Kafka with an
  at-least-once guarantee and a consumer-side idempotency key.
