# Java Control-Plane REST Facade

**Status:** Implemented and tested as a local JDK `HttpServer` service. It is
not connected to the Rust agent transport, does not use MySQL at runtime, and
does not derive identity from production authentication. It pins the versioned
REST contract, deterministic policy decisions, and human-approval boundaries so
a future adapter can be wired underneath it.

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

## 4. MySQL migration

`V3__create_operations.sql` defines normalized tables for operation
definitions, jobs, approvals, and tenant-scoped audit events, with unique
intent constraints and tenant-scoped indexes. The local facade does not use
these tables and does not claim MySQL durability.

## 5. Tests

```bash
mvn -q test
```

Full Java reactor: **205 passed, 0 failures, 0 errors**. The operations
service contributes six loopback HTTP tests covering versioned metadata,
tenant enforcement, automatic R0 submission with idempotency, human approval
with separation of duties and exact digest, R4 denial without job creation,
and job read/cancel with tenant-scoped audit.

## 6. Remaining work

- Replace the in-memory store with a MySQL-backed adapter using V3.
- Derive tenant and operator identity from authenticated credentials.
- Replace opaque grant references with signed grants from a protected authority.
- Wire the facade to the Rust control API/gRPC transport and MCP gateway.
- Add pagination, rate limits, request schemas, and error-code documentation.
