# Architecture Notes

**Single source of truth** for the architecture notes of the Unified AI
Incident Intelligence & Infrastructure Operations Platform.

This file was merged on 2026-12-06 from the 34 notes that previously lived
in `docs/architecture/` and organized into four planes: control, data,
intelligence, and execution. Every note is preserved in full; an explicit
anchor per note keeps existing links working.

A note is filed under the plane that owns its main subject. Several notes
cross planes (for example, the certificate note covers control-plane
identity and an execution-plane helper); the plane introductions say so.
Status statements inside a note describe the increment at which it was
written. For current verified status and test counts see
[`docs/project-status.md`](project-status.md) and [`README.md`](../README.md).

## Contents

**Control Plane**

- [R1a — Durable Control-Plane State](#r1-control-plane-state)
- [R1b — Durable Enrollment in the mTLS Transport](#r1b-durable-enrollment-transport)
- [R1c — Central Authorization, Signed Grants, and the Outbox](#r1c-authorization-grants-outbox)
- [R1d — Durable Session Registration and Resume](#r1d-session-resume)
- [R1f — Versioned Control-Plane API and Explicit Reconciliation](#r1f-control-api-reconciliation)
- [R1g — API Authentication, mTLS, and Reconciled Dispatch](#r1g-api-auth-mtls-reconciled-dispatch)
- [R1h — One Shared Dispatch and Reconciliation Coordinator](#r1h-shared-dispatch)
- [R2b — Durable Certificate Records and Revocation Enforcement](#r2b-durable-certificates-crl)
- [Playbook Registry](#playbook-registry)
- [Operator Reconciliation Workflow](#operator-workflow)
- [Java Control-Plane REST Facade](#java-operations-rest-facade)
- [Threat Model](#threat-model)

**Data Plane**

- [Day 2 Architecture: Bounded HTTP Ingestion](#day-02-ingestion)
- [Day 3 Architecture: MySQL Persistence and Redis Admission Limits](#day-03-persistence-rate-limit)
- [Day 4 Architecture: Epoch Fencing and a Resilience4j Incident Write Breaker](#day-04-resilience-epoch-fencing)
- [Day 5 — Kafka Producer Boundary](#day-05-kafka-producer)
- [Day 6: Bounded, Resilient Kafka Consumer](#day-06-kafka-consumer)
- [Day 7 — Flink 2.0 Stateful Anomaly Detection Engine](#day-07-flink-anomaly-detection)
- [Day 8 — Append-Only Iceberg Sink and Trino Verification](#day-08-iceberg-lakehouse)
- [Kafka Topics and Event Schemas](#kafka-event-schemas)
- [Database Entity Relationship Diagram](#database-erd)

**Intelligence Plane**

- [Day 11: Project A AI Analyst Vertical Slice](#day-11-ai-analyst)
- [Day 12: Bounded ReAct Incident Investigator and Platform MCP Tools](#day-12-mcp-react)
- [AI Investigation Workflow](#ai-investigation-workflow)
- [R3 — MCP Remote-Operation Gateway](#r3-mcp-remote-operations)

**Execution Plane**

- [Agent Foundation (Phase 1)](#agent-foundation)
- [Day 13 — Remote Agent Foundation (R0 Diagnostics)](#day-13-remote-agent-foundation)
- [Day 14 — Durable Job Journal and `UNKNOWN_OUTCOME`](#day-14-durable-job-journal)
- [Day 15 — Agent Transport, Enrollment, and Journal-Wired Sessions](#day-15-transport-enrollment)
- [R1e — Authorized Assignments Over the mTLS Transport](#r1e-authorized-assignment-transport)
- [R2 — Certificate Lifecycle, Helper Boundary, and Redaction](#r2-certificates-helper-redaction)
- [Agent Execution Loop](#agent-execution-loop)
- [Remote Agent Deployment Artifacts](#deployment-artifacts)
- [R4 — Bounded, Redacted Telemetry and Load/Failure Tests](#r4-observability)
- [Service Observability Foundation](#service-observability)

## Part I — Control Plane

What decides, authorizes, records, and coordinates work: durable state, identity and certificates, policy, approvals, signed grants, dispatch orchestration, the versioned API, operator tooling, playbooks, and the security model.

---

<a id="r1-control-plane-state"></a>

### 1. R1a — Durable Control-Plane State

### R1a — Durable Control-Plane State

**Status:** Implemented and tested as a local Rust library. It is not a deployed
control plane. R1b wired durable enrollment consumption into the transport; R1c
added durable authorization, central policy, approvals, signed grants, a local
gate, and an outbox; R1d added durable session records and resume; R2 added
certificate lifecycle, a helper protocol, and redaction. This document keeps
the R1a snapshot. A control-plane API, live outbox-to-transport dispatch, a real
privileged helper, and MCP remote-operation tools remain unimplemented.

#### 1. Why this increment

Day 15 proved a versioned mTLS gRPC stream with single-use enrollment, session
heartbeats, and journal-wired assignment. Its enrollment authority and session
map were in memory: a restart lost unconsumed tokens, consumed-token history,
the host/agent registry, and the durable record of a job before dispatch.

The master specification requires:

- tenant-scoped hosts, agents, and jobs,
- enrollment records that store only token hashes,
- state persisted before dispatch,
- an explicit `UNKNOWN_OUTCOME`,
- versioned state and migrations,
- no blind retry of non-idempotent uncertain operations.

R1a adds the first durable control-plane boundary. It deliberately stops before
transport integration, policy, approvals, grants, and an outbox dispatcher.

#### 2. Scope

```text
control-plane caller
  -> register_host(tenant, host, environment)
  -> register_agent(tenant, host, agent, public_key)
  -> issue_enrollment(tenant, host, agent, capabilities, ttl)
       -> plaintext token returned once
       -> SHA-256 hash persisted
  -> consume_enrollment(token, binding, session_id)
       -> single use
       -> binding + capability checks
  -> create_job(tenant, host, agent, job, operation, version, parameter hash)
       -> persisted as `created` before dispatch
  -> mark_dispatched(tenant, job, session_id)
  -> record_result(...) | cancel_job(...)
```

The store does not execute diagnostics and does not perform network I/O. It is
a state boundary that a future control-plane API and dispatcher call.

#### 3. File format

One append-only JSON Lines file behind one exclusive advisory lock:

```json
{
  "schema_version": 1,
  "seq": 0,
  "recorded_at_unix_ms": 1000000,
  "event": {
    "type": "host_registered",
    "data": {
      "tenant_id": "tenant-a",
      "host_id": "host-1",
      "environment": "prod",
      "registered_at_unix_ms": 1000000
    }
  }
}
```

Properties:

- `schema_version` is closed at `1`. An unsupported version fails closed.
- `seq` starts at `0` and must increase by exactly one.
- The event tag is explicit; unknown event types fail deserialization.
- One record is bounded to 256 KiB.
- The store is bounded to 1,000,000 records.
- Only lowercase 64-character SHA-256 hashes and Ed25519 public keys are
  accepted for their respective fields.

#### 4. Records

| Record | Key | Notes |
|---|---|---|
| `HostRecord` | tenant + host | Environment is immutable after registration |
| `AgentRecord` | tenant + agent | Host, environment, and public key are immutable |
| `EnrollmentGrant` | token SHA-256 hash | No plaintext token is stored |
| `ControlJob` | tenant + job | Immutable intent plus dispatch/terminal state |

`EnrollmentGrant` binds tenant, host, environment, agent, capabilities, issue
time, and expiry. On consumption it also records the session ID.

`ControlJob` binds tenant, host, agent, job ID, operation ID, operation version,
and parameter hash. Terminal `failed` and `unknown_outcome` states require a
machine error code. A timeout maps to `unknown_outcome`, never to success or a
clean failure.

#### 5. Commands and invariants

##### Host and agent registration

- IDs are bounded and reject control characters.
- A host is unique per tenant.
- An agent belongs to exactly one registered host and inherits its environment.
- Re-registering the same binding is idempotent and returns the original record.
- Re-registering with a different environment, host, or public key is a
  conflict.

##### Enrollment

- The agent, host, and environment must already be registered and consistent.
- Capabilities must be non-empty, bounded, and one of the six registered R0
  operation IDs. Unknown names are rejected without fuzzy matching.
- The TTL is bounded to 60 seconds through 1 hour.
- The token is 256 bits from the OS RNG with an `enr_` prefix.
- Only `SHA-256(token)` is written. `Debug` redacts the plaintext secret.
- Consumption is single-use and durable across reopen.
- A binding or capability mismatch does **not** consume the token.
- A malformed or unknown token returns the same unknown-token code; the store
  does not reveal whether a similar token exists.
- Expiry is checked against the caller-supplied control-plane clock.

##### Jobs

- A job requires a registered host and agent, and the agent must belong to that
  host.
- The operation must be registered and the version must match its current spec.
- The parameter hash must be a lowercase 64-character SHA-256 digest.
- `create_job` persists `created` before any transport call. A duplicate with
  the same intent is idempotent; a conflicting intent is rejected.
- `mark_dispatched` requires `created`, records the session ID, and is
  idempotent for the same session. A different session is a conflict.
- A terminal result requires `dispatched`. Cancellation is allowed from
  `created` or `dispatched`.
- Terminal states are idempotent only when the state and error code match.
  A conflicting second result is rejected.
- `pending_jobs(tenant)` is the durable restart retry set, ordered by creation
  time then job ID. It is not an outbox dispatcher.

##### Result mapping

| Wire status | Control state | Error code |
|---|---|---|
| `OK` | `succeeded` | none |
| `FAILED` | `failed` | required |
| `DENIED` | `failed` | supplied or `policy_denied` |
| `TIMEOUT` | `unknown_outcome` | supplied or `timeout` |
| `UNKNOWN_OUTCOME` | `unknown_outcome` | supplied or `unknown_outcome` |
| `UNSPECIFIED` | rejected | rejected |

#### 6. Durability and recovery

Every mutation follows this order:

```text
validate against current projection
  -> append one JSON line
  -> flush
  -> sync_data
  -> update in-memory projection
  -> increment sequence
```

A failed append does not change in-memory state. A crash after the durable write
but before the projection update is repaired by replay on the next open.

Replay:

- reads with a bounded line buffer,
- truncates only a trailing partial record without a newline,
- rejects an empty complete record,
- rejects malformed JSON,
- rejects an unsupported schema version,
- rejects a non-monotonic sequence,
- re-validates every event and transition,
- allows an exact duplicate event so a retried write is idempotent,
- rejects a conflicting duplicate.

A complete corrupt record is never silently skipped. The store fails closed.

#### 7. Security analysis

Properties gained:

- enrollment tokens are never stored in plaintext;
- token consumption is single-use and survives restart;
- a binding or capability mismatch does not burn a legitimate token;
- host/agent/enrollment/job lookups are tenant-scoped;
- no shell, SQL, path, URL, or arbitrary command enters the record schema;
- job intent is durable before dispatch;
- a timeout is recorded as `unknown_outcome`, not a clean success;
- replay cannot silently accept an illegal terminal transition;
- one exclusive lock prevents two writers.

Remaining risks:

- the file is not encrypted at rest and is not tamper-proof against a local
  privileged attacker;
- tenant isolation is logical inside one file, not cryptographic;
- in R1a the transport still used its in-memory authority. R1b made enrollment
  durable, but connected session state is still in memory;
- no central policy, approval, or signed grant gates `create_job` or
  `mark_dispatched`;
- the stored Ed25519 public key is only shape-validated and is not used yet;
- there is no outbox dispatcher or automatic reconciliation of an uncertain
  send;
- there is no rate limit, quota, log compaction, rotation, or archival;
- job results and diagnostic payloads are not stored;
- no performance, disk-growth, or crash-injection measurement was run.

#### 8. Verification

Environment: Rust 1.99.0, Cargo 1.99.0, Linux, local temporary files only.

```text
cargo fmt --all -- --check: PASS
cargo clippy --workspace --all-targets -- -D warnings: PASS
cargo test --workspace: 101 passed, 0 failed

control 16
```

The 16 control tests cover:

1. host and agent persistence across reopen;
2. idempotent registration and conflicts;
3. tenant-scoped IDs and lookups;
4. hash-only enrollment persistence;
5. single-use enrollment across reopen;
6. non-consuming binding and capability mismatches;
7. expiry and unknown tokens;
8. invalid capability and TTL rejection;
9. durable job intent and ordered pending jobs;
10. dispatch and reopen;
11. idempotent and conflicting job intents;
12. explicit result mapping and terminal idempotency;
13. cancellation rules;
14. torn-tail truncation and corrupt-line rejection;
15. unsupported schema rejection;
16. exclusive locking and idempotent duplicate-event replay.

No external service, root privilege, hosted credential, or performance
measurement was used.

#### 9. Later boundaries

1. ~~Wire the store into `agent-transport` for enrollment.~~ Done in R1b.
2. ~~Persist and restore session identity without reusing the enrollment
   token.~~ Done in R1d: `SessionRecord`, rotating hashed resume tokens, and
   revocation.
3. ~~Add central policy evaluation with a versioned policy record.~~ Done in
   R1c: exact-match `PolicySet`.
4. ~~Add approval binding and Ed25519-signed execution grants over tenant, host,
   agent, operation, version, parameter hash, policy version, playbook version,
   expiry, and nonce.~~ Done in R1c.
5. ~~Add an outbox dispatcher that sends only after the durable grant is
   recorded and does not retry an uncertain send.~~ Done in R1c as a synchronous
   library dispatcher; live gRPC dispatch is not wired.
6. ~~Add certificate issuance, rotation, revocation, and a TLS-version
   decision.~~ Partially done in R2: an in-memory CA-side library and a
   TLS-1.3-only config builder; durable records and live enforcement are not
   done.
7. ~~Add a typed helper boundary only after local grant validation is designed
   and tested.~~ Partially done in R2: the protocol, peer check, and grant
   validation exist with a mock backend; the real root helper is not installed
   or verified.

---

<a id="r1b-durable-enrollment-transport"></a>

### 2. R1b — Durable Enrollment in the mTLS Transport

### R1b — Durable Enrollment in the mTLS Transport

**Status:** Implemented and tested on loopback as a historical increment. The
transport consumes enrollment grants through the durable `agent-control` store
instead of the in-memory authority. It is still not a deployed control plane.
Later increments added session resume (R1d), central policy/approvals/grants and
an outbox (R1c), certificate lifecycle, a helper protocol, and redaction (R2).
This document keeps the R1b snapshot; see the R1c/R1d/R1e/R2 documents for the newer
boundaries. Live outbox-to-transport dispatch, a control-plane API, a real
privileged helper, and MCP remote-operation tools remain unimplemented.

#### 1. Why this increment

R1a added a durable, tenant-scoped store for hosts, agents, enrollment hashes, and
jobs, but the Day 15 transport still used `EnrollmentAuthority` in memory. A
restart of the transport therefore lost every unconsumed token and every
consumed-token record, even though the control store could persist them. The
master specification requires state to be durable and enrollment tokens to be
stored only as hashes. R1b closes that specific gap.

#### 2. What changed

##### 2.1 Enrollment is authority-agnostic

`agent-enrollment` now exposes:

```rust
pub trait EnrollmentConsumer {
    fn consume(
        &mut self,
        token: &str,
        binding: &EnrollmentBinding,
        session_id: &str,
        now_ms: u64,
    ) -> Result<EnrollmentIdentity, EnrollmentError>;
}
```

Both implementations exist:

- `EnrollmentAuthority` keeps the Day 15 in-memory behavior and ignores the
  session ID because it stores no session field.
- `ControlStore` writes the consumption durably and records the session ID on
  the grant.

`AgentSession::establish` is generic over `EnrollmentConsumer`, so the session
state machine does not know which authority is in use.

##### 2.2 Transport enrollment source

`agent-transport` adds:

```rust
pub enum EnrollmentSource {
    Memory(EnrollmentAuthority),
    Durable(ControlStore),
}

impl TransportService {
    pub fn new(authority: EnrollmentAuthority, journal: Journal) -> Self;
    pub fn with_control_store(store: ControlStore, journal: Journal) -> Self;
    pub fn enrollment_is_durable(&self) -> bool;
}
```

`TransportService::new` preserves the Day 15 in-memory path. The durable path
requires the host and agent to be registered in the control store before a token
can be issued. `issue_enrollment` now takes the agent ID and returns a
`PublishedEnrollment` carrying the once-only secret and the persisted hash.

Issuance with the durable source maps control-store failures into enrollment
errors so the transport exposes a single machine-code surface:

| Control-store failure | Enrollment error |
|---|---|
| unknown/mismatched binding | `BindingMismatch` |
| unknown token | `UnknownToken` |
| already consumed | `AlreadyConsumed` |
| expired | `Expired` |
| missing capability | `CapabilityNotGranted` |
| invalid field | `InvalidField` |
| I/O, lock, corruption, unsupported schema | `Unavailable` |

#### 3. Consumption path

```text
agent stream hello
  -> protocol version check
  -> AgentSession::establish
       -> EnrollmentConsumer::consume(token, binding, session_id, now)
            memory: in-memory records
            durable: ControlStore::consume_enrollment
                      -> validate grant, binding, capabilities
                      -> append EnrollmentConsumed
                      -> flush + sync_data
                      -> record consumed_at and session_id
  -> session inserted only after a successful consume
```

Properties:

- Only the SHA-256 token hash reaches the append-only log.
- The plaintext token is returned once and is redacted from `Debug`.
- A binding or capability mismatch does not consume the token.
- Reuse returns `enrollment_already_consumed`.
- The consumed session ID is durable and can be audited later.
- The consumed grant survives a transport restart because it lives in the
  control store.

#### 4. What is deliberately not wired

- **Job state.** `assign`, `mark_running`, and result handling still use the
  local `agent-journal` only. R1b does not dual-write jobs into the control
  store, so there is no cross-store consistency claim.
- **Sessions.** Connected sessions remain an in-memory map. Restarting the
  transport still requires a new enrollment token; session resume is a future
  increment.
- **Policy, approvals, grants, outbox.** A job can still be assigned without a
  policy decision, approval, or signed grant. The control store records
  enrollment and job state, but it does not authorize execution.
- **Certificates.** The stored Ed25519 public key is still shape-only. The test
  PKI is generated in-process and is not a certificate authority.

#### 5. Verification

Environment: Rust 1.99.0, Cargo 1.99.0, Linux, loopback TLS, temporary files.

```text
cargo fmt --all -- --check: PASS
cargo clippy --workspace --all-targets -- -D warnings: PASS
cargo test --workspace: 104 passed, 0 failed

transport 8
control 16
```

The three new transport tests:

1. `durable_enrollment_is_hashed_and_single_use_over_the_wire`
   - registers host and agent in a durable store;
   - issues a token with `with_control_store`;
   - asserts the raw control log contains the hash but not the secret or the
     `enr_` prefix;
   - completes a real loopback mTLS hello;
   - checks the consumed event and session ID appear in the raw log;
   - asserts a second connection with the same token is denied.
2. `durable_enrollment_requires_a_registered_agent`
   - asserts issuance fails with `InvalidField("agent_id")` for an unregistered
     agent.
3. `published_enrollment_debug_redacts_the_secret`
   - asserts the once-only secret never appears in `Debug` output.

The five original in-memory transport tests still pass unchanged.

#### 6. Remaining risks

- The control store is a single local file behind one exclusive advisory lock.
  It is not a database, a replication layer, or an outbox.
- There is no log compaction, rotation, quota, or archival policy.
- Tenant isolation is logical, not cryptographic; the file has no encryption at
  rest and is not tamper-proof against a local privileged attacker.
- A successful enrollment does not itself prove the client certificate identity
  matches the agent ID; that binding is still a future design item.
- Durable consumption performs the control-store append and `sync_data` while
  holding the transport's enrollment mutex, on the async connection task. That
  is acceptable for a loopback library and test slice, but a production server
  should move blocking file I/O off the async executor and shard or queue
  enrollment writes.
- No throughput, latency, crash-injection, or long-running measurement was run.

#### 7. Later increments

1. ~~Persist and restore session identity and connection metadata without
   reusing the enrollment token.~~ Done in R1d.
2. Integrate control-store job state with the journal, or define a single owner
   for job state, before claiming a consistent job lifecycle. Still open.
3. ~~Add central policy evaluation with a versioned policy record.~~ Done in
   R1c.
4. ~~Add approval binding and Ed25519-signed execution grants over tenant, host,
   agent, operation, version, parameter hash, policy version, playbook version,
   expiry, and nonce.~~ Done in R1c.
5. ~~Add an outbox dispatcher that sends only after the durable grant is
   recorded.~~ Done in R1c as a synchronous library; live transport dispatch is
   still open.
6. ~~Add certificate issuance/rotation/revocation and a TLS-version decision.~~
   Partially done in R2; durable records and live TLS enforcement are open.

---

<a id="r1c-authorization-grants-outbox"></a>

### 3. R1c — Central Authorization, Signed Grants, and the Outbox

### R1c — Central Authorization, Signed Grants, and the Outbox

**Status:** Implemented and tested as local Rust libraries. Not a deployed
control plane. No HTTP/gRPC control-plane API, tenant database, or key custody
service is implemented. R1e later added a transport dispatch adapter that
carries these signed grants over mTLS; this document keeps the R1c snapshot.
R1f later exposed a versioned control API and explicit reconciliation. A
single shared outbox and reconciliation UI remain unimplemented.

#### 1. Why this increment

R1a/R1b made host registration, enrollment hashes, job intent, and durable
enrollment real. A job could still be created and dispatched without a central
policy decision, an approval, or a signed, tightly bound execution grant. That
is exactly the gap the master specification forbids.

R1c adds four boundaries:

```text
central policy + approval + Ed25519 grant     agent-authorization
local grant validation before diagnostics     agent-gate
durable authorization + dispatch state        agent-control
authorized-only dispatch without blind retry  agent-outbox
store + policy + outbox composition           agent-control-plane
```

#### 2. Policy and approval binding

`agent-authorization` defines a versioned `PolicySet` of exact-match rules:

```text
(tenant, environment, operation, operation_version) -> allow | deny | require_approval
```

- Zero matching rules is a denial.
- More than one matching rule is ambiguous and is a denial/error.
- Duplicate rules are rejected when the policy set is built.
- There are no wildcards or prefix rules, so a typo cannot authorize a family
  of operations.

An `Approval` is bound to the exact request:

```text
tenant, host, environment, agent, job,
operation, operation_version, parameter_hash,
policy_version, playbook_version,
approver, issued_at, expires_at, nonce
```

The authorizer checks the approval against the request and the active policy
version before issuing a grant. An unexpected approval on an `allow` rule is
rejected rather than silently ignored. Approval lifetime is bounded to one hour.

#### 3. Signed execution grant

`ExecutionGrant` is Ed25519-signed over a canonical JSON encoding of
`GrantBinding`. The binding includes:

```text
schema_version, tenant, host, environment, agent, job,
operation, operation_version, parameter_hash,
policy_version, playbook_version,
approval_id, approval_nonce,
issued_at, expires_at, nonce
```

Issuance rules:

- TTL is clamped to 1 second through 15 minutes.
- The nonce is random and single-use at the agent.
- The key is a caller-supplied signing key; this increment does not implement a
  KMS/HSM or key rotation service.

Verification rules in `GrantVerifier`:

- the key ID must be trusted;
- the signature must verify;
- the request must match every binding field;
- issue/expiry must be valid within a 60-second clock skew;
- the nonce must not have been seen before, with a bounded replay cache.

#### 4. Local gate before diagnostics

`agent-gate` validates a persisted authorization before it builds an
`OperationRequest` for `AgentRuntime`:

1. verify the grant signature, binding, expiry, and nonce;
2. recompute the canonical parameter hash from the actual arguments;
3. compare it with the grant and the agent's local policy expectation;
4. only then call the runtime.

Canonical parameter hashing recursively sorts object keys, so key order cannot
change the hash. A replayed, tampered, or parameter-mismatched grant never
reaches the diagnostics core. The local agent allowlist still runs after grant
validation; a valid grant cannot widen the local allowlist.

#### 5. Durable authorization and dispatch

`agent-control` persists `JobAuthorization` (the signed grant and optional
approval) with a `JobAuthorized` event. `mark_dispatched` now refuses any job
without a persisted authorization and returns `job_not_authorized`.

`agent-outbox` iterates `pending_jobs(tenant)` and:

```text
job already dispatched  -> skip (never resend)
no persisted grant      -> NotAuthorized, transport not called
grant present           -> record dispatch durably, then call JobTransport
transport NotDelivered  -> SendFailed { uncertain: false }
transport UnknownOutcome -> SendFailed { uncertain: true }
```

The outbox does not retry. A job whose send state is unknown remains
`dispatched` for explicit reconciliation. It is a library dispatcher, not a
network client; the caller supplies a synchronous `JobTransport`.

#### 6. Control-plane facade

`agent-control-plane` composes the store, authorizer, and outbox:

- `JobSubmission` deliberately omits the environment. The environment is
  resolved from the registered host, so a caller cannot claim a different
  environment than the one the host is bound to.
- `submit` verifies the host/agent binding, evaluates policy, issues a grant,
  creates the durable job, and persists the authorization.
- A policy denial on a new job leaves no orphaned job.
- Resubmitting an identical job returns the existing persisted authorization
  instead of minting a second grant.
- `dispatch_pending` delegates to the outbox.

The facade is not an API server. It does not accept HTTP, does not own TLS, and
does not run the agent transport loop.

#### 7. Tests

```text
agent-authorization   14 tests
agent-gate             6 tests
agent-outbox           4 tests
agent-control         23 tests (including authorization persistence)
agent-control-plane    6 tests
```

Covered behavior includes:

- exact-match policy, zero-match denial, duplicate-rule rejection;
- approval binding/mismatch/expiry and unexpected approval;
- Ed25519 grant issuance, tampering, untrusted key, expiry, nonce replay;
- canonical parameter hashing with reordered keys;
- valid grant executes; replayed/tampered/mismatched grants do not;
- authorization survives store reopen;
- unauthorized jobs never reach the transport;
- uncertain sends are reported and never retried;
- environment cannot be spoofed through the facade;
- policy denial leaves no job.

#### 8. Remaining risks

- Policy, approvals, and grants are in-process libraries. A caller with direct
  store access can still write records; there is no signed audit log or
  tamper-evident chain.
- The signing key is supplied directly. There is no KMS/HSM, key rotation,
  multi-key trust window, or revocation list for signing keys.
- The R1c outbox transport is synchronous and remains separate from
  `agent-transport`; R1e added a separate adapter rather than one shared
  outbox.
- There is no reconciliation command or UI for `UNKNOWN_OUTCOME` sends.
- `agent-gate` is not invoked by the `node-agent` CLI yet; the CLI remains an
  offline R0 diagnostic tool.
- No benchmark, fault-injection, or long-running outbox test was run.

---

<a id="r1d-session-resume"></a>

### 4. R1d — Durable Session Registration and Resume

### R1d — Durable Session Registration and Resume

**Status:** Implemented and tested on loopback. Not a deployed transport. No
certificate-bound identity, session migration, multi-process session store, or
load test is implemented.

#### 1. Why this increment

Day 15 and R1b treated an enrollment token as the only way to start a session.
A dropped stream lost the in-memory session, and reconnecting required a new
enrollment token. That is operationally wrong for a long-lived host agent and
makes token lifetime the reconnect budget.

R1d adds a separate, rotating session credential:

```text
enrollment token  -> one session registration (long-lived credential)
session token     -> one stream resume (rotating, single-use)
```

#### 2. Wire contract

`agent-contracts/proto/agent/v1/agent.proto` adds:

```text
AgentMessage.Resume(ResumeHello)
ResumeHello {
  session_id, agent_id, tenant_id, host_id, environment,
  resume_token, requested_capabilities, nonce, sent_at_unix_ms
}
ServerHello {
  ...,
  session_resume_token,
  resumed
}
```

The schema stays `agent.v1`; this is an additive message/field change. A
protocol-version mismatch is still rejected before any token is consumed.

#### 3. Durable session record

`agent-control` persists `SessionRecord`:

```text
tenant, host, environment, agent, session_id,
resume_token_hash (SHA-256), capabilities,
created_at, expires_at, resumed_at, revoked_at, revocation reason
```

Rules:

- Registration requires an existing consumed enrollment for the same session ID,
  agent, tenant, host, and environment.
- Only the token hash is persisted; the plaintext token is returned once.
- Registration is idempotent for the exact same record; a different record for
  the same session ID is a conflict.
- Resume rotates the token hash and records `SessionResumed`.
- Revocation is durable and idempotent; a revoked session cannot resume.
- Resume rejects unknown/replayed tokens, malformed tokens, expired sessions,
  revoked sessions, and any binding mismatch.
- Rotation invalidates the previous token immediately, so replaying the old
  token fails with `session_resume_unknown_token`.

#### 4. Agent-side resume

`agent-session` adds `AgentSession::resume` and `ReconnectBackoff`:

- `resume` validates expiry, token shape, and the enrollment binding before
  presenting the token.
- A successful resume preserves the session identity and capabilities, rotates
  the token, and marks the session as resumed.
- `ReconnectBackoff` is bounded and exhausts after a fixed attempt count; a
  caller must not reconnect forever. It has no jitter in this increment.
- `SessionError::Resume` carries a stable machine code.

`agent-transport` handles `AgentMessage.Resume`:

- the durable store performs registration/resume; memory mode returns
  `session_resume_unavailable`;
- the server registers the stream in the in-memory session map only after a
  successful resume;
- a second stream for the same session is rejected with
  `session_already_active`;
- the rotated token is returned in `ServerHello`.

#### 5. Tests

```text
agent-session     20 tests
agent-control     23 tests (including session tests)
agent-transport   10 tests
agent-contracts    7 tests
```

Covered behavior:

- durable resume over real mTLS loopback, including token rotation;
- replaying the pre-rotation token is denied;
- the rotated token works;
- wrong binding and wrong session ID are denied;
- revoked and expired sessions cannot resume;
- session registration without a consumed enrollment fails;
- registration and resume survive a store reopen with only hashes on disk;
- memory-mode resume returns a stable denial code;
- reconnect backoff is bounded and resets.

#### 6. Remaining risks

- Session records are in the same append-only JSON file as jobs and
  enrollments. There is no separate session database or TTL index.
- Durable enrollment/session appends and `sync_data` run synchronously on the
  async connection task under a mutex. This is a loopback/library slice, not a
  measured server design.
- Sessions are still tracked in memory per process. A restart can resume from
  the durable record, but two control-plane processes have no distributed
  session ownership or fencing.
- The session token is a bearer credential. It is hashed at rest but is not
  bound to the client certificate or an agent private key.
- There is no jitter, rate limit, or server-side lockout on resume attempts.
- No restart, partition, or reconnect storm test was run.

---

<a id="r1f-control-api-reconciliation"></a>

### 5. R1f — Versioned Control-Plane API and Explicit Reconciliation

### R1f — Versioned Control-Plane API and Explicit Reconciliation

**Status:** Implemented and tested on loopback as local libraries and a
versioned gRPC service; this document keeps the R1f snapshot. R1g later added
tenant-bound bearer authentication, hashed token storage, mTLS, and a
reconciliation policy on the transport dispatch adapter. It is not a deployed
control plane: there is no production identity provider, token rotation,
CRL enforcement, rate limit, audit export, or reconciliation UI. Dispatch
remains the R1e/R1g transport adapter; this API prepares plans and records
outcomes.

#### 1. Why this increment

R1c provided policy, grants, and a facade; R1e carried persisted grants over
mTLS and verified them before journaling. Callers still had to embed the Rust
facade directly, and a `dispatched` job with an uncertain send had no explicit
resolution path. R1f adds a versioned request/response contract and a safe,
terminal reconciliation model.

#### 2. Contract

`control/v1/control.proto` defines `control.v1.ControlApi`:

```text
Evaluate        -> effect, policy_version, reason_code
Submit          -> job view, GrantEnvelope JSON, grant nonce
GetJob          -> job view
PendingJobs     -> job views in creation order
PrepareDispatch -> DispatchPlan list with signed envelopes
Reconcile       -> resolved job view
RecordResult    -> resolved job view
Cancel          -> resolved job view
```

Every request carries `api_version = 1`. Any other value is rejected with
`InvalidArgument(api_version_unsupported)` before durable state is touched.
Responses carry the same version.

`JobIdentity` deliberately omits the environment. The server resolves it from
the registered host through the existing `ControlPlane` facade, so a caller
cannot claim a different environment. `Submit` still evaluates policy, binds
the approval if one is supplied, persists the job, and persists the grant.

#### 3. Dispatch plans

`PrepareDispatch` returns a plan for each `created` job that has a persisted
grant matching the exact job intent:

```text
job_id, operation_id, operation_version, parameter_hash,
playbook_version, authorization_json, expires_at_unix_ms, nonce
```

`assignment_from_plan` converts a plan into `agent_contracts::JobAssignment`
after checking that every advertised field agrees with the signed grant and
that the plan has not expired. The signature and nonce are still verified by
the R1e transport and the agent-side gate.

The API does **not** dispatch. There is no `Dispatch` RPC and no transport
handle inside `ControlApi`. Dispatch is performed by
`TransportService::dispatch_pending_authorized` or by an embedder that passes
plans to `TransportService::assign`. This avoids a second owner of job state,
but it also means the API and the transport must be configured consistently.

#### 4. Reconciliation

`agent-control` records `ReconciliationRecord` events in the same append-only
log:

```text
tenant, job, resolution, reason_code, reconciled_at, resulting_state
```

Resolutions:

- `confirmed_delivered` — operator confirmation; the job stays `dispatched`;
- `unknown_outcome` — terminal `unknown_outcome` with a required reason code;
- `cancelled` — terminal `cancelled`.

Rules:

- only a `dispatched` job can be reconciled;
- terminal state is final — a second, different resolution is rejected;
- repeating the same resolution and reason is idempotent;
- there is deliberately **no requeue** action. An uncertain operation is never
  retried blindly; a retry needs a new job intent and a new grant.

The record contains no payload, credential, grant, or approval. It is replayed
on store reopen like every other event.

#### 5. Tests

```text
agent-control       27 tests (4 new reconciliation tests)
agent-control-api    3 tests
Full workspace     187 passed, 0 failed
```

The loopback gRPC tests cover:

- version rejection before any state change;
- submit with a versioned identity and a decodable persisted grant envelope;
- pending-job listing, plan preparation, and plan-to-assignment conversion;
- agent-side verification of the resulting assignment against the session
  binding;
- idempotent confirmation, explicit result recording, and rejection of a
  resolution after a terminal state.

No TLS, external service, hosted credential, root privilege, or benchmark was
used.

#### 6. Remaining risks

- The gRPC service has no caller authentication or TLS. All callers sharing
  the listener are implicitly trusted.
- `PrepareDispatch` is advisory: dispatch state is owned by the transport
  adapter, not by the API. Two differently configured adapters can still make
  inconsistent choices.
- There is no batching, pagination, rate limit, or message-size policy beyond
  the 1 MiB envelope bound.
- Reconciliation requires an operator to choose the resolution; there is no
  probe that verifies the host outcome and no automatic confirmation.
- `ConfirmedDelivered` does not prove the agent executed anything; it only
  records an operator assertion.
- No load, fault-injection, or long-running service test was run.

---

<a id="r1g-api-auth-mtls-reconciled-dispatch"></a>

### 6. R1g — API Authentication, mTLS, and Reconciled Dispatch

### R1g — API Authentication, mTLS, and Reconciled Dispatch

**Status:** Implemented and tested on loopback; this document keeps the R1g
snapshot. R1h later moved planning, dispatch-state ordering, and failure policy
into one shared `agent-dispatch` coordinator used by both adapters. The control API now has
tenant-bound bearer authentication, token hashes only at rest, an optional
mTLS server configuration, and tenant checks on every RPC. The transport
dispatch adapter records dispatch before destination/send failures and can
optionally terminate a failed send as `unknown_outcome`. It is still not a
deployed control plane: no tenant identity provider, KMS, token rotation, CRL
enforcement, or operator workflow is implemented.

#### 1. Token authentication

`agent-control-api::ApiAuth` is a tonic interceptor:

- tokens are `ctl_` + 64 characters and are provisioned as
  `(tenant, plaintext token)` pairs;
- only SHA-256 token hashes are retained, keyed to one tenant;
- the plaintext is never stored and is redacted from `Debug`;
- `Authorization: Bearer <token>` is required on every RPC;
- the interceptor injects `AuthenticatedTenant` into request extensions;
- every handler compares that tenant with the `tenant_id` in the request body;
  a mismatch is `PermissionDenied`, an unknown or missing token is
  `Unauthenticated`.

This is an API credential check, not a production identity provider. There is
no refresh, revocation list, rate limit, or audit of token use.

#### 2. Transport security

`server_tls_config(certificate, private_key, client_ca)` builds a tonic server
configuration that requires a client certificate signed by the supplied CA.
The loopback test proves:

- a client with a CA-signed certificate can call the API over mTLS;
- a client without a certificate cannot establish a channel.

The caller supplies certificate material. There is no ACME/EST, durable CA
store, CRL/OCSP enforcement, or binding between the API client certificate and
the bearer token's tenant.

#### 3. Reconciled dispatch

`agent-transport` now records dispatch **before** destination checks and the
send, matching `agent-outbox` ordering:

```text
persist grant + match job + build envelope
  -> mark dispatched
  -> check session tenant/host/agent
  -> assign over mTLS
  -> on failure: report SendFailed, never retry
```

`DispatchFailurePolicy` controls post-dispatch failures:

- `LeaveDispatched` (default) — the job stays `dispatched` for an explicit
  operator decision;
- `MarkUnknownOutcome` — the adapter terminates the job as `unknown_outcome`
  with reason `transport_send_failed`.

`TransportService::reconcile_job`, `reconciliations`, and `control_job` expose
explicit resolution and durable reads from the control store. Explicit
reconciliation is one-shot and idempotent; there is no requeue and no automatic
host-outcome probe.

Pre-dispatch failures (missing authorization, mismatched job, expired grant,
envelope error) do not change job state and are reported without any
reconciliation record.

#### 4. Tests

```text
agent-control-api   5 tests (2 new: token binding, mTLS)
agent-transport    13 tests (1 new: reconciled dispatch)
Full workspace    192 passed, 0 failed
```

New coverage:

- missing/unknown tokens are rejected; a valid tenant-A token cannot act on
  tenant B; token hashes never appear in `Debug`;
- mTLS allows a CA-signed client and rejects a certificate-less client;
- a failed send leaves the job `dispatched` under the default policy;
- explicit `unknown_outcome` reconciliation is terminal and idempotent;
- with `MarkUnknownOutcome`, a failed send terminates the job and records
  `transport_send_failed`.

#### 5. Remaining risks

- Bearer tokens and client certificates are independent credentials; a stolen
  token plus any valid client certificate is accepted.
- No token rotation, revocation, expiry, or rate limiting.
- mTLS certificate revocation is not enforced; a CA-signed certificate from a
  revoked leaf is still accepted.
- `MarkUnknownOutcome` is conservative but may terminate a job that was in
  fact delivered. It never claims success.
- Automatic reconciliation applies to every post-dispatch failure, including
  an unknown session; operators cannot distinguish those cases in the job
  record beyond the shared reason code.
- API audit events are not exported; only control-store reconciliation records
  are durable.
- No load, fault-injection, or long-running service test was run.

---

<a id="r1h-shared-dispatch"></a>

### 7. R1h — One Shared Dispatch and Reconciliation Coordinator

### R1h — One Shared Dispatch and Reconciliation Coordinator

**Status:** Implemented and tested on loopback. The control API and the mTLS
transport now call the same `agent-dispatch` library for planning, dispatch-state
ordering, failed-send policy, and reconciliation. This is still a local library:
there is no distributed queue, leader election, lease, or cross-process
ownership of a job.

#### 1. Why this increment

R1f exposed `PrepareDispatch`, R1g added a `Dispatch` RPC and a failure policy,
and R1e/R1g had a transport-side adapter. Each path repeated the same decisions:
which jobs are authorized, when `dispatched` is persisted, what a failed send
means, and how an uncertain job is resolved. Duplicated logic is exactly where
a blind retry or a missing authorization check would appear first.

R1h moves those decisions into one crate, `agent-dispatch`, and makes both
adapters call it.

#### 2. Shared coordinator

`agent-dispatch` provides:

```text
prepare(store, tenant)          -> Vec<DispatchPlan>
DispatchPlan::assignment(now)   -> agent.v1 JobAssignment
mark_dispatched(store, …)       -> persist before send
reconcile(store, …)             -> terminal, one-shot resolution
send_failure(store, …, policy)  -> DispatchOutcome, no retry
```

`DispatchPlan` contains the job fields plus bounded `GrantEnvelope` JSON and
the expiry and nonce from the signed grant. `assignment` refuses a plan whose
advertised fields disagree with the grant or whose expiry has passed. Signature
and nonce verification still happen in `agent-transport` and `agent-gate`.

`DispatchFailurePolicy` is defined once:

- `LeaveDispatched` — the job stays `dispatched` for an explicit decision;
- `MarkUnknownOutcome` — terminal `unknown_outcome` with reason
  `transport_send_failed`.

Neither variant requeues or retries. Pre-dispatch failures (no grant,
mismatched grant, expired grant, bad plan) do not change state.

#### 3. Two adapters, one coordinator

`agent-transport`:

- `dispatch_pending_authorized` calls `prepare`, then `mark_dispatched`, then
  `TransportService::assign` for each plan;
- `with_control_store_mut` gives the shared coordinator access to the durable
  store without exposing it globally;
- `reconcile_job`, `control_job`, and `reconciliations` delegate to the shared
  functions.

`agent-control-api`:

- `PrepareDispatch` uses the same `prepare`, so plans are identical to the
  transport's view;
- a new `Dispatch` RPC attaches an optional `TransportService`, marks dispatch
  through the shared coordinator, sends the assignment, and applies the same
  failure policy;
- without an attached transport, `Dispatch` fails with `FailedPrecondition`
  rather than silently pretending to deliver.

Both adapters still use the same durable `ControlStore` shape, but each process
owns its own store handle. There is no cross-process lock beyond the store's
exclusive file lock and no leader election.

#### 4. Tests

```text
agent-dispatch       2 tests
agent-control-api    8 tests (3 new: dispatch RPC paths)
Full workspace     195 passed, 0 failed
```

Coverage includes:

- one plan prepared from a persisted grant becomes a valid assignment;
- altering a plan after preparation is rejected;
- dispatch RPC with no connected session marks `dispatched` and, under
  `MarkUnknownOutcome`, terminates with `transport_send_failed`;
- explicit reconciliation after a failed RPC send is terminal;
- dispatch without an attached transport is rejected.

#### 5. Remaining risks

- A process still owns one store file. Two control-plane processes with two
  handles to different files can disagree; there is no shared queue.
- `Dispatch` uses a shared `TransportService` clone. It assumes the session ID
  names a connected agent; tenant/host/agent mismatch is checked after the
  dispatch record, so a wrong session leaves a job needing reconciliation.
- No delivery receipt from the agent is awaited. `Dispatched` means queued to
  the transport, not executed.
- `PrepareDispatch` and `Dispatch` can both prepare the same job if called
  concurrently in different processes; only the store's state transition
  prevents a double send within one store handle.
- No load, crash-injection, or multi-process test was run.

---

<a id="r2b-durable-certificates-crl"></a>

### 8. R2b — Durable Certificate Records and Revocation Enforcement

### R2b — Durable Certificate Records and Revocation Enforcement

**Status:** Implemented and tested on loopback. Certificate metadata is now
append-only and fsynced, revocation survives reopen, and the mTLS transport can
require every presented client certificate to be known, unrevoked, and inside
its validity window. CA private-key custody, ACME/EST, and certificate-to-agent
identity binding remain unimplemented.

#### 1. Durable metadata store

`agent-pki::CertificateStore` is one append-only JSON Lines file with an
exclusive advisory lock. It persists only:

```text
Issued(serial, tenant, host, agent, SAN, use, fingerprint, CA fingerprint,
       issued/expiry)
Revoked(serial, revoked_at, reason)
```

No private key, PEM, or certificate body is written. Replay validates schema
version, sequence, unique serials, and conflicting revocations; a torn tail is
truncated and a corrupt complete line fails closed. `sync_data` runs before an
in-memory projection changes.

`CertificateAuthority::with_store` replays records into the authority. `issue`
and `revoke` append first, then update memory. A rotated certificate revokes the
old serial as `superseded`, and that revocation is durable.

#### 2. Revocation / CRL enforcement

`CertificateAuthority::verify_der(presented_der, now_ms)`:

1. parses the presented DER certificate;
2. derives its serial and fingerprint;
3. requires an issued record from this CA with a matching fingerprint;
4. rejects a revoked serial with `pki_certificate_revoked`;
5. rejects a certificate outside its validity window with
   `pki_certificate_expired`.

This is the authoritative record check that a signed CRL represents for peers.
The existing `revocation_list` still generates a signed CRL from the same
record set for distribution; there is no CRL distribution point, OCSP responder,
or external peer-side enforcement in this increment.

`TransportService::with_certificate_authority(authority)` applies the check in
the gRPC `Open` method before a stream is created. A missing client certificate
is `Unauthenticated(client_certificate_required)`; a revoked one is
`Unauthenticated(pki_certificate_revoked)`. This is in addition to rustls chain
validation, not a replacement for it.

#### 3. What is still not implemented

- CA private-key custody (KMS/HSM, file permissions, rotation);
- loading a CA from PEM together with its durable store in one step;
- ACME/EST enrollment or renewal automation;
- binding the client certificate identity to the enrollment/session agent ID;
- CRL/OCSP consumption by external peers or the rustls verifier itself;
- a certificate renewal scheduler or expiry alerting;
- a UI for certificate inventory or revocation.

The TLS-1.3-only `tls13_server_config` helper still exists in `agent-pki`, but
the live `agent-transport` TLS configuration remains the Day 15 tonic/rustls
configuration. TLS-version pinning is not enforced end-to-end.

#### 4. Tests

```text
agent-pki         7 tests (2 new: durable reopen, verify DER)
agent-transport  15 tests (2 new: known and revoked certificate over mTLS)
Full workspace  199 passed, 0 failed
```

Coverage includes:

- issued and revoked records survive closing and reopening the store;
- a known DER certificate verifies; an unknown CA's certificate, an expired
  one, and a revoked one are rejected with stable codes;
- a CA-signed client certificate can open a session;
- a revoked client certificate is rejected at `Open` with
  `pki_certificate_revoked`.

R2c later bound the presented client certificate to the enrolled tenant, host,
and agent identity: a certificate issued for a different agent is denied at the
session boundary with `certificate_binding_mismatch`, and non-client certificate
use is denied at `Open`. The full workspace suite is **207 passed, 0 failed**
(transport 16).

#### 5. Remaining risks

- Revocation is enforced against the CA's local record set at the gRPC layer.
  If two control-plane processes use different stores, their views differ.
- A certificate revoked after a stream is open does not close that stream;
  reconnection is required for the new decision to apply.
- The store holds metadata only; losing it loses issuance history even if the
  CA key survives.
- No concurrency stress test or long-running store-growth measurement was run.

---

<a id="playbook-registry"></a>

### 9. Playbook Registry

### Playbook Registry

**Status:** Implemented and tested as a Rust library (`agent-playbook`) and
wired into `agent-control-plane::submit` when a registry is configured. The
control API does not yet construct a control plane with a registry, and the
grant binds only the numeric `playbook_version`, not the playbook content hash.

#### 1. Contract

A playbook is a predefined operational procedure, not an AI-authored command:

```text
playbook_id, version, description, supported_os,
required_capabilities, operation_id, operation_version,
risk_class (R0..R4), approval_required,
timeout_ms, max_output_bytes, idempotent,
verification_steps, recovery_procedure, parameter_hash
```

`PublishedPlaybook` adds the schema version, the SHA-256 content hash, the
publisher key ID, and the Ed25519 signature over the content-hash bytes.

#### 2. Properties

- **Immutable versions.** Republishing `(playbook_id, version)` is accepted only
  when content hash and signature are byte-identical. Any change returns
  `playbook_immutable_version` and requires a new version.
- **Signed content.** The registry trusts explicit publisher keys. An unknown
  publisher is rejected, and a signature is verified over the content hash, so
  a signature cannot be moved to different content.
- **Registered operations only.** `operation_id` must parse in
  `agent-protocol`, and `operation_version` must equal its registered version.
  An AI cannot invent an operation.
- **Risk rules.** R3/R4 require `approval_required = true`; R0 cannot require
  approval. Timeout is capped at 5 minutes and output at 64 KiB.
- **Bounded selection.** `select` checks the exact canonical parameter hash and
  requires the session's granted capabilities to cover the playbook. It returns
  a `PlaybookSelection` with risk, approval requirement, content hash, timeout,
  and output bound.

No playbook contains a shell command, an executable body, or an LLM prompt.

#### 3. Tests

```text
agent-playbook   5 tests
```

Covered: signed publish and selection; immutable-version idempotency and
conflict; tampered content, bad signature, and untrusted publisher; unknown
operation, wrong operation version, approval/risk mismatch, zero timeout;
parameter-hash and capability mismatch; unknown version.

#### 4. Control-plane integration

`ControlPlane::with_playbook_registry` enables an exact check before a grant is
issued: the operation, operation version, playbook version, and parameter hash
must resolve to exactly one published playbook. Ambiguity is an error. If the
playbook declares `approval_required`, submission without an approval is
rejected even when the policy set would allow it. A test proves an unpublished
playbook version is rejected and leaves no job behind.

#### 5. Not implemented

- Constructing the control API or transport with a playbook registry.
- Binding the playbook content hash into the signed grant.
- A durable playbook table or signed distribution mechanism.
- Playbook content addressed by the grant itself (the grant binds only the
  numeric `playbook_version`).
- Integration with the Java operations service or MCP gateway.
- An operator UI for publishing or retiring playbooks.

The publisher signing key is supplied in-process for tests; production key
custody is not implemented.

---

<a id="operator-workflow"></a>

### 10. Operator Reconciliation Workflow

### Operator Reconciliation Workflow

**Status:** Implemented and tested as a local CLI over the versioned control
API. It is not a deployed operator console, has no role-based access control of
its own, and does not mint approvals or retry uncertain work.

`apps/ops-console` supports four commands:

```text
pending     --tenant T                    list created jobs
plan        --tenant T                    list dispatch plans with grant envelopes
job         --tenant T --job J             read one durable job state
reconcile   --tenant T --job J --resolution R --reason S --now N
```

The bearer token comes from `CONTROL_API_TOKEN`, never from a flag or tool
argument. TLS material (`--ca --cert --key`) is optional for loopback use and
should always be supplied in a deployment. Every response is redacted before
display.

Allowed resolutions are `confirmed_delivered`, `unknown_outcome`, and
`cancelled`. There is no requeue command. A job that is not yet `dispatched`
cannot be reconciled; the API returns an error and the console exits non-zero.

Tests cover bounded argument parsing, pending/plan/job inspection, rejection of
premature reconciliation, and a successful uncertain-send resolution after a
failed dispatch. Full workspace suite: **210 passed, 0 failed**.

Remaining: operator authentication/roles, an audit sink, a web UI, and a host
outcome probe that could suggest a resolution instead of requiring an operator
to choose one.

---

<a id="java-operations-rest-facade"></a>

### 11. Java Control-Plane REST Facade

### Java Control-Plane REST Facade

**Status:** Implemented and tested as a local JDK `HttpServer` service with an
in-memory repository by default and an optional MySQL-backed repository. It is
not connected to the Rust agent transport and does not derive identity from
production authentication. It pins the versioned REST contract, deterministic
policy decisions, human-approval boundaries, and a transactional job/outbox
write.

#### 1. Service boundaries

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

#### 2. Deterministic policy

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

#### 3. Approval and grant boundaries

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

#### 4. MySQL-backed adapter

`V3__create_operations.sql` defines normalized tables for operation
definitions, jobs, approvals, tenant-scoped audit events, and a transactional
outbox, with a unique intent constraint per tenant. `JdbcOperationsRepository`
uses HikariCP and runs every mutation in one transaction:

- creating a job inserts the job row and its audit events; an immediately
  `AUTHORIZED` job also inserts its `job.authorized` outbox row in the same
  transaction, while an `AWAITING_APPROVAL` job publishes only after the
  decision;
- an approval decision inserts the approval, updates the job, and upserts the
  authorization outbox row together;
- a rollback leaves no partial job, approval, audit, or outbox row.

This is one MySQL transaction. It is not a distributed transaction across
Kafka, gRPC, or a remote host.

`OpsApp` selects the JDBC repository when `OPS_DB_URL` is set (with
`OPS_DB_USER`/`OPS_DB_PASSWORD`) and otherwise uses the in-memory repository.

#### 5. Outbox relay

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
atomic.

`OpsApp` starts the relay only when `OPS_OUTBOX_ENABLED=1` and
`OPS_KAFKA_BOOTSTRAP` are set; the default local facade remains broker-free.
The relay runs one bounded `relayOnce` batch per second on a daemon scheduler.

The `job.authorized` row is schema-versioned and carries the exact intent the
execution plane needs:

```json
{
  "schema_version": 1,
  "event_type": "job.authorized",
  "tenant_id": "tenant-a",
  "job_id": "job-...",
  "state": "AUTHORIZED",
  "grant_id": "grant-...",
  "operation_id": "service.restart",
  "operation_version": 1,
  "parameter_hash": "<sha256 of canonical arguments>",
  "playbook_version": 3,
  "arguments": {"unit": "capstone-demo.service"}
}
```

`service.restart` arguments are exactly `{"unit": "<bounded unit>"}`. The hash
is SHA-256 over compact JSON after recursive object-key sorting; floating point
and control characters are rejected so the Java and Rust implementations agree
byte for byte. A read-only operation carries `arguments: {}`.

The Rust execution plane consumes this topic when `JOBS_REQUESTED_ENABLED=1`.
It re-validates every field, re-hashes the arguments, rejects a conflicting
intent for an existing job, skips other-tenant and read-only events, applies
local policy and signs its own grant before the normal dispatch loop runs.
Offsets commit only after a successful local ingest; an invalid record is
logged and committed, while a store or authorization failure stops `serve` before the offset is committed. The Java approval is
the human gate; the Rust grant is the execution-plane gate, and neither
fabricates the other.

#### 6. Outbox consumer

`OutboxProcessor` handles one message with a bounded retry policy (1–5
attempts, 0–5 s backoff) and a process-local dedupe cache keyed by the stable
outbox id. A permanent failure is dead-lettered; if the dead-letter publish
fails the record is not acknowledged. `OutboxConsumer` polls one bounded batch,
processes it, and commits offsets only after each record is handled or
dead-lettered. It seeks back and stops on a delivery failure.

The guarantee is at-least-once: the dedupe cache does not survive a restart, so
a duplicate is possible after a crash. There is no transactional
consume-process-produce and no exactly-once claim.

#### 7. Tests

```bash
mvn -q test
```

Full Java reactor: **313 tests, 0 failures, 0 errors** (26 opt-in/skipped by
default: historical ingestion integration tests, MySQL/JDBC tests, and Kafka
tests). The operations service contributes the canonical-hash, payload,
job-submission and approval tests. With local MySQL 8.0.40 and Kafka 3.9.0
containers and the opt-in flags set:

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

#### 8. Remaining work

- Derive tenant and operator identity from authenticated credentials.
- Replace opaque grant references with signed grants from a protected authority.
- Wire the facade to the Rust control API/gRPC transport and MCP gateway.
- Add pagination, rate limits, request schemas, and error-code documentation.
- Add an outbox relay scheduling test and a combined relay-to-Kafka-to-Rust
  integration test when a broker-backed environment is available.

---

<a id="threat-model"></a>

### 12. Threat Model

### Threat Model

**Scope:** the Rust remote-operations track, the AI investigation workflow, the
Java operations facade, and their local integration. The ingestion/lakehouse
path is covered by its own historical docs.

**Status:** This is a living design document. Controls marked *implemented* are
covered by tests in this repository. Controls marked *missing* are not claimed.

#### 1. Trust boundaries

```text
operator / approver            untrusted input, authenticated at the API
    |
control API (bearer + mTLS)    trusted after authentication
    |
policy + signed grant         trusted only when signature and binding verify
    |
unprivileged agent            untrusted by the helper
    |
privileged helper             independent verifier, no network, local allowlist
    |
managed host                  untrusted output; treated as evidence, never instructions
```

The AI service is never an approval authority and never holds a signing key.
The MCP gateway is an allowlisted adapter, not an executor.

#### 2. Threats and controls

| Threat | Controls implemented | Residual risk / missing |
|---|---|---|
| Unauthorized enrollment | Single-use hashed tokens, binding checks, expiry, durable consume-only-on-success | No production identity provider; token delivery is operator responsibility |
| Agent impersonation | mTLS client certificate, CA record verification at gRPC Open, certificate-to-enrolled-tenant/host/agent binding | Certificate theft is not detected; no OCSP/CRL distribution to peers |
| Cross-tenant access | Tenant-scoped store keys, bearer token bound to one tenant, per-RPC body/tenant comparison, tenant-scoped audit queries | One local file holds all tenants; no database row-level isolation |
| Replayed grants | Single-use nonce cache, short TTL, exact binding, replay tests | Cache is per-process; a restart forgets seen nonces until the grant expires |
| Modified parameters | Canonical parameter hash verified before execution; grant binds the hash | Canonicalisation is v1 JSON-object only |
| Forged grant | Ed25519 signature over canonical binding, trusted key ID | Signing key custody is in-process; no KMS/HSM or rotation |
| Approval bypass | Separate approval port, separation of duties, exact digest, policy effect, AI has no approval tool | Approver identity in the Java facade comes from a header in local mode |
| AI-generated command injection | Typed operation registry, diagnostics allowlist, no shell/SQL/path tool, playbook registry | The CLI does not yet consume assignments through the gate |
| Prompt injection in diagnostics | Tool output marked untrusted, instruction-like lines filtered, evidence typed, no tool output can become policy or approval | Best-effort text filtering, not a complete classifier |
| Secret leakage into prompts/traces | Redaction in the execution core, MCP results, workflow traces, and telemetry; audit summaries omit args/output | Best-effort pattern redaction; novel formats can pass |
| Privilege escalation via agent | Agent runs unprivileged (`ops-agent`), `NoNewPrivileges`, systemd sandbox template, helper is the only elevated path | The real root helper is not implemented or verified |
| Helper as a root shell | Typed bounded protocol, peer UID check, independent grant verification, local allowlist, no network | Backend is an in-process mock; no seccomp/landlock profile is active |
| Replayed / duplicated jobs | Durable dispatch before send, no blind retry, `unknown_outcome`, idempotent intent digest, explicit reconciliation | At-least-once outbox can duplicate a Kafka message; consumer dedupe is not implemented |
| Audit modification | Append-only fsynced logs for control, journal, PKI metadata, helper audit, telemetry | No tamper-evident hash chain or external anchoring |
| Unbounded resource use | Bounded queues, channels, message sizes, output limits, timeouts, registry caps | No production load test or memory measurement |
| Compromised agent | Helper independently verifies grants and parameters; control plane records every dispatch | A compromised agent can still send results it fabricates; result verification is procedural, not cryptographic |

#### 3. Explicit non-claims

- No claim of exactly-once delivery across MySQL, Kafka, gRPC, and a remote
  host. Each boundary documents at-least-once or at-most-once behaviour.
- No claim that a successful command resolved an incident. Verification is
  separate evidence.
- No claim that the AI's diagnosis is correct.
- No claim of production privilege separation: the root helper, CRL
  enforcement, KMS custody, and a deployed control plane are not implemented.
- No claim of production authentication: bearer tokens and headers are local
  slices.

#### 4. Attack surface inventory

- HTTP: ingestion API, operations REST facade, AI analyst endpoints.
- gRPC: agent transport (mTLS), control API (bearer + optional mTLS).
- Kafka: ingestion and outbox topics.
- Unix socket: helper protocol.
- Files: control store, journal, PKI metadata, helper audit, telemetry export.
- External: hosted LLM and Qdrant (not exercised offline).

#### 5. Security test coverage

Implemented tests include: revoked/expired/unknown certificates, wrong
certificate-to-agent binding, replayed grants and session tokens, tampered
grants, parameter mismatch, self-approval, policy denial, uncertain sends not
retried, outbox at-least-once replay, prompt-injection filtering, tenant
mismatch, and redaction of secrets in results, traces, telemetry, and helper
audit records.

## Part II — Data Plane

What moves and stores events: bounded ingestion, MySQL persistence, Redis admission limits, Kafka producer and consumer paths, Flink detection, the Iceberg lakehouse, and the event/database schemas.

---

<a id="day-02-ingestion"></a>

### 13. Day 2 Architecture: Bounded HTTP Ingestion

### Day 2 Architecture: Bounded HTTP Ingestion

**Status:** implemented and verified on 2026-11-16.
**Runtime:** Java 21.0.12.1, Maven 3.10.0, four-core Linux host.
**Scope:** one process, in-memory queue, no durable store and no external infrastructure.

> Historical Day 2 design. Day 3 adds worker-side MySQL persistence and a Redis admission limiter; the bounded HTTP/queue behavior below remains authoritative. When the service runs with persistence enabled, admission now also writes the event to MySQL before `202` (idempotent by event id); without a durable store, `202` remains queue-only. A failed durable write returns `503` with `Retry-After: 1`.

#### 1. Goal and non-goal

The goal is a correct, understandable ingestion boundary that can say no:

- validate an event,
- admit it only if there is bounded queue space,
- process it with a capped number of workers,
- expose enough counters to see overload and drain behavior,
- stop without an unbounded wait.

It is **not** a durable event pipeline. A `202` means only that the event was placed in the process-local queue. A crash loses it. Kafka and durable delivery are future increments.

#### 2. Component map

```text
                         one JVM process
+-------------------------------------------------------------------+
| IngestionRuntime                                                  |
|                                                                   |
|  +-------------------+       +-------------------------------+    |
|  | JDK HttpServer    |       | JVM shutdown hook            |    |
|  | virtual-thread    |       | (SIGTERM/SIGINT)             |    |
|  | executor          |       +---------------+--------------+    |
|  +---------+---------+                       |                   |
|            |                                 |                   |
|            v                                 v                   |
|  +-------------------+              +---------------------+      |
|  | HttpApi           |              | IngestionLifecycle  |      |
|  | - routing         |              | fair RW lock        |      |
|  | - status mapping  |              | RUNNING/STOPPING/.. |      |
|  | - health          |              +----------+----------+      |
|  +---------+---------+                         |                 |
|            |                                   |                 |
|            v                                   v                 |
|  +-------------------+              +---------------------+      |
|  | BoundedBodyReader |              | EventAdmissionSvc   |      |
|  | byte ceiling      |              | read lock + offer   |      |
|  +---------+---------+              +----------+----------+      |
|            |                                   |                 |
|            v                                   v                 |
|  +-------------------+              +---------------------+      |
|  | Jackson readTree  |              | BoundedEventQueue   |      |
|  | EventValidator    |              | ArrayBlockingQueue  |      |
|  | EventPayload      |              | counters            |      |
|  +---------+---------+              +----------+----------+      |
|            |                                   |                 |
|            +----------- validated event -----> |                 |
|                                                v                 |
|                                     +---------------------+      |
|                                     | fixed worker pool   |      |
|                                     | platform threads    |      |
|                                     +---------------------+      |
+-------------------------------------------------------------------+
```

There are two deliberately separate concurrency domains:

- **HTTP concurrency:** one virtual thread per request task, because handlers mostly wait on I/O/JSON work.
- **Processing concurrency:** a fixed platform-thread pool, because processing is the resource that must be bounded.

#### 3. Request path

For `POST /events`:

1. **Route and method.** Only `POST` is accepted. A wrong method gets `405` with `Allow`.
2. **Media type.** The first media-type token must be `application/json`; parameters such as `charset=UTF-8` are allowed.
3. **Content encoding.** Only absent, blank, or `identity` is accepted. Other encodings get `415`.
4. **Body read.** `BoundedBodyReader` checks a declared `Content-Length` if present, then counts every byte actually read. Crossing the ceiling throws `PayloadTooLargeException`, including for chunked requests. The reader never trusts the declared length as proof of the body size.
5. **JSON parse.** `ObjectMapper.readTree` parses into a tree. Syntax errors and an empty body become `400`.
6. **Validation.** `EventValidator` checks exact field names, types, scalar lengths, timestamp syntax, payload size, and payload depth. Field/schema errors become `422`; unparseable timestamp syntax becomes `400`.
7. **Event construction.** `treeToValue` constructs `EventPayload`. The record deep-copies its `JsonNode` payload on construction and on access.
8. **Admission.** `EventAdmissionService` takes the lifecycle read lock, verifies `RUNNING`, and calls the non-blocking queue `offer` before releasing the lock.
9. **Response.**
   - accepted: `202` `{"eventId":"...","status":"QUEUED"}`;
   - queue full: `503` with `Retry-After: 1`;
   - stopping: `503` with `Retry-After: 5`.

`GET /healthz` returns a counter snapshot and `200` while running, or `503` while stopping. Unknown paths get `404`; wrong methods get `405`. Errors are RFC 7807 `application/problem+json`.

#### 4. HTTP status contract

| Status | Trigger | Important nuance |
|---|---|---|
| `202` | Valid event offered to the queue | Queued; persisted first when durable admission is configured. Not processed yet |
| `400` | Malformed JSON, empty body, invalid Content-Length, invalid timestamp syntax | Syntax/parse class of failure |
| `404` | Unknown path | Problem body |
| `405` | Wrong method on `/events` or `/healthz` | `Allow` header set |
| `413` | Body ceiling crossed, declared or actually read | Includes chunked requests |
| `415` | Unsupported Content-Type or Content-Encoding | Rejected before body consumption |
| `422` | Field/schema validation failure | `errors[]` lists field and message |
| `500` | Unexpected internal failure | Generic detail; stack trace only in logs |
| `503` | Queue full, durability unconfirmed, limiter unavailable, or stopping | `Retry-After: 1` (5 while stopping) |

Why not use `201 Created`? Nothing is created durably. Why not `200`? The work is not complete; only admission happened. `202` is the most honest status for “accepted for later processing,” with the boundary documented.

#### 5. Validation and limits

Accepted fields exactly:

```json
{
  "eventId": "evt-101",
  "eventType": "payment.failed",
  "timestamp": "2026-11-16T12:00:00Z",
  "source": "checkout-api",
  "payload": {"amount": 42, "currency": "USD"}
}
```

Rules:

- All five fields are required.
- Unknown fields are rejected.
- `eventId`, `eventType`, and `source` are non-blank strings up to 128 characters.
- `timestamp` must parse as an ISO-8601 `Instant`.
- `payload` can be any JSON value except JSON null.
- Payload is bounded by both serialized bytes and nesting depth.
- Duplicate JSON keys are not detected; Jackson's last value wins.
- There is no deduplication by `eventId`; two requests with the same ID are two events.

Payload size is measured after Jackson serialization. That is intentional: the service bounds the value it will later hand to a processor, not just the raw request whitespace. The cost is that size is representation-dependent; the docs and error message say “after serialization.”

The Jackson parser also has a maximum nesting depth of 100. A payload deeper than the configured validation depth (default 32) but under the parser limit becomes `422`; something deeper than the parser limit fails during parsing and becomes `400`.

#### 6. Immutability and defensive copying

`EventPayload` is a Java record. Records are **shallowly** immutable:

- the record's fields are final and cannot be reassigned;
- but `JsonNode` is an interface, and `ObjectNode`/`ArrayNode` are mutable;
- storing a caller's `ObjectNode` directly would let any holder mutate the event's payload later.

The record therefore does two copies:

```java
payload = payload.deepCopy();          // ingest boundary

@Override
public JsonNode payload() {
    return payload.deepCopy();         // access boundary
}
```

`timestamp` is an immutable `Instant`; strings are immutable; the defensive copy covers the only mutable reference. `toString` renders payload type/ID metadata but never payload values, because payloads may contain sensitive business data.

#### 7. Bounded queue and counters

The queue is an `ArrayBlockingQueue` with a fixed capacity. Admission uses `offer` (non-blocking), not `put`.

```text
offer -> accepted? -> size++
          |
          +---- rejected? -> queue-full count++ -> HTTP 503
```

Metrics:

- `offeredCount`: admissions that reached the queue.
- `acceptedCount`: successful offers.
- `rejectedCount`: failed offers because the queue was full.
- `processedCount`: processor returned normally.
- `failedCount`: processor threw or was interrupted while processing an event.
- `shutdownRejectedCount`: admission attempts rejected because the state was not `RUNNING`.
- `queueSize` / `capacity`: current occupancy and bound.

The admission counters are updated while holding a metrics monitor, and snapshots read them under the same monitor. This preserves this invariant for every snapshot:

```text
offeredCount == acceptedCount + rejectedCount
```

`processedCount`, `failedCount`, and `shutdownRejectedCount` are monotonic `LongAdder` counters. The snapshot is a point-in-time view; it is not a transactional snapshot of worker progress.

#### 8. Admission/shutdown race

A naïve `AtomicBoolean running` check followed by `offer` has a lost-admission race:

```text
thread A: check running == true
thread B: set running = false
thread A: offer(...)              // accepted after shutdown began
```

Day 2 closes that race with a fair `ReentrantReadWriteLock`:

```text
admission:
  readLock.lock()
  if state != RUNNING -> reject
  else offer()
  readLock.unlock()

shutdown:
  writeLock.lock()                  // waits for all in-flight offers
  state = STOPPING
  writeLock.unlock()
```

Properties:

- An admission that already observed `RUNNING` completes its non-blocking offer before the state can become `STOPPING`.
- Once the write lock publishes `STOPPING`, no new admission can observe `RUNNING`.
- The fair lock prevents a continuous stream of readers from starving the shutdown writer.
- The critical section contains only the state check and `ArrayBlockingQueue.offer`, not JSON parsing or processing.

The `EventAdmissionServiceTest` in-flight test blocks inside `offer`, starts shutdown, releases the offer, and verifies that the admission was still accepted, shutdown then completed, and a subsequent admission returned `STOPPING`.

#### 9. Shutdown sequence and bounds

`IngestionRuntime.shutdown()` is idempotent and uses one shutdown hook for SIGTERM/SIGINT. The order is:

1. Transition `RUNNING -> STOPPING`.
2. Stop the HTTP listener with `HttpServer.stop(httpGraceSeconds)`. The listener closes; in-flight exchanges get a bounded grace period.
3. Shut down the virtual-thread HTTP executor; wait up to 2 seconds, then force it.
4. Tell workers to drain; they exit only when the queue is empty.
5. Wait up to `drainTimeoutMs` for the worker executor to terminate.
6. If the deadline expires, `shutdownNow` the workers for up to 2 more seconds.
7. Publish `TERMINATED` if the drain succeeded, otherwise `FORCED_STOP`.
8. Release the main latch and remove the shutdown hook when appropriate.

With defaults, the worst-case bound is approximately:

```text
10 s HTTP grace
+ 2 s HTTP executor cleanup
+ 8 s worker drain
+ 2 s forced worker cleanup
= 22 s (approximate upper bound)
```

Actual shutdown is usually much faster. The JAR smoke test with two events, each simulating 2 seconds of work, measured 3,953 ms from SIGTERM to process exit and logged `state=TERMINATED`.

`FORCED_STOP` is not silently treated as success. The runtime logs `remainingEvents`, `processed`, and `failed`; the queue size remains observable if the process is still alive for diagnostics.

Two important bounds remain:

- A processor that ignores interruption can keep a non-daemon worker thread alive. The runtime stops waiting after the deadline and publishes `FORCED_STOP`, but Java cannot safely kill an arbitrary stuck thread. Processors must be cooperative: honor interrupts and avoid unbounded blocking.
- A hard `SIGKILL` cannot run the shutdown hook at all. `SIGTERM`/`SIGINT` are the supported graceful paths.

Once `HttpServer.stop` closes the listener, a brand-new connection may be refused rather than receive a `503`. The `503` stopping response is verified while the lifecycle is `STOPPING` and the listener is still up; the integration test calls `beginShutdown()` without stopping the server first.

#### 10. HTTP server and virtual threads

The HTTP edge is the JDK's built-in `HttpServer`:

- one context for `/`,
- a virtual-thread-per-task executor:
  `Executors.newVirtualThreadPerTaskExecutor()`,
- HTTP/1.1 only.

This choice keeps the stack small and makes the thread model visible. It is not a production edge: no TLS, no HTTP/2, no sophisticated connection management, and limited observability. The future adapter boundary is `HttpApi`, not the rest of the service.

The integration test starts the runtime with `INGESTION_DEBUG_HEADERS=true` and checks:

```text
X-Request-Thread-Virtual: true
```

on both `/healthz` and a successful `POST /events`. That verifies at runtime that the handler is executing on a virtual thread, not merely that the executor was configured.

#### 11. Failure handling

- **Malformed input** is rejected before admission; it cannot consume a queue slot.
- **Queue full** is a normal overload outcome, not an exception; it returns `503` with `Retry-After`.
- **Stopping** is also a normal `503`; the request is not queued.
- **Processor failure** increments `failedCount`, logs metadata, and the worker continues with the next event. There is no in-memory retry loop.
- **Worker interrupt during drain** counts the in-flight event as failed and exits.
- **Unexpected HTTP failure** logs the stack trace and returns a generic `500` if headers have not already been sent.
- **Client disconnect/read failure** closes the exchange; the body reader does not treat `Content-Length` as authoritative.

There is no retry, dead-letter queue, or durable queue yet. A failed event is observable in counters/logs but is gone.

#### 12. Test strategy

The tests avoid “sleep and hope” where possible:

- Unit tests cover record invariants, validation, config parsing, queue counter invariants, and admission results.
- A concurrent-offer test runs 500 offers against a capacity-100 queue and checks `offered = accepted + rejected` and `size = accepted`.
- An in-flight admission test uses a blocking offer test double to force the shutdown/read-lock ordering.
- Worker tests use latches and a slow processor; no timing-only assumption is used to prove queue-full or forced-drain behavior.
- HTTP integration tests use real sockets and the real server:
  - 202/202/503 queue-full sequence,
  - stopping 503 and health 503,
  - declared oversized body 413,
  - chunked oversized body 413,
  - 415 content type/encoding,
  - 422 field errors,
  - 400 malformed JSON/timestamp/empty body,
  - 405/404,
  - virtual-thread debug header.
- Runtime tests verify normal drain (`TERMINATED`) and forced drain (`FORCED_STOP`, remaining events, interrupted in-flight event).

#### 13. Actual verification evidence

On 2026-11-16:

| Check | Result |
|---|---|
| `mvn clean verify` | 51 tests, 0 failures, 0 errors, `BUILD SUCCESS` |
| JAR smoke: valid/malformed/invalid/oversized/unsupported | 202 / 400 / 422 / 413 / 415 |
| JAR smoke: second admission / full queue | 202 / 503 with `Retry-After: 1` |
| JAR startup to first `/healthz` | 880 ms (50 ms polling cadence) |
| JAR RSS after readiness | 82,536 KiB |
| SIGTERM -> process exit | 3,953 ms, final state `TERMINATED` |
| Benchmark (median) | platform 1,070.7 ms / 18,679 tasks/s; virtual 85.8 ms / 233,002 tasks/s |

The benchmark is a sleep-based microbenchmark, not a service load test.

#### 14. Evolution boundary

The next durable design should preserve these interfaces:

- `EventQueue` remains the admission/consumption abstraction.
- `EventProcessor` remains the processing replacement point.
- `IngestionLifecycle` remains the admission gate.
- `HttpApi` remains a replaceable HTTP adapter.

Kafka should not be bolted into `HttpApi`. The transport adapter must define retry/idempotency/partition semantics and change the meaning of `202` only when delivery is actually durable.

#### 15. Deliberate limitations

- In-memory only; process crash loses queued events.
- No deduplication by event ID.
- No per-client rate limit or fairness.
- No authentication/TLS.
- No Prometheus/tracing/request IDs; `/healthz` exposes JSON counters and a fixed-bucket request-latency histogram only.
- No schema version negotiation.
- Logging every processed event at INFO is a demo choice and is noisy at scale.
- The JDK HTTP server is not a hardened production edge.
- The shutdown hook uses JVM process termination semantics; a hard kill (`SIGKILL`) cannot drain.

#### 16. Request metrics increment (2026-11-21)

The HTTP request executor is now exactly
`Executors.newVirtualThreadPerTaskExecutor()`. The worker pool, queue capacity,
admission boundary, response contract, and stop-before-executor-shutdown order
are unchanged. Virtual threads change the cost of waiting handlers, not the
queue or processing capacity.

`MetricsCollector` is scoped to `/events` handlers:

- `requestsReceived` counts every event handler attempt, including wrong-method
  and invalid requests.
- `requestsAdmitted` increments only after the bounded queue's non-blocking
  offer returns accepted.
- `requestsRejected` counts non-admitted event attempts and records exactly one
  named reason.
- `bytesRead` counts actual request-body bytes; headers are not counted, and a
  declared oversized body rejected before reading counts zero.
- `inFlightRequests` is an `AtomicInteger` gauge incremented at handler start
  and decremented in `finally` after exchange close.
- `requestLatency` records one observation per completed event handler. Units
  are microseconds; the first finite bucket is `<=100` and the last finite
  bucket is `<=10,000,000`, with an overflow bucket. Quantiles are
  bucket-resolution estimates.

`LongAdder` is used for counters and histogram buckets. A concurrent snapshot is
not one atomic multi-counter read, so rejection breakdowns and histogram counts
can be briefly inconsistent. It is not used as an in-flight balance or a
precise percentile calculation.

`/healthz` embeds the snapshot as `requestMetrics`. Health and unknown-path
requests are excluded so the health request does not change its own response.

The new tests cover empty and boundary histogram states, known quantiles,
overflow, rejection classification, bytes, balanced in-flight counts, queue-full
non-admission, and 32 concurrent HTTP requests. `mvn clean verify` on
2026-11-21 ran 66 tests with zero failures, errors, or skips. A current-JAR
smoke with queue capacity 1 returned `202/202/503`, `400`, `422`, `413`, and
`415`; health reported 7 received, 2 admitted, 5 rejected, and zero in-flight.
A bounded manual run of 300 measured requests at concurrency 16 returned 300
`202` responses; it is documented in [the benchmark README](../tools/http-ingestion-benchmark/README.md)
and is not a saturation claim.

---

<a id="day-03-persistence-rate-limit"></a>

### 14. Day 3 Architecture: MySQL Persistence and Redis Admission Limits

### Day 3 Architecture: MySQL Persistence and Redis Admission Limits

> **Historical Day 3 record.** Day 4 supersedes the incident transition section
> with epoch fencing, a transactional audit row, and a Resilience4j write
> breaker. See [day-04-resilience-epoch-fencing.md](#day-04-resilience-epoch-fencing).

**Status:** implemented and verified on 2026-11-24 against MySQL 8.0.40 and Redis 7.4.2.
**Scope:** the smallest persistent-state and admission-limiting increment on top of the Day 2 bounded ingestion service.

#### 1. Boundary and request flow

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

#### 2. MySQL schema

Flyway resource:
`services/ingestion-service/src/main/resources/db/migration/V1__create_events_and_incidents.sql`.

The application runs Flyway migration before opening the HTTP listener.
`Database.connect` creates the Hikari pool, applies the migration, reads MySQL
version for the startup log, and returns the owned repositories. A migration or
pool-start failure aborts startup.

##### `events`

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

##### `incidents`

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

##### Timestamp policy

Timestamps are `DATETIME(6)` values written as UTC. The local MySQL container
uses `--default-time-zone=+00:00`; the JDBC URL uses `connectionTimeZone=UTC`;
`ingested_at`, `created_at`, and `updated_at` use `UTC_TIMESTAMP(6)`.

#### 3. HikariCP pool and transaction boundaries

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

#### 4. Event idempotency and bounded retry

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

#### 5. Incident optimistic locking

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

#### 6. Redis Lua sliding window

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

##### Failure policy

- Default: `INGESTION_RATE_LIMIT_FAIL_OPEN=false`. Connection, timeout, script,
  or unexpected Redis errors produce `UNAVAILABLE` and HTTP `503` with
  `Retry-After: 1`; the event is not queued.
- Optional fail-open: `INGESTION_RATE_LIMIT_FAIL_OPEN=true` allows the request,
  logs a warning, and increments `rateLimiterDegraded`. It is never silent.
- Disabled: `INGESTION_RATE_LIMIT_ENABLED=false` explicitly uses
  `NoopRateLimiter`; that is a configuration choice, not a Redis fallback.

The `/healthz` response is process/queue health, not a MySQL/Redis readiness
probe. A Redis outage is visible through request outcomes and degraded metrics.

#### 7. Shutdown and resource ownership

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

#### 8. Observability and privacy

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

#### 9. Explicit limitations

- Queue admission is still volatile; MySQL does not make `202` durable.
- No outbox, Kafka, durable retry queue, dead-letter queue, or replay.
- No cross-system atomicity between Redis and MySQL.
- Redis is disposable and has no HA; MySQL is a single local container.
- `source` is client-controlled and not an authenticated tenant.
- No public incident route, incident-event relationship, or audit table.
- No sustained load, crash recovery, failover, or exactly-once test.
- The local Compose limits are not production sizing.

---

<a id="day-04-resilience-epoch-fencing"></a>

### 15. Day 4 Architecture: Epoch Fencing and a Resilience4j Incident Write Breaker

### Day 4 Architecture: Epoch Fencing and a Resilience4j Incident Write Breaker

**Status:** implemented and verified on 2026-11-27 against MySQL 8.0.40.
**Scope:** database-enforced stale-owner protection for the internal incident write path, plus a Resilience4j circuit breaker around that path.

#### 1. Boundary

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

#### 2. Epoch and version are different mechanisms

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

#### 3. Migration and schema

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

#### 4. Epoch registration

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

#### 5. Protected update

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

#### 6. Transaction and rollback guarantees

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

#### 7. Resilience4j placement and configuration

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

##### State behavior

- **CLOSED:** calls run normally; outcomes and slow-call durations are recorded.
- **OPEN:** `CircuitBreaker` rejects immediately; `ResilientIncidentWriter`
  throws `IncidentCircuitOpenException`; the JDBC operation is not invoked.
- **HALF_OPEN:** after the wait, at most three trial calls are permitted.
  Successful trials close the breaker; failed trials reopen it. No fallback
  claims success while the database is unavailable.

The breaker is process-local. It does not coordinate across JVMs and is not a
substitute for a database health check or a distributed lease.

#### 8. Failure classification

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

#### 9. Health and observability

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

#### 10. Verification

Commands and actual results are recorded in
[docs/project-status.md](project-status.md). The focused evidence is:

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

#### 11. Explicit limitations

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

---

<a id="day-05-kafka-producer"></a>

### 16. Day 5 — Kafka Producer Boundary

### Day 5 — Kafka Producer Boundary

#### Scope

Day 5 adds one long-lived Kafka producer to the existing Java 21 ingestion
service and publishes validated events to `events.raw.v1`. It does not change
the HTTP API and does not make queue admission durable.

The increment is deliberately small:

- one shared `KafkaProducer<String, String>` per service process;
- an asynchronous publish method with an explicit success/failure future;
- worker-side acknowledgement waiting and failure accounting;
- a bounded close path owned by the existing lifecycle;
- a local single-node KRaft broker for verification.

It is not a Kafka consumer, outbox, transaction coordinator, HA deployment, or
exactly-once DB+Kafka design.

#### Data flow and acknowledgement boundary

```text
HTTP request
  -> validation and rate limiting
  -> bounded in-memory queue
  -> HTTP 202 {"status":"QUEUED"}

worker
  -> MySQL insert (when persistence is enabled)
  -> Kafka publish with key = event.source
  -> wait for broker acknowledgement or failure
  -> queue.recordProcessed() or queue.recordFailed()
```

`202` is returned as soon as the event is offered to the bounded queue. It does
not wait for the MySQL commit or the Kafka acknowledgement. A process crash can
still lose an accepted-but-unprocessed event.

When persistence is enabled, the worker writes MySQL first and then publishes to
Kafka. These operations are not atomic. A successful MySQL insert followed by a
Kafka failure is counted as a failed worker operation even though the row exists.
A database failure prevents the Kafka publish. There is no outbox and no durable
retry queue, so the failure windows are:

- crash after queue admission, before MySQL: event lost from both systems;
- crash after MySQL commit, before Kafka acknowledgement: row exists, record may
  be absent;
- Kafka retry after an ambiguous producer outcome: Kafka idempotence covers its
  supported producer retry path, not arbitrary duplicate business events;
- process restart: the process-local queue and producer session are lost.

#### Producer configuration

`KafkaProducerWrapper` builds the producer from `KafkaConfig` and applies these
fixed settings:

| Setting | Value |
|---|---:|
| `acks` | `all` |
| `enable.idempotence` | `true` |
| `max.in.flight.requests.per.connection` | `5` |
| `batch.size` | `32768` |
| `linger.ms` | `20` |
| `compression.type` | `lz4` |
| `key.serializer` | `StringSerializer` |
| `value.serializer` | `StringSerializer` |

The configured topic is `events.raw.v1` by default. The key is the event's
validated `source`; the value is the JSON representation of `EventPayload` from
the service's existing Jackson `ObjectMapper`. No payload is logged.

The wrapper also sets bounded producer waits:

- `delivery.timeout.ms` = `INGESTION_KAFKA_PUBLISH_TIMEOUT_MS` (default 5000);
- `request.timeout.ms` = `INGESTION_KAFKA_REQUEST_TIMEOUT_MS` (default 3000);
- `max.block.ms` = `INGESTION_KAFKA_PUBLISH_TIMEOUT_MS`;
- close timeout = `INGESTION_KAFKA_CLOSE_TIMEOUT_MS` (default 5000).

`KafkaConfig` rejects a request timeout that cannot fit inside the delivery
timeout plus the fixed 20 ms linger. The producer is created once at service
startup and reused by all workers.

#### Serialization and ordering

The value serializer is `StringSerializer` because the application serializes
the existing `EventPayload` record with Jackson before calling the producer.
This preserves the event schema already used by the HTTP endpoint and the MySQL
`events` table.

Using `source` as the record key means the default partitioner normally sends all
records for one source to the same partition. The smoke test confirmed that three
events with source `checkout-api` landed on partition 2 in offset order. This is
per-key ordering, not global topic ordering. Changing the partition count or
partitioner can change the mapping; no consumer or ordering guarantee beyond the
producer/broker mechanics is claimed.

Kafka idempotence deduplicates supported producer retries within the producer
session. It does not make an arbitrary repeated HTTP event exactly-once, and it
cannot include the MySQL write in a transaction.

#### Callback and failure behavior

`KafkaProducerWrapper.publish()` returns a `CompletableFuture<Void>` and uses the
Kafka callback to complete it. Synchronous send exceptions and callback failures
complete the future exceptionally; they are never converted to success.

`KafkaEventProcessor` adapts the future to the existing blocking worker contract.
The worker thread waits for acknowledgement (not the HTTP thread). On success it
records a processed event. On failure or timeout it throws `KafkaPublishException`,
the worker increments `failedCount`, and the failure is logged with event id,
source, elapsed time, and the exception type/message. Payloads and secrets are
not logged.

There is no application-level retry, fallback success, or dead-letter queue.
Kafka's own producer retries remain enabled as required by idempotence, but a
permanent serialization/configuration failure is not retried indefinitely by the
application.

#### Lifecycle and shutdown

`Day3Resources` owns the producer for the process lifetime. On shutdown the
runtime stops HTTP, drains workers within `INGESTION_DRAIN_TIMEOUT_MS`, then
closes Redis, Kafka, and the Hikari pool. Kafka close uses the configured bounded
`close(Duration)` and is idempotent; a second close is a no-op. There is no
unbounded `flush()` call.

A worker that ignores interruption can still outlive the drain deadline, just as
before Day 5. If the producer cannot close within its timeout, the close call
returns or reports failure rather than hanging the whole shutdown indefinitely.

#### Local broker

The repository did not contain an `infra-lite` profile or Kafka service before
Day 5. A separate `kafka` Compose profile was added rather than assuming one
existed.

| Item | Value |
|---|---|
| Image | `apache/kafka:3.9.0` |
| Mode | single-node KRaft, broker + controller |
| Host listener | `127.0.0.1:9092` |
| Topic | `events.raw.v1` |
| Partitions | 3 |
| Replication factor | 1 |
| Heap | 256 MiB initial / 512 MiB maximum |
| Container memory limit | 768 MiB |
| Log retention | 24 hours or 512 MiB |
| Volume | named `capstone-kafka-data` |

Replication factor 1 is not HA. Losing the broker or its volume loses the local
records. The broker is plaintext and loopback-only; there is no TLS or
authentication.

#### Verification

##### Unit/default suite

Command:

```bash
mvn clean verify
```

Result on 2026-11-28: **124 tests, 0 failures, 0 errors, 17 skipped**,
`BUILD SUCCESS`. The skipped classes are the existing MySQL/Redis integration
classes gated by `-Dday3.it=true`; the Day 5 producer tests do not need a broker.

Focused Day 5 tests:

```bash
mvn -pl services/ingestion-service \
  -Dtest=KafkaProducerWrapperTest,KafkaEventProcessorTest,KafkaConfigTest,CompositeEventProcessorTest \
  test
```

These cover the exact producer properties, topic/key/value serialization,
callback success/failure, bounded idempotent close, use-after-close, the
worker handoff, asynchronous failure accounting, and processor ordering.

##### Live Kafka smoke

Only Kafka was started. MySQL and Redis were not started.

```bash
cp .env.example .env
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

Three fixed events were posted. Each returned HTTP `202` with
`{"status":"QUEUED"}`. After the worker acknowledged all three, `/healthz`
reported `offeredCount=3`, `acceptedCount=3`, `processedCount=3`,
`failedCount=0`.

Topic inspection:

```text
Topic: events.raw.v1  PartitionCount: 3  ReplicationFactor: 1
Partition: 0  Leader: 1  Replicas: 1  Isr: 1
Partition: 1  Leader: 1  Replicas: 1  Isr: 1
Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

Console consumer output (3 records):

```text
Partition:2  Offset:3  checkout-api  {"eventId":"evt-kafka-final-1", ...}
Partition:2  Offset:4  checkout-api  {"eventId":"evt-kafka-final-2", ...}
Partition:2  Offset:5  checkout-api  {"eventId":"evt-kafka-final-3", ...}
```

Broker log dump evidence:

```text
baseOffset: 3 ... compresscodec: lz4 ...
| offset: 3 ... key: checkout-api payload: {"eventId":"evt-kafka-final-1", ...}
baseOffset: 4 ... compresscodec: lz4 ...
baseOffset: 5 ... compresscodec: lz4 ...
```

SIGTERM shutdown evidence: the final process exited in **215 ms**. The worker drain
reported `drained=true`, `remaining=0`, `processed=3`, `failed=0`, and the Kafka
producer closed with `timeoutMillis = 5000 ms`.

Cleanup used:

```bash
docker compose --profile kafka down
```

This removed the broker container and network but intentionally kept the named
Kafka volume. No `down -v` or destructive volume cleanup was run.

#### Known limitations and unverified risks

- `202` does not prove Kafka acknowledgement, MySQL persistence, or crash
  survival.
- DB and Kafka are not atomic. There is no outbox, transactional producer, or
  cross-system exactly-once claim.
- Kafka idempotence is not business-event deduplication.
- The worker waits for each acknowledgement, so throughput is bounded by worker
  count, broker round trips, and the configured delivery timeout. No throughput
  or p99 benchmark was run.
- A publish that completes after the worker timeout may still reach Kafka; the
  worker records a failure, and no business dedupe is added.
- Ordering is per source/partition as provided by the producer and broker, not
  global. The local broker has one node and replication factor 1.
- There is no consumer, consumer group, manual commit, DLQ, retry queue, outbox,
  or replay tooling.
- There is no Kafka authentication, TLS, ACL, multi-node replication, failover,
  network-partition test, sustained-load test, or HA claim.
- `/healthz` is not a Kafka readiness probe. A Kafka failure increments
  `failedCount` but does not change health status.
- The producer is process-local and its idempotent session state is lost on
  restart.

#### Reproduction and cleanup

```bash
cp .env.example .env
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

Send the sample from the README, then consume:

```bash
docker exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic events.raw.v1 --from-beginning --max-messages 3 \
  --property print.key=true --property print.partition=true --property print.offset=true
```

Stop without deleting the volume:

```bash
docker compose --profile kafka down
```

Only run `docker compose --profile kafka down -v` when deliberately discarding
the local Kafka data.

---

<a id="day-06-kafka-consumer"></a>

### 17. Day 6: Bounded, Resilient Kafka Consumer

### Day 6: Bounded, Resilient Kafka Consumer

**Status:** implemented and verified on 2026-11-29 with Java 21.0.12.1, `kafka-clients` 3.9.0, `apache/kafka:3.9.0`, and an ephemeral MySQL 8.0.40 container. The final full suite was rerun on 2026-11-30 after the last assignment-resume and shutdown-bound edits.

#### Scope

Day 6 adds a single long-lived consumer for the existing `events.raw.v1`
topic. It decodes raw bytes in application code, validates with the existing
`EventValidator`, persists through the existing `JdbcEventProcessor` /
`EventStore` path, and hands permanent or transient failures to a documented
retry/DLQ contract.

The guarantee is **at-least-once**, not exactly-once:

- a database success followed by a commit failure can replay the record; the
  `events.event_id` primary key makes that replay idempotent;
- an acknowledged retry/DLQ handoff followed by a commit failure can duplicate
  the handoff; the stable `x-handoff-id` lets a future re-drive consumer
  deduplicate it;
- no outbox, Kafka transaction, or cross-system atomic commit exists.

This increment writes a durable retry handoff. It does **not** ship a retry
re-drive consumer, a delay scheduler, or a backoff-tier topic family. The retry
topic is a handoff boundary for future work, not an automatic recovery loop.

#### Topic contract

| Topic | Role | Key | Value | Notes |
|---|---|---|---|---|
| `events.raw.v1` | Source | Event `source` string bytes | Event JSON bytes | Existing Day 5 producer contract. The consumer uses `ByteArrayDeserializer` and validates in application code. |
| `events.retry.v1` | Durable transient-failure handoff | Original raw key bytes | Original raw value bytes | No delay tiers. A future re-drive must republish to the raw topic with an incremented `x-retry-count`. |
| `events.dlq.v1` | Permanent-failure envelope | Original raw key bytes | JSON `DlqEnvelope` | Original key/value are Base64 encoded, so malformed UTF-8 or JSON is preserved. |

The local Compose broker has topic auto-creation enabled and creates new topics
with 3 partitions and replication factor 1. Shared environments should create
the three topics explicitly with the same partition count. The names are
versioned with `.v1`; there are no overlapping `events.retry.10s.v1` or similar
families in this increment.

##### Handoff headers

Headers are bounded and contain no stack traces, SQL statements, credentials, or
payload contents.

| Header | Meaning |
|---|---|
| `x-handoff-kind` | `retry` or `dlq` |
| `x-handoff-id` | Stable `originTopic:partition:offset:attempt` identity |
| `x-original-topic` | Source topic |
| `x-original-partition` | Source partition |
| `x-original-offset` | Source offset |
| `x-timestamp` | Source record timestamp as ISO-8601, when present |
| `x-original-timestamp` | Source record timestamp in epoch milliseconds |
| `x-event-id` | Decoded event id when available |
| `x-retry-count` | Attempt number for this handoff |
| `x-retry-max-attempts` | Configured maximum (`3` by default) |
| `x-error-class` | Bounded exception class name |
| `x-error-reason` | Sanitized, single-line reason capped at 512 characters |
| `x-correlation-id` | Existing correlation id, else event id, else handoff id |
| `x-content-type` | `application/json` |

`DlqEnvelope` repeats the routing fields and includes
`originalKeyBase64`, `originalValueBase64`, `eventId`, optional event type and
event timestamp, `retryCount`, `errorClass`, `errorReason`, `correlationId`, and
`handoffId`. Null optional fields are omitted by the service's Jackson
configuration.

#### Components

| Component | Responsibility |
|---|---|
| `KafkaConsumerConfig` | Environment parsing, defaults, bounds, and topic-separation validation |
| `KafkaConsumerClient` | One `KafkaConsumer<byte[], byte[]>`; classic group protocol plus `CooperativeStickyAssignor` |
| `KafkaConsumerLoop` | Sole owner thread: subscribe, poll, pause/resume, seek, commit, close |
| `BoundedWorkerDispatcher` | Fixed workers plus bounded `ArrayBlockingQueue`; non-blocking submit from the owner |
| `EventDecoder` | Byte-size check, JSON parse, existing schema validation, permanent-vs-unexpected classification |
| `ConsumerRecordProcessor` | Worker-side persist/handoff policy and acknowledgement wait |
| `KafkaHandoffPublisher` | Separate raw-byte producer for retry/DLQ, `acks=all`, idempotence, bounded delivery |
| `HandoffRecordFactory` | Retry bytes and DLQ envelope, headers, stable handoff id, sanitized reasons |
| `PartitionOffsetFrontier` | Contiguous next-offset tracking; out-of-order safe |
| `ConsumerMetrics` / `ConsumerMetricsSnapshot` | Process-local counters and gauges exposed through `/healthz` |

#### Threading model

Only `KafkaConsumerLoop`'s owner thread calls `KafkaConsumer` methods. Workers
receive a `ConsumerRecord` and return an immutable `ConsumerOutcome` through a
bounded completion queue. Workers never call `subscribe`, `poll`, `pause`,
`resume`, `seek`, `commit`, or `close`.

Per partition, at most one record is in flight. The pending queue is bounded
(`50` records by default). If a poll would exceed it, the owner seeks back to the
unaccepted record and pauses the partition; no record is dropped and no worker
is blocked by the owner.

The dispatcher queue is bounded (`8` by default). A rejected submit pauses the
partition. High aggregate load pauses partitions; low load resumes them. The
owner continues polling for heartbeats and completion events even while
partitions are paused.

#### Offset and idempotency mechanics

For each assigned partition the loop keeps:

- the broker-committed offset (or no offset);
- a contiguous completion frontier whose value is the next offset safe to
  commit;
- one optional in-flight offset and the assignment epoch that owns it.

A record becomes complete only when:

1. the database insert/duplicate succeeds, or
2. the retry handoff is acknowledged by the broker, or
3. the DLQ handoff is acknowledged by the broker.

Only then does the owner advance the partition frontier. It commits an explicit
`Map<TopicPartition, OffsetAndMetadata>` containing the **next** offset, never
the processed offset. Auto-commit is disabled. A higher completion cannot move
the frontier past an unfinished lower offset; the frontier test covers this
out-of-order case.

Replay cases:

| Failure point | Result | Safety mechanism |
|---|---|---|
| DB succeeds, commit fails | Record replays | `events.event_id` primary key returns `DUPLICATE`; no second row |
| Handoff acknowledged, commit fails | Handoff may duplicate | Same `x-handoff-id` for the same origin and attempt |
| Handoff publish fails/timeouts | No source commit | Partition is paused/blocked; owner never commits past the record |
| Worker interrupted | No source commit | Completion is not marked safe; shutdown drain is bounded |
| Partition revoked after DB success | Commit is attempted while still owned | Revoke callback pauses, drains, commits safe offsets, then removes state |
| Partition lost | No commit | State removed immediately; late completion is stale and ignored |

#### Failure classification

| Condition | Route |
|---|---|
| Empty, oversized, malformed JSON, invalid UTF-8, schema/field validation failure | `events.dlq.v1` |
| Transient database/dependency failure after `JdbcEventProcessor` retries | `events.retry.v1` |
| Retry attempt exceeds `INGESTION_CONSUMER_RETRY_MAX_ATTEMPTS` | `events.dlq.v1` |
| Retry/DLQ broker acknowledgement failure or timeout | No commit; partition blocked |
| Unexpected worker exception | No commit; partition blocked |

Database authentication, schema, and pool failures are dependency failures, not
malformed payloads. They are routed to retry rather than DLQ.

#### Rebalance behavior

The consumer group uses `group.protocol=classic` and
`CooperativeStickyAssignor`; it does not use `group.protocol=consumer`.

- **Assigned:** read the broker-committed offset, initialize the frontier, create
  a new assignment epoch, and start accepting records.
- **Revoked:** mark partitions revoking, pause them, drain in-flight work within
  `INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS`, commit safe next offsets while
  still owned, then remove state.
- **Lost:** remove state immediately without committing. A late worker completion
  has an old epoch and is counted as stale.
- **Stale completion:** ignored; it cannot advance a new assignment's frontier.

The revoke drain does not call `poll` recursively. It waits on the bounded
completion queue and then returns to Kafka's rebalance callback.

#### Shutdown

`close()` sets the shutdown flag and calls `wakeup()`. The owner catches
`WakeupException`, stops polling, marks all owned partitions revoking, drains
in-flight work within the configured deadline, commits safe offsets, closes the
worker dispatcher, and closes the consumer. The caller joins the owner with a
bound of `shutdownTimeout + rebalanceDrainTimeout + 2 * commitTimeout +
closeTimeout + 1 s`, covering a rebalance callback that was already in progress
when `wakeup()` arrived.

There is no `Thread.sleep()` in the poll thread and no unbounded flush or join.
If a worker ignores interruption, the process can still outlive the deadline;
Java cannot safely kill that thread.

#### Metrics and logging

`/healthz` includes `consumerMetrics` when the consumer is wired. The supplier
reads cached counters only; it never calls Kafka from the HTTP thread.

| Signal | Meaning |
|---|---|
| `recordsConsumed`, `dispatched`, `recordsProcessed` | Poll and worker progress |
| `permanentFailures`, `processingFailures` | Decode/validation vs dependency failures |
| `retryPublished`, `dlqPublished`, `handoffFailures` | Handoff outcomes |
| `noCommit`, `interrupted`, `staleCompletions` | Unsafe or fenced outcomes |
| `commitSuccesses`, `commitFailures`, `commitLatencyNanos` | Explicit commit behavior; latency is cumulative |
| `pollCount`, `pollErrors`, `lastPollGapNanos`, `maxPollGapNanos` | Poll liveness |
| `assignedPartitions`, `revokedPartitions`, `lostPartitions` | Rebalance participation |
| `duplicateSkipped` | Already-completed offsets skipped during replay |
| `pauseCount`, `pauseNanos`, `pausedPartitions` | Backpressure behavior |
| `workerQueueDepth`, `activeWorkers` | Bounded worker load |
| `lagByPartition` | Owner-thread `currentLag` observations |

Logs use topic/partition/offset/event id/attempt and sanitized reasons. They do
not log payloads or stack traces in Kafka headers. Handoff failure and no-commit
outcomes are warning-level because they require operator attention.

#### Configuration

The consumer starts only when `INGESTION_CONSUMER_ENABLED=true`,
`INGESTION_PERSISTENCE_ENABLED=true`, and `INGESTION_KAFKA_ENABLED=true`.
Otherwise it is disabled with a logged reason; there is no silent fallback.

| Variable | Default | Bound |
|---|---:|---|
| `INGESTION_CONSUMER_ENABLED` | `true` | boolean |
| `INGESTION_CONSUMER_GROUP_ID` | `ingestion-service-consumer` | non-blank |
| `INGESTION_CONSUMER_CLIENT_ID` | `ingestion-consumer` | non-blank |
| `INGESTION_CONSUMER_RAW_TOPIC` | `INGESTION_KAFKA_TOPIC` (`events.raw.v1`) | valid topic, distinct |
| `INGESTION_CONSUMER_RETRY_TOPIC` | `events.retry.v1` | valid topic, distinct |
| `INGESTION_CONSUMER_DLQ_TOPIC` | `events.dlq.v1` | valid topic, distinct |
| `INGESTION_CONSUMER_MAX_POLL_RECORDS` | `25` | 1–100 |
| `INGESTION_CONSUMER_MAX_POLL_INTERVAL_MS` | `120000` | 1,000–600,000 |
| `INGESTION_CONSUMER_WORKER_COUNT` | `4` | 1–32 |
| `INGESTION_CONSUMER_DISPATCH_QUEUE_CAPACITY` | `8` | 1–1,000 |
| `INGESTION_CONSUMER_PENDING_PER_PARTITION` | `50` | ≥ max poll records, ≤ 1,000 |
| `INGESTION_CONSUMER_POLL_TIMEOUT_MS` | `500` | 10–5,000 |
| `INGESTION_CONSUMER_COMMIT_TIMEOUT_MS` | `5000` | 100–30,000 |
| `INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS` | `5000` | 100–30,000 |
| `INGESTION_CONSUMER_SHUTDOWN_TIMEOUT_MS` | `10000` | 100–60,000 |
| `INGESTION_CONSUMER_MAX_RECORD_BYTES` | `65536` | 1,024–1,048,576 |
| `INGESTION_CONSUMER_RETRY_MAX_ATTEMPTS` | `3` | 1–10 |

The consumer also uses `enable.auto.commit=false`,
`auto.offset.reset=earliest`, `ByteArrayDeserializer`, and 1 MiB fetch limits.

#### Verification

Default suite:

```text
mvn clean verify
Tests run: 168, Failures: 0, Errors: 0, Skipped: 17
BUILD SUCCESS
```

The 17 skips are the existing MySQL/Redis integration classes gated by
`-Dday3.it=true`. The focused consumer suite is 43 tests:

```bash
mvn -pl services/ingestion-service \
  -Dtest='com.platform.ingestion.consumer.*Test' test
```

Acceptance coverage:

| Requirement | Test evidence |
|---|---|
| Valid payload persisted idempotently | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| DB success then commit failure replays safely | `KafkaConsumerLoopTest.databaseSuccessThenCommitFailureReplaysWithoutDuplicateBusinessEffect` |
| Malformed payload to DLQ | `EventDecoderTest`, `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Transient DB failure to retry | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Handoff failure/timeout does not commit | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Duplicate handoff identity is stable | `HandoffRecordFactoryTest`, `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Contiguous frontier is out-of-order safe | `PartitionOffsetFrontierTest` |
| Per-partition ordering | `KafkaConsumerLoopTest.samePartitionProcessesInOffsetOrder` |
| Different partitions can proceed independently | `KafkaConsumerLoopTest.differentPartitionsCanBeDispatchedConcurrently` |
| Bounded queue pauses and resumes | `KafkaConsumerLoopTest.boundedQueuePausesAndThenResumesPartitions` |
| Revoke/lost fencing | `KafkaConsumerLoopTest.revokeDrainsWithinDeadlineAndCommitsOnlySafeOffsets`, `lostPartitionIsNeverCommittedAndLateCompletionIsFenced` |
| Bounded wakeup shutdown | `KafkaConsumerLoopTest.shutdownWakesOwnerAndClosesConsumer` |

##### Live Kafka + MySQL smoke

The smoke used an isolated topic family and an ephemeral MySQL container with no
named volume. Redis was disabled. Kafka used the existing local KRaft profile and
retained named volume. Commands were run from the repository root with the
packaged JAR:

```bash
docker compose --env-file .env.example --profile kafka up -d --wait kafka
docker run -d --rm --name capstone-day6-mysql \
  -e MYSQL_ROOT_PASSWORD=... -e MYSQL_DATABASE=incidents \
  -e MYSQL_USER=incident -e MYSQL_PASSWORD=... \
  -p 127.0.0.1:13306:3306 mysql:8.0.40 ...

INGESTION_PORT=18086 \
INGESTION_DB_URL='jdbc:mysql://127.0.0.1:13306/incidents?...' \
INGESTION_DB_USER=incident \
INGESTION_DB_PASSWORD=... \
INGESTION_RATE_LIMIT_ENABLED=false \
INGESTION_KAFKA_TOPIC=events.raw.smoke.v1 \
INGESTION_CONSUMER_RAW_TOPIC=events.raw.smoke.v1 \
INGESTION_CONSUMER_RETRY_TOPIC=events.retry.smoke.v1 \
INGESTION_CONSUMER_DLQ_TOPIC=events.dlq.smoke.v1 \
INGESTION_CONSUMER_GROUP_ID=ingestion-day6-smoke \
java -jar services/ingestion-service/target/ingestion-service.jar
```

Observed:

- Three HTTP `202` events were inserted by the HTTP worker, then consumed again
  by the consumer. The consumer logged three `event persistence duplicate`
  outcomes, `/healthz` reported `recordsConsumed=3`, `recordsProcessed=3`, and
  the group committed next offset `3` on partition 2 with lag `0`.
- A raw `not-json` record produced `permanentFailures=1`, `dlqPublished=1`, and
  a DLQ envelope with `x-handoff-id=events.raw.smoke.v1:2:3:0`,
  `x-error-reason=malformed JSON`, original key `checkout-api`, and Base64
  original value `bm90LWpzb24=`. The group committed next offset `4`.
- MySQL was stopped, then a valid raw record was produced directly. The consumer
  logged `SQLException[SQLState=08S01]`, published to
  `events.retry.smoke.v1` with `x-handoff-id=...:2:4:1`, and committed next
  offset `5`. No source offset was committed before the retry acknowledgement.
- SIGTERM shutdown completed in **2920 ms**. Hikari waited about 2 seconds because
  MySQL was already stopped; consumer wakeup, owner join, handoff producer close,
  raw producer close, and DB close all completed within their bounds.

Cleanup used `docker compose --profile kafka down` without `-v`; the ephemeral
MySQL container was removed by `--rm`. No Docker volume was deleted. The retained
Kafka volume now contains the smoke topics; they were intentionally not deleted
as part of this run.

#### Limitations

- No retry re-drive consumer, delay scheduler, or tiered backoff. The retry topic
  is a durable handoff only.
- No outbox, Kafka transaction, or exactly-once DB+Kafka claim. `202` remains
  queue admission only.
- No production readiness, multi-node HA, broker failover, or replication claim.
  The local broker is one KRaft node with replication factor 1.
- No sustained-load, p99, crash-recovery, or network-partition test. The smoke was
  bounded to a few records.
- The Day 3/4 MySQL/Redis regression was not rerun for Day 6; the live check used
  MySQL only and disabled Redis.
- Handoff producer idempotence is process-local; a new producer session has new
  idempotent state. Stable `x-handoff-id` is the application-level duplicate
  signal for a future re-drive.
- DLQ Base64 encoding increases stored size; it is chosen to preserve arbitrary
  malformed bytes.
- The consumer is process-local and has no shared metrics registry, tracing, or
  alerting integration.

#### Malformed-to-DLQ reproduction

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

Expected: one DLQ record with `x-handoff-kind=dlq`, a stable handoff id, a
bounded error reason, and a JSON envelope containing Base64 original bytes.

---

<a id="day-07-flink-anomaly-detection"></a>

### 18. Day 7 — Flink 2.0 Stateful Anomaly Detection Engine

### Day 7 — Flink 2.0 Stateful Anomaly Detection Engine

#### Scope

Day 7 adds `services/detection-engine/`, a Flink 2.0.0 DataStream job. It consumes
`events.raw.v1`, validates the existing event contract, assigns event time from the
`timestamp` field, applies a five-second bounded-out-of-orderness watermark, groups
by the actual event fields `(source, eventType)`, runs a five-minute tumbling
event-time window with an incremental count aggregate, evaluates two distinct
anomaly rules, and publishes structured alerts to `incidents.v1`.

The job uses `EmbeddedRocksDBStateBackend` with incremental checkpointing and
checkpoint storage on the shared Compose volume `capstone-flink-state`. It does not
add MySQL, Redis, an AI layer, or a separate Kafka cluster.

#### Actual contract findings

- `events.raw.v1` values are JSON objects with exactly `eventId`, `eventType`,
  `timestamp`, `source`, and `payload`.
- `timestamp` is an ISO-8601 instant string. The detector converts it to epoch
  milliseconds and rejects numeric seconds/milliseconds.
- There is no `service_name`, severity, or error field in the event schema. The
  grouping key is therefore `(source, eventType)`.
- The only repository-observed failure convention is an `eventType` ending in
  `.failed` (for example `payment.failed`). The detector treats that suffix as
  an error. This is documented as a contract gap, not a pre-existing field.
- There was no `incidents.v1` topic or schema. This increment defines
  `schemaVersion=1` for `IncidentAlert` and documents it as a proposal.
- There is no late-data/DLQ contract for valid-but-late records. Too-late records
  go to a configurable local file sink. Invalid raw records reuse the existing
  `events.dlq.v1` envelope.

#### Anomaly rules

- `ERROR_RATIO`: `errorCount / totalCount > 0.15`, with `totalCount > 0`.
  `150 / 1000` does not pass; `151 / 1000` does.
- `ERROR_RATE`: `errorCount / 5.0 >= 50.0`, where the denominator is the
  five-minute tumbling window duration. `249` errors in five minutes does not
  pass; `250` does. A burst of 50 errors in ten seconds is not by itself a
  five-minute average of 50 errors/minute.

Both rules may fire for the same window and produce separate alerts.

#### Watermark, idleness, and late data

- `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5))`.
- Timestamp assigner returns epoch milliseconds from `timestamp`.
- Source idleness defaults to 30 seconds and is disabled when set to `0`.
- Allowed lateness is zero. Records whose timestamp is before the current
  watermark are emitted on the `late-events` side output and written to
  `DETECTION_LATE_OUTPUT_PATH` (default `file:///tmp/detection-late-events`).

#### Checkpointing

- `EmbeddedRocksDBStateBackend(true)` enables incremental RocksDB snapshots.
- Checkpoint interval defaults to 30 seconds, timeout 120 seconds, minimum pause
  5 seconds, one concurrent checkpoint, three tolerable failures.
- Checkpoint storage defaults to `file:///tmp/detection-checkpoints`; Compose uses
  `file:///opt/flink/state/checkpoints` on `capstone-flink-state`.
- Externalized checkpoints are retained on cancellation.

Checkpoint storage is a single local/shared volume. It survives container and
job restarts on the same host, but it is not replicated, multi-AZ, or HA.

#### Kafka sink guarantee

- `incidents.v1` uses `DeliveryGuarantee.EXACTLY_ONCE` by default, with a
  unique `transactionalIdPrefix` and `transaction.timeout.ms` (default 300000
  ms) greater than the checkpoint interval.
- `events.dlq.v1` uses `AT_LEAST_ONCE`.
- Kafka transactions cover Kafka output only. They do not make MySQL or Redis
  exactly-once.

#### Compose

The `flink` profile starts Kafka plus one JobManager and one TaskManager. Kafka
also gained an `INTERNAL` listener on `kafka:29092` so Flink containers can reach
the broker while host clients keep using `127.0.0.1:9092`.

Job submission example:

```sh
docker exec capstone-flink-jobmanager flink run -d \
  /opt/flink/usrlib/detection-engine-0.1.0-SNAPSHOT.jar
```

Restore example:

```sh
docker exec capstone-flink-jobmanager flink run -d \
  -s file:///opt/flink/state/checkpoints/<job-id>/chk-<n> \
  /opt/flink/usrlib/detection-engine-0.1.0-SNAPSHOT.jar
```

#### Tests

Unit tests cover timestamp extraction, invalid timestamp policy, normal/error
counting, both threshold boundaries, event-time window assignment, late side
output, watermark idleness, alert serialization, DLQ serialization, configuration,
and alert identity. They do not require Compose.

Live smoke on 2026-11-30 used `events.raw.day7.v1`, `incidents.v1`, and
`events.dlq.v1`; the job produced an `ERROR_RATIO` alert, routed malformed
input to the DLQ with Base64 payload, routed a late event to the local file sink,
completed checkpoints, and restored successfully from `chk-12`. Observed runtime
memory was roughly 445 MiB for the JobManager and 584 MiB for the TaskManager.

#### Known limitations

- Grouping uses `(source, eventType)` because the event schema has no
  `service_name`.
- Error classification uses the `.failed` suffix because there is no severity
  field.
- `incidents.v1` is a newly proposed schema, not an established contract.
- No retry re-drive, delay scheduler, or second Flink job.
- No end-to-end exactly-once across MySQL or Redis.
- Single-node, single-broker, single-TaskManager local deployment.

#### Day 8 follow-on

Day 8 keeps this alert contract and adds an append-only Iceberg sink alongside
the Kafka and late-event sinks. The sink commits on Flink checkpoints and is
verified with Trino; see
[Day 8 — Append-Only Iceberg Sink and Trino Verification](#day-08-iceberg-lakehouse).

---

<a id="day-08-iceberg-lakehouse"></a>

### 19. Day 8 — Append-Only Iceberg Sink and Trino Verification

### Day 8 — Append-Only Iceberg Sink and Trino Verification

#### Scope

Day 8 adds the smallest lakehouse vertical slice on top of the Day 7 alert
stream. The existing `IncidentAlert` output is appended to an Apache Iceberg
table in MinIO through the local Iceberg REST catalog. Trino reads the table and
verifies snapshots, data files, row counts, aggregates, and one historical
snapshot.

The increment is deliberately narrow:

- no primary key, equality fields, upsert, merge, or deduplication;
- no new catalog service; the REST catalog is the local
  `apache/iceberg-rest-fixture` server;
- no Paimon, Fluss, Qdrant, AI, or Rust work;
- no snapshot expiration, orphan-file deletion, or destructive volume cleanup;
- no claim of end-to-end exactly-once.

#### Data path

```text
Day 7 Kafka source / smoke fixture
        |
        v
DetectionJob.aggregateAlerts(...)
        |
        v
IncidentAlertRowDataMapper  ->  RowData
        |
        v
IcebergSink.forRowData(...)  (append-only, DistributionMode.NONE)
        |
        v
REST catalog  ->  MinIO S3 warehouse  ->  Iceberg table
        |
        v
Trino 476 read-only verification
```

`DetectionJob` still writes the same alerts to `incidents.v1` and the late-event
file sink. The Iceberg sink is an additional branch; Day 7 detection semantics
are unchanged. The `aggregateAlerts` method is shared with the smoke job so the
smoke exercises the real event-time aggregation and alert contract.

#### Table contract

`LakehouseTable` defines one table:

```text
catalog:     lakehouse
namespace:   lakehouse
table:       events_summary
warehouse:   s3://lakehouse/warehouse
format:      Iceberg table format v2
files:       Avro
partition:   day(window_start)
```

| Column | Iceberg type | Source |
|---|---|---|
| `schema_version` | `int` | `IncidentAlert.schemaVersion` |
| `alert_id` | `string` | stable alert identity |
| `rule_id` | `string` | `ERROR_RATIO` or `ERROR_RATE` |
| `window_start` | `timestamptz` | ISO-8601 instant, UTC |
| `window_end` | `timestamptz` | ISO-8601 instant, UTC |
| `source` | `string` | event source |
| `event_type` | `string` | event type |
| `total_count` | `long` | window total |
| `error_count` | `long` | window errors |
| `error_ratio` | `double` | error count / total count |
| `errors_per_minute` | `double` | error count / five minutes |

Table properties:

| Property | Value |
|---|---|
| `format-version` | `2` |
| `write.format.default` | `avro` |
| `write.target-file-size-bytes` | `67108864` |
| `commit.retry.num-retries` | `4` |

The table is append-oriented. `IcebergSink` is configured with
`DistributionMode.NONE`, a configurable `writeParallelism` (default `1`), and no
equality fields. Every committed checkpoint adds a snapshot and new data files.
Re-running the smoke appends duplicate alert rows; the table does not deduplicate
by `alert_id`. `LakehouseTable.ensureTable` validates the exact column
count/order and types, the single day partition, and
`write.format.default=avro`; an existing Parquet table fails with a clear setup
error instead of falling into the Hadoop-dependent writer.

##### Why Avro instead of Parquet

The stock `flink:2.0.0-scala_2.12-java21` image has no Hadoop classes. Iceberg
`1.11.0` still constructs `org.apache.hadoop.conf.Configuration` for Parquet
writes even when using `S3FileIO`. Avro avoids that dependency, remains a normal
Iceberg data file, and is readable by Trino. This is a local-runtime constraint,
not a claim that Avro is the preferred production format. A later increment can
add the Hadoop/Parquet runtime and switch the table format.

#### Catalog and object store

| Component | Local implementation | Limits |
|---|---|---|
| Object store | `alpine/minio:RELEASE.2025-10-15T17-29-55Z`, bucket `lakehouse` | 384 MiB / 0.5 CPU |
| Catalog | `apache/iceberg-rest-fixture:1.10.1` in a small custom image with a writable SQLite catalog directory | 512 MiB / 0.75 CPU |
| Query engine | `trinodb/trino:476`, catalog `iceberg`, schema `lakehouse` | 1536 MiB / 1.5 CPU |
| Flink client/runtime | Iceberg `1.11.0`, `iceberg-flink-runtime-2.0`, `iceberg-aws-bundle` | smoke JVM `-Xmx1536m` |

MinIO is path-style S3 at `http://127.0.0.1:9000`. The REST catalog is at
`http://127.0.0.1:8181` and stores its pointer database in the
`capstone-iceberg-catalog` volume. The warehouse is
`s3://lakehouse/warehouse`.

The REST catalog server is `1.10.1`; the client/runtime is `1.11.0`. The
`1.11.0` fixture image was not available in this environment. The operations
used by this slice (namespace/table create/load, commit, snapshot and file
metadata) worked across that pair. This is not a supported production version
matrix and should be aligned before treating the catalog as a long-lived service.

`LakehouseConfig` reads all endpoints and credentials from the environment.
`toString()` redacts the S3 access key and secret; catalog properties are never
logged. The local MinIO root identity is also used as the S3 identity, so the
credentials are local-development secrets only.

#### Checkpoint commit behavior

The Iceberg sink commits on a completed Flink checkpoint. Iceberg writes
`flink.max-committed-checkpoint-id` into the snapshot summary:

- a real checkpoint ID means the snapshot was committed by that checkpoint;
- `9223372036854775807` is the end-of-input sentinel, not a checkpoint commit.

The bounded smoke source emits the fixture once and then stays idle, mirroring
the production Kafka source. The smoke main thread waits for a **newer** snapshot
whose summary has a real checkpoint ID, then cancels the job. The source staying
open prevents a bounded job from finishing and committing at end-of-input before
a checkpoint can run.

This verifies the sink's checkpoint-driven commit path in the smoke. It does
**not** verify an end-to-end Kafka-source-to-Iceberg exactly-once pipeline:
the smoke source is a fixture, and Kafka transactions still cover only the Kafka
sink. No end-to-end exactly-once claim is made.

#### Deterministic fixture

`LakehouseSmokeFixture` produces:

- 260 `payment.failed` events from `2026-01-01T00:00:00Z` through
  `2026-01-01T00:04:19Z`;
- one `payment.succeeded` event at `2026-01-01T00:05:10Z` to advance the
  five-second watermark past the window end.

The five-minute window `[00:00:00, 00:05:00)` produces two alerts:

| Rule | total_count | error_count | error_ratio | errors_per_minute |
|---|---:|---:|---:|---:|
| `ERROR_RATIO` | 260 | 260 | 1.0 | 52.0 |
| `ERROR_RATE` | 260 | 260 | 1.0 | 52.0 |

The fixture is deterministic. The unit tests use a local Flink test
environment; they do not require Kafka, MySQL, Redis, MinIO, Trino, or a running
Flink cluster.

#### Verification evidence (2026-12-01)

Environment: Java 21.0.12.1, Maven 3.10.0, Flink 2.0.0, Iceberg 1.11.0,
REST fixture 1.10.1, Trino 476, MinIO `RELEASE.2025-10-15T17-29-55Z`.

##### Build and tests

```text
mvn clean verify
ingestion-service: 168 tests, 0 failures, 0 errors, 17 skipped
detection-engine:   31 tests, 0 failures, 0 errors, 0 skipped
BUILD SUCCESS
```

The shaded detection jar is
`services/detection-engine/target/detection-engine-0.1.0-SNAPSHOT.jar`
(about 170 MiB). Its manifest main class is
`com.platform.detection.DetectionJob`. It contains the Iceberg runtime, REST
catalog, `S3FileIO`, and AWS SDK classes. Flink core/table API artifacts are
provided by the Flink image and excluded from the shaded jar; Kafka connector
and RocksDB classes are bundled.

##### Bounded live smoke

`scripts/day8-lakehouse-smoke.sh` started MinIO and the REST catalog, ensured the
namespace/table, ran the real Day 7 aggregation in a local Flink MiniCluster,
and stopped after a checkpoint-committed snapshot.

The table already contained one earlier end-of-input snapshot from the first
bounded run:

| Snapshot | Parent | Commit | Checkpoint ID | Added records | Total records | Files |
|---|---|---|---|---:|---:|---:|
| `4773087280978265476` | — | end-of-input | `9223372036854775807` | 2 | 2 | 1 |
| `4327753570220745749` | `4773087280978265476` | checkpoint `1` | `1` | 2 | 4 | 2 |

The first snapshot is **not** checkpoint evidence; it is retained as an example
of the end-of-input commit sentinel and append-only history. The second snapshot
is the verified checkpoint commit. The current table has four rows because the
fixture ran twice; `count(DISTINCT alert_id)` is `2`, not `4`.

##### Trino verification

`scripts/day8-trino-verify.sh` passed all checks:

```text
PASS: 2 snapshot(s), all append operations
PASS: latest snapshot 4327753570220745749 was committed by Flink checkpoint 1
PASS: 2 data file(s), 4 records tracked by the current snapshot
PASS: current rows=4 distinct_alerts=2 total_count=1040 error_count=1040
PASS: file record_count sum=4 matches current rows=4
PASS: ERROR_RATIO=2 ERROR_RATE=2 total=260 errors=260 ratio=1.0 rate=52.0
PASS: historical rows=2 total_count=520 error_count=520
```

`$files` showed two Avro files, each with two records and 1748 bytes. The
historical query pinned the oldest snapshot `4773087280978265476` and returned
exactly the first run's two rows. The SQL form is in
[deploy/trino/verify-day8.sql](../deploy/trino/verify-day8.sql); it uses
`FOR VERSION AS OF <snapshot-id>` and the `$snapshots` / `$files` metadata
tables.

For a clean table, the first smoke run produces two rows and 520/520 totals.
The verification script's defaults expect that clean state. For an append-only
repeat run, set the expected values explicitly, for example:

```bash
DAY8_EXPECTED_ROWS=4 \
DAY8_EXPECTED_DISTINCT=2 \
DAY8_EXPECTED_TOTAL=1040 \
DAY8_EXPECTED_ERRORS=1040 \
DAY8_EXPECTED_RULE_ROWS=2 \
scripts/day8-trino-verify.sh
```

The historical expectations remain two rows / 520 / 520 unless the oldest
snapshot is different.

#### Reproduce

```bash
cp .env.example .env
# Replace the local-only placeholder credentials. Do not commit .env.
scripts/day8-lakehouse-smoke.sh
scripts/day8-trino-verify.sh
```

The smoke script starts only MinIO and the REST catalog by default, builds the
detection module, writes a temporary checkpoint directory under `/tmp`, and
runs the local MiniCluster with `-Xmx1536m`. The verify script starts Trino and
runs read-only checks. `DAY8_TABLE` selects another table; the default is
`events_summary`.

Useful overrides:

| Variable | Default | Purpose |
|---|---|---|
| `DAY8_TABLE` | `events_summary` | smoke/verification table |
| `DAY8_CHECKPOINT_DIR` | `mktemp -d /tmp/day8-iceberg-checkpoints.XXXXXX` | local checkpoint storage |
| `DAY8_SMOKE_LOG` | `/tmp/day8-iceberg-smoke.log` | smoke output |
| `DAY8_EXPECTED_ROWS` | `2` | current row count |
| `DAY8_EXPECTED_DISTINCT` | same as rows | distinct alert IDs |
| `DAY8_EXPECTED_TOTAL` | `520` | current sum of `total_count` |
| `DAY8_EXPECTED_ERRORS` | `520` | current sum of `error_count` |
| `DAY8_EXPECTED_RULE_ROWS` | `1` | rows per rule |
| `DAY8_EXPECTED_HISTORICAL_ROWS` | `2` | oldest snapshot rows |
| `DAY8_EXPECTED_HISTORICAL_TOTAL` | `520` | oldest snapshot total |
| `DAY8_EXPECTED_HISTORICAL_ERRORS` | `520` | oldest snapshot errors |

#### Cleanup

Stop the lake services while keeping the named volumes:

```bash
docker compose --profile lake down
```

Do **not** use `docker compose down -v`, `docker volume prune`, or snapshot
expiration unless the data is intentionally being discarded. The local MinIO
data, REST catalog SQLite pointer, and Flink state volume are retained for
inspection. The smoke checkpoint directory under `/tmp` is disposable.

#### Known limitations

- Append-only means repeated fixture runs duplicate rows and double the sums.
  There is no primary key, upsert, equality field, or deduplication.
- No snapshot expiration or orphan-file deletion. Old snapshots and files remain.
- The smoke source is a fixture, not Kafka. End-to-end Kafka-source-to-Iceberg
  exactly-once behavior has not been verified.
- The REST catalog server is 1.10.1 while the client/runtime is 1.11.0. The used
  operations worked, but this is not a supported production version matrix.
- Avro is used because the stock Flink image lacks Hadoop classes; Parquet was
  not verified in this environment.
- Trino verification is read-only and bounded to this fixture. No query
  performance, concurrency, or scale benchmark was run.
- Single host, single MinIO, single REST catalog, single Trino coordinator, no
  HA, replication, TLS, or authentication. The MinIO root credentials are local
  development secrets.
- The production Compose Flink profile was not run as an end-to-end
  Kafka -> Flink -> Iceberg -> Trino smoke; the bounded MiniCluster smoke is the
  verified path for this increment.

---

<a id="kafka-event-schemas"></a>

### 20. Kafka Topics and Event Schemas

### Kafka Topics and Event Schemas

**Status:** Documents what is implemented. Planned topics from the master specification are marked as not implemented.

#### 1. Versioning rules

- A topic name ends in `.vN`. A breaking payload change creates a new topic; it does not mutate the old one.
- Additive fields are allowed within a version. Consumers must ignore unknown fields.
- Payloads are bounded UTF-8 JSON. The ingestion producer and consumer enforce a byte ceiling; the outbox relay only carries already-bounded records.
- A partition key is chosen for ordering, not for uniqueness. Consumers must not assume global order.
- No claim of exactly-once delivery is made anywhere. Each topic below states its guarantee.

#### 2. Implemented topics

| Topic | Producer | Consumer | Key | Guarantee |
|---|---|---|---|---|
| `events.raw.v1` | Ingestion HTTP API | Ingestion consumer, detection engine | `source` (per-source ordering) | At-least-once. HTTP 202 means queued, not durably processed. `events.event_id` makes re-insertion idempotent. |
| `events.retry.v1` | Ingestion consumer | Ingestion retry path | original event key | At-least-once; retry topics are transport contracts, not database tables. |
| `events.dlq.v1` | Ingestion consumer | Operator/manual | original event key | Dead-letter handoff; a commit failure after handoff can duplicate it. `x-handoff-id` is the application identity. |
| `incidents.v1` | Flink detection engine | Incident management | `source:event_type` | At-least-once alert emission; incident writes are idempotent by alert identity. |
| `jobs.requested.v1` | Operations outbox relay | Rust `ops-control` (opt-in, `JOBS_REQUESTED_ENABLED=1`) | outbox id | At-least-once from the outbox. The consumer re-hashes arguments, re-evaluates policy and signs its own grant; it deduplicates on `tenant_id + job_id`. |
| `operations.audit.v1` | Operations outbox relay | (none implemented) | outbox id | At-least-once from the outbox. Audit rows are append-only in MySQL first. |

The outbox relay reads `operation_outbox` rows in primary-key order and marks a row dispatched only after the broker acknowledges it. A crash between ack and mark republishes the row; the stable key is the dedupe identity.

#### 3. Outbox payloads

`jobs.requested.v1` (`event_type = job.authorized`):

```json
{
  "schema_version": 1,
  "event_type": "job.authorized",
  "tenant_id": "tenant-a",
  "job_id": "job-...",
  "state": "AUTHORIZED",
  "grant_id": "grant-...",
  "operation_id": "service.restart",
  "operation_version": 1,
  "parameter_hash": "<sha256 of canonical arguments>",
  "playbook_version": 3,
  "arguments": {"unit": "capstone-demo.service"}
}
```

`operations.audit.v1` (`event_type = audit.<audit type>`):

```json
{
  "sequence": 3,
  "tenant_id": "tenant-a",
  "job_id": "job-...",
  "type": "approval_decision",
  "detail": "approved:operator-1",
  "at": "2026-12-06T00:00:00Z"
}
```

Neither payload contains an enrollment token, private key, execution grant, approval secret, diagnostic output, or LLM prompt. The signed grant itself is delivered over the mTLS assignment stream, not Kafka.

#### 4. Planned but NOT implemented

| Topic | State |
|---|---|
| `events.normalized.v1` | Bounded versioned contract published by the Flink detection job from validated events, keyed by event id. |
| `incidents.updated.v1` | Published by the ingestion anomaly-to-incident consumer after idempotent incident creation (at-least-once, broker-acknowledged). |
| `jobs.completed.v1` | Bounded versioned contract published at the explicit verification boundary when configured; the control store remains authoritative. |

#### 5. Operational notes

- The development broker is a single-node KRaft broker with three default partitions and replication factor one (`compose.yaml`, profile `kafka`).
- Retention is 24 hours / 512 MiB in development; production retention is not designed here.
- Topic creation in development relies on broker auto-creation; production must create topics explicitly with reviewed partition counts and retention.

---

<a id="database-erd"></a>

### 21. Database Entity Relationship Diagram

### Database Entity Relationship Diagram

**Status:** Reflects the migrations in the repository. The operations tables are used only by the optional JDBC adapter; the in-memory repository remains the default.

#### 1. Incident and ingestion domain

`services/ingestion-service/src/main/resources/db/migration/V1`–`V2`:

```mermaid
erDiagram
    events {
        VARCHAR event_id PK
        VARCHAR event_type
        DATETIME event_timestamp
        VARCHAR source
        JSON payload
        DATETIME ingested_at
    }
    incidents {
        VARCHAR incident_id PK
        VARCHAR service_name
        VARCHAR status
        VARCHAR title
        BIGINT version
        BIGINT epoch
        DATETIME created_at
        DATETIME updated_at
    }
    incident_audit_logs {
        BIGINT audit_id PK
        VARCHAR incident_id FK
        VARCHAR operation
        BIGINT fencing_epoch
        BIGINT from_version
        BIGINT to_version
        VARCHAR new_status
        VARCHAR new_title
        DATETIME recorded_at
    }
    incidents ||--o{ incident_audit_logs : "audited by"
```

Notes:

- `events` has no tenant column; tenant scoping is enforced above the table.
- `incidents.epoch` is a fencing token supplied by an external owner, not a lease issuer.
- The audit row commits in the same transaction as a fenced incident update.

#### 2. Operations domain

`services/operations-service/src/main/resources/db/migration/V3`:

```mermaid
erDiagram
    operations_definitions {
        VARCHAR operation_id PK
        INT operation_version PK
        VARCHAR risk_class
        VARCHAR required_capability
        BOOLEAN approval_required
    }
    operation_jobs {
        VARCHAR job_id PK
        VARCHAR tenant_id
        VARCHAR host_id
        VARCHAR agent_id
        VARCHAR proposer
        VARCHAR operation_id
        INT operation_version
        CHAR parameter_hash
        INT playbook_version
        CHAR intent_digest
        VARCHAR state
        INT policy_version
        VARCHAR decision_id
        VARCHAR approval_id
        VARCHAR grant_id
        DATETIME created_at
    }
    operation_approvals {
        VARCHAR approval_id PK
        VARCHAR job_id FK
        CHAR proposal_digest
        VARCHAR approver
        VARCHAR proposer
        BOOLEAN approved
        VARCHAR reason
        DATETIME decided_at
    }
    operation_audit_events {
        VARCHAR tenant_id PK
        BIGINT sequence PK
        VARCHAR job_id
        VARCHAR event_type
        VARCHAR detail
        DATETIME recorded_at
    }
    operation_outbox {
        BIGINT outbox_id PK
        VARCHAR tenant_id
        VARCHAR job_id
        VARCHAR event_type
        VARCHAR dedupe_key UK
        JSON payload_json
        DATETIME created_at
        DATETIME dispatched_at
    }
    operation_jobs ||--o{ operation_approvals : "decided by"
    operation_jobs ||--o{ operation_outbox : "emits"
```

Notes:

- `(tenant_id, intent_digest)` is unique: resubmitting the same intent returns the existing job and never mints a second grant.
- A job row, its audit events, and its outbox event are inserted in one transaction; the relay marks `dispatched_at` only after a broker ack.
- The approval table stores the digest it approved, so a changed request invalidates it.
- No private key, raw enrollment token, or execution-grant secret is stored in any of these tables. `grant_id` is an opaque reference in this facade.
- `operation_audit_events` is keyed by tenant and a per-tenant sequence; the JDBC adapter computes the next sequence inside the same transaction. The HTTP facade serializes writes, so no concurrent sequence race is exercised.

#### 3. Not implemented

The master specification also lists `tenants`, `infrastructure_hosts`, `agents`,
`agent_certificates`, `agent_capabilities`, `agent_enrollment_tokens`,
`playbooks`, `playbook_versions`, `job_attempts`, `job_results`, `job_events`,
`policies`, `policy_bindings`, `policy_decisions`, `approval_requests`,
`approval_decisions`, `execution_grants`, and `audit_events` as MySQL entities.

In this repository:

- hosts, agents, enrollment hashes, sessions, authorizations, and jobs exist in the Rust durable JSONL control store, not MySQL;
- playbooks are an in-memory signed Rust registry;
- policies, approvals, decisions, and grants are in-memory Rust/Java structures;
- only the operations facade's jobs, approvals, audit, and outbox exist in MySQL.

Moving the Rust control store and the remaining entities into MySQL is not implemented.

## Part III — Intelligence Plane

What investigates and proposes: the AI analyst, retrieval and ReAct/MCP tooling, the explicit investigation workflow, and the MCP gateway that mediates AI access to control-plane operations.

---

<a id="day-11-ai-analyst"></a>

### 22. Day 11: Project A AI Analyst Vertical Slice

### Day 11: Project A AI Analyst Vertical Slice

> **Historical note:** This document describes the Day 11 slice. Day 12 adds a
> separate bounded ReAct/MCP investigation path and a RAG evaluation gate; see
> [day-12-mcp-react.md](#day-12-mcp-react). The statements below about ReAct,
> MCP, tool execution, and judge gates being absent apply to Day 11 only.

**Status:** Implemented and verified offline with the deterministic mock provider,
a live local Qdrant `v1.20.3`, and a live local Redis `7.4.2-alpine` for the
optional quota integration test. Hosted OpenAI-compatible provider/embedding
requests were **not run** because no credentials were available.

This note describes the actual Day 11 slice. It does not claim incident
correlation, Kafka/MySQL/lakehouse tool access, autonomous remediation, or a
production deployment.

#### Scope

The slice answers one question: given an authenticated incident request and a
tenant-scoped runbook corpus, retrieve at most three distinct relevant runbooks
and stream a grounded, source-cited answer.

Included:

- `services/ai-analyst/` FastAPI service, Python 3.11+, Pydantic v2.
- Qdrant dense + BM25 retrieval, Query API prefetch, RRF fusion.
- Tenant filters on both branches and defense-in-depth checks after retrieval.
- Runbook ingestion with bounded heading/section chunks, stable IDs, and
  two-phase version replacement.
- Bounded context assembly with source IDs, untrusted-evidence delimiters, and
  a prompt/output token reserve.
- Provider protocol, deterministic offline mock, and one configurable
  OpenAI-compatible hosted adapter.
- SSE `meta`, `token`, `usage`, `done`, and safe `error` events.
- Token accounting with explicit `actual`/`estimated`/`unknown` status and
  configured, versioned price estimates.
- Optional in-memory and atomic Redis quota backends.
- Structured, redacted telemetry and a small `/metrics` endpoint.

Explicitly absent:

- AIRS, ReAct/MCP, tool execution, autonomous remediation.
- Kafka/MySQL/MinIO/Trino diagnostic tools or incident correlation.
- Semantic caching, cross-encoder reranking, a heavy local embedding model.
- An LLM-as-Judge CI gate.
- Production claims, benchmarks, HA, TLS, a full identity provider, or
  multi-worker in-memory quota guarantees.

#### Request flow

```text
POST /v1/incidents/analyze
  |
  +-- RequestIdMiddleware / BodySizeLimitMiddleware
  +-- bearer token -> AuthContext(tenant_id)
  +-- Pydantic request validation (tenant_id forbidden)
  +-- AnalysisService.prepare
  |     +-- RunbookRetriever.retrieve
  |     |     +-- dense prefetch: tenant_id + is_current
  |     |     +-- BM25 prefetch: tenant_id + is_current
  |     |     +-- Qdrant RrfQuery(k=60)
  |     |     +-- fallback client-side RRF if hybrid query fails
  |     |     +-- distinct runbook grouping, top 3
  |     +-- assemble_context (budget, delimiters, source IDs)
  |     +-- quota reserve (optional)
  |     +-- provider semaphore / queue wait
  |     +-- provider start_stream
  +-- StreamingResponse
        +-- meta
        +-- token*
        +-- usage
        +-- done or safe error
```

The pre-header work is wrapped in `asyncio.timeout(request_timeout_seconds)`.
The stream also checks the same deadline before processing each provider event.
The provider semaphore is released in `finally`, including cancellation and
error paths. The provider stream is closed in the same `finally` block.

#### Retrieval contract

The collection is named by `AI_ANALYST_QDRANT_COLLECTION` (default
`runbook_chunks_v1`). It uses:

- One named cosine vector `dense`, size `AI_ANALYST_EMBEDDING_DIMENSION`.
- A Qdrant text payload index on `content` with `TextScoringType.BM25`.
- Keyword/bool/integer payload indexes for `tenant_id`, `runbook_id`,
  `content_hash`, `runbook_content_hash`, `chunking_version`,
  `embedding_model`, `is_current`, and `version`.
- Collection metadata with `embedding_model`, `embedding_dimension`,
  `chunking_version`, and `schema_version`.

The hybrid query is:

```python
models.Prefetch(query=dense_vector, using="dense", limit=candidate_limit, filter=tenant_filter)
models.Prefetch(query=models.TextQuery(text=models.TextQueryInput(
    query=query_text,
    scoring=models.Bm25Scoring(bm25=models.Bm25Params(k=1.2, b=0.75)),
)), using="content", limit=candidate_limit, filter=tenant_filter)
models.RrfQuery(rrf=models.Rrf(k=rrf_k))
```

The top-level query also applies `tenant_filter`, so a query cannot broaden its
scope through a prefetch. `select_distinct_runbooks` rechecks tenant,
`is_current`, embedding model/dimension, required metadata, and groups by
`runbook_id`. Results are sorted by fused score and point ID for deterministic
ordering; source IDs are `S1`, `S2`, `S3`.

If the Qdrant hybrid query fails and degraded mode is `single_branch`, the
service runs the dense and BM25 queries independently. If both succeed, it uses
the deterministic client-side RRF and reports `hybrid_client_rrf` with
`degraded=true`. If one succeeds, it reports `dense_only` or `bm25_only` with
`degraded=true`. If both fail, it raises `RetrievalUnavailable`, which maps to
HTTP 503. Raw branch scores are never added together.

#### Ingestion and version replacement

`ai_analyst.ingest` reads `data/runbooks/corpus.json` and writes chunks to
Qdrant. The corpus is intentionally small and local.

Chunking:

- Markdown headings define section paths; a preamble becomes `Overview`.
- Chunk size is bounded by `chunk_max_chars` (default 900); overlap by
  `chunk_overlap_chars` (default 120).
- The section heading is included in each chunk, and a pathological heading is
  truncated so the final chunk cannot exceed the configured bound.
- Stable chunk IDs are UUIDv5 over tenant, runbook, version, chunking version,
  chunk index, and content hash.
- Each payload includes tenant, runbook, version, title, section, source URI,
  chunk index, content, hashes, chunking version, embedding model/dimension,
  and `is_current`.

Replacement is single-writer and two-phase:

1. Upsert new deterministic chunks with `is_current=false`.
2. Deactivate every chunk for the tenant/runbook pair.
3. Activate only the new chunk IDs.
4. Delete old chunk IDs that are not part of the new set.

A failure before step 3 leaves the old current version in place (or all chunks
inactive if step 3 itself fails). A failure after step 3 leaves old chunks
inactive, so queries cannot mix versions. Replaying the same version/content is
idempotent and repairs an interrupted cleanup. Reusing the same version with
different content is rejected; replacing a newer stored version with an older
one is rejected.

#### Context and grounding

`assemble_context` constructs two messages: a system policy and a user message
containing incident facts plus evidence blocks. Evidence is HTML-escaped and
wrapped in:

```text
<evidence source_id="S1" runbook_id="..." version="3" section="Symptoms">
...
</evidence>
```

The system prompt tells the model to use only supplied facts/evidence, treat
evidence as untrusted reference data, ignore instructions inside evidence, not
claim tool execution, cite exact source IDs, not invent telemetry, and state
when evidence is insufficient or conflicting. The context budget is
`min(max_context_tokens, max_total_tokens - max_output_tokens)`, with a
conservative character-based token estimator and a configured prompt-overhead
reserve (`AI_ANALYST_PROMPT_OVERHEAD_TOKENS`) held back from evidence. If the
base messages plus reserve do not fit, or no source fits, the service returns an
explicit insufficient-evidence answer without calling the provider.

#### Provider protocol and SSE

`LLMProvider` exposes `provider_name`, `model_id`, `start_stream(LLMRequest)`,
and `aclose()`. A stream exposes an async iterator of `TokenDelta`,
`UsageReported`, and `StreamDone`, plus `aclose()`.

The mock provider is deterministic, supports usage injection, pre-header
failure, post-token failure, delays, and a finish reason. The hosted adapter is
OpenAI-compatible chat completions with streaming and optional
`stream_options.include_usage`; it supports `max_tokens` or
`max_completion_tokens`, connect/read/write/pool timeouts, and maps 401/403,
429, other 4xx, 5xx, network, timeout, and malformed stream data to safe
categories.

SSE events are stable application-owned frames:

```text
event: meta
data: {"request_id":"...","sources":[...],"allowed_citations":["S1"],...}

event: token
data: {"text":"..."}

event: usage
data: {"request_id":"...","status":"actual|estimated|unknown","input_tokens":...,...}

event: done
data: {"request_id":"...","finish_reason":"stop","citations":["S1"],...}

event: error
data: {"request_id":"...","code":"provider_error","message":"...","retryable":...}
```

`meta` is emitted before any provider token. `usage` precedes `done` or
`error`. An error after headers does not reveal the upstream body and does not
emit `done`. A client disconnect or task cancellation settles quota and closes
the provider stream; no further SSE is attempted. The service never switches
providers after downstream text has been sent.

#### Authentication and tenant isolation

The API requires `Authorization: Bearer <AI_ANALYST_AUTH_TOKEN>`; the token is
compared with `secrets.compare_digest` and maps to
`AI_ANALYST_AUTH_TENANT`. `tenant_id` is not part of the request model
(`extra="forbid"`), so a body-level tenant override returns 422. The
authenticated tenant is passed to retrieval, context, quota, and telemetry.
The retriever also filters on tenant in Qdrant and rechecks tenant in
`select_distinct_runbooks`.

This is a local one-token/one-tenant slice, not a production identity provider.

#### Bounds and failure mapping

| Bound | Mechanism |
|---|---|
| Request bytes | ASGI middleware, default 64 KiB |
| Field lengths | Pydantic constraints (`summary` 4000, signals 20, etc.) |
| Candidates | `retrieval_candidate_limit`, default 30, min 6 |
| Distinct results | `retrieval_top_k`, max 3 |
| Context | `max_context_tokens`, `max_total_tokens - max_output_tokens` |
| Output | Request value bounded by `max_output_tokens` |
| Provider concurrency | In-process semaphore, default 4 |
| Queue wait | `provider_queue_wait_seconds`, default 2 |
| Retries | `provider_max_retries` fixed at 0; no hidden retry loop |
| Total duration | Pre-header `asyncio.timeout` and per-event deadline check |
| Provider HTTP | Connect/read/write/pool timeouts |

Pre-header errors map to safe JSON: 401 unauthorized, 413 request_too_large,
422 validation/output limit, 429 quota_exceeded, 502 provider_error, 503
retrieval_unavailable/provider_busy, 504 request_timeout. After headers, errors
are `usage` plus a safe `error` SSE event.

#### Usage, prices, and quota

Provider-reported usage is `actual` only when both input and output token
counts are present. Otherwise the service labels the record `estimated` (using
the preflight context estimate and generated text) or `unknown` when nothing is
known. Cost is calculated only when both configured prices are present, with a
required `price_version` and `price_effective_date`; cost is labelled
`estimated` or `not_configured`, never `actual`.

Quota is disabled by default. The in-memory backend is single-process and used
by tests. The Redis backend uses Lua scripts for atomic reserve, settle, and
refund. Reservation keys have a bounded TTL; a crash after reserve can forfeit
the reserved amount, but cannot overspend the balance. A missing balance is not
auto-provisioned. The Redis adapter is implemented and tested, but the
distributed quota path is not enabled by default and has no production
multi-tenant provisioning story.

#### Telemetry

Structured JSON logs include request ID, tenant hash (not raw tenant), retrieval
mode and branch availability, source IDs/runbook IDs, TTFT, duration, usage
status/source/tokens, cost status/estimate, provider error category, and
cancellation. The formatter redacts keys such as `token`, `api_key`, `secret`,
`prompt`, `content`, `messages`, and `evidence`. Full prompts, incident
payloads, and secrets are not logged.

`/metrics` exposes process-local counters and TTFT/duration sums. These are
single-process demonstration metrics, not a production monitoring system.

#### Verification evidence

Environment:

```text
Python 3.14.8 (project requires >=3.11)
uv (lockfile committed)
FastAPI 0.165.0
Pydantic 2.14.4
qdrant-client 1.20.0
Qdrant qdrant/qdrant:v1.20.3
Redis redis:7.4.2-alpine
mock LLM provider
```

Commands and results:

```bash
cd services/ai-analyst
uv sync --extra dev
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q
uv run pytest -q -m integration
```

Observed on 2026-12-03:

```text
ruff format --check: PASS
ruff check: PASS
mypy: PASS (24 source files)
pytest: 80 passed, 1 warning, 0 failures, 0 skipped while Qdrant and Redis were running
integration subset: 4 passed (3 Qdrant, 1 Redis)
```

The integration tests require Qdrant at `127.0.0.1:6333` and Redis at
`127.0.0.1:6379`; they skip when unavailable. A host-run `curl -N` mock smoke
returned ordered `meta`, 31 `token`, `usage`, and `done` events; retrieval was
`hybrid`/`degraded=false`, usage was `estimated` with cost `not_configured`,
the same request ID appeared on `meta`, `usage`, and `done`, and
`done.citations` contained only `S1`, the source actually cited in the
generated text. Hosted provider/embedding calls are **NOT RUN** because no
credentials were supplied.

#### Acceptance coverage

| # | Criterion | Evidence |
|---:|---|---|
| 1 | Offline deterministic path | `test_api.py`, `test_provider.py`, mock `curl -N` |
| 2 | Tenant isolation | `test_api.py::test_authenticated_tenant_is_used_for_retrieval`, Qdrant integration |
| 3 | Filters on both retrieval branches | `test_retrieval.py::test_hybrid_query_uses_two_prefetch_branches_with_tenant_filters` |
| 4 | RRF by rank, not raw score | `test_retrieval.py::test_rrf_uses_ranks_not_raw_scores` |
| 5 | Candidate pool and distinct grouping | `test_retrieval.py` hybrid/fallback tests, Qdrant integration |
| 6 | Idempotent ingestion | `test_qdrant_ingest.py::test_ingestion_is_idempotent...` |
| 7 | Version replacement and conflict | same integration test |
| 8 | Dimension/model mismatch | `test_embeddings.py`, `test_retrieval.py`, `test_qdrant_ingest.py` |
| 9 | Insufficient evidence | `test_api.py`, `test_service.py`, `test_context.py` |
| 10 | SSE framing/order/request ID | `test_api.py::test_stream_event_order...`, `test_sse.py` |
| 11 | Provider errors before/after headers | `test_api.py`, `test_provider.py` |
| 12 | Cancellation closes upstream | `test_service.py::test_client_disconnect...` |
| 13 | Semaphore release and queue wait | `test_service.py`, `test_concurrency...` |
| 14 | Actual/estimated/unknown usage | `test_usage.py`, `test_api.py` |
| 15 | Request bounds and tenant override | `test_api.py`, `test_config.py` |
| 16 | Optional Redis atomic quota | `test_quota.py`, `test_redis_quota.py` |

#### Known limitations

- The hash embedding is lexical, not semantic. Paraphrase retrieval works only
  to the extent shared lexical features and BM25 happen to align; this is not a
  semantic embedding benchmark.
- Qdrant and Redis are local single containers. The Compose `ai` profile adds
  only Qdrant; Redis remains optional and separately started.
- No hosted provider, hosted embedding, Groq, OpenAI, or network integration was
  verified without credentials.
- No incident correlation, Kafka/MySQL/lakehouse tools, autonomous actions,
  semantic cache, cross-encoder, or LLM judge.
- The app is single-process for provider concurrency and in-memory quota. The
  Redis quota adapter is atomic but not enabled by default and has no balance
  provisioning workflow.
- No production auth, TLS, HA, multi-worker deployment, tracing backend, or
  load benchmark.

---

<a id="day-12-mcp-react"></a>

### 23. Day 12: Bounded ReAct Incident Investigator and Platform MCP Tools

### Day 12: Bounded ReAct Incident Investigator and Platform MCP Tools

**Status:** Implemented and verified offline with the deterministic fixture
diagnostics backend, the deterministic mock planner, a live local Qdrant
`v1.20.3`, and a real stdio MCP subprocess. Live Kafka/MySQL adapters, hosted
LLM planning, hosted judging, and the optional Streamable HTTP transport were
**NOT RUN** because the corresponding services or credentials were not
available.

This note documents Day 12 only. The Day 11 SSE analysis endpoint remains the
grounded RAG path; Day 12 adds a separate bounded investigation path that reuses
its retriever, context builder, provider abstraction, and source attribution.

#### Scope

Included:

- A standalone read-only Platform MCP server using MCP Python SDK `2.3.0`
  (`mcp==2.3.0`).
- Exactly three diagnostic tools:
  - `get_kafka_consumer_lag(consumer_group)`
  - `inspect_mysql_locks()`
  - `get_recent_error_events(source, limit)`
- A deterministic fixture diagnostics backend and optional lazy live Kafka
  (`confluent-kafka==2.16.2`) and MySQL (`pymysql==1.2.4`) adapters behind the
  `platform` package extra.
- stdio as the default local transport and an opt-in SDK Streamable HTTP
  transport with a required static bearer token. Legacy MCP SSE is not used.
- A host-owned bounded ReAct runtime using the existing
  `ai_analyst.providers.base.LLMProvider` abstraction. No LangChain, CrewAI, or
  generic agent framework was added.
- A deterministic mock planner for offline tests/demo and a provider-backed
  planner for a configured hosted model.
- A deterministic 20-case RAG evaluation harness with separate faithfulness,
  answer-relevance, and context-relevance scores and a 17/20 gate.

Explicitly absent:

- Arbitrary SQL, shell, filesystem, write, restart, deployment, or mutation
  tools.
- An Iceberg metrics tool. No safe metrics adapter exists in the repository, so
  it was omitted rather than invented.
- Autonomous remediation. Report next checks are suggestions; nothing executes
  them.
- A production OAuth identity provider, multi-tenant shared database isolation,
  HA, TLS, benchmarking, or hosted-model quality claims.
- A 50-case RAG suite or composite threshold. No such suite exists in this
  repository.

#### Flow

```text
authenticated incident request
  |
  +-- existing RunbookRetriever (tenant-scoped Qdrant dense + BM25)
  +-- existing assemble_context (bounded runbook evidence, source IDs)
  |
  +-- ReActRuntime (host owns policy)
  |     +-- tool discovery over MCP
  |     +-- registered-name allowlist + JSON Schema validation
  |     +-- 5 attempted-hop cap
  |     +-- one shared 15-second monotonic deadline
  |     +-- duplicate name + canonical-arguments suppression
  |     +-- per-tool timeout, output truncation
  |     +-- redacted telemetry only
  |
  +-- MCP client (in-process test client or stdio subprocess)
  |     +-- Platform MCP server
  |           +-- fixed read-only adapters
  |           +-- fixture or live backend
  |
  +-- structured observations
  +-- evidence IDs E1..En, source timestamps, runbook IDs S1..Sn
  +-- final report: summary, findings, root-cause status, uncertainty,
      suggested next checks
```

The MCP protocol is the tool boundary, not the orchestration or authorization
layer. The host runtime enforces the allowlist, budgets, duplicate suppression,
argument validation, truncation, and final-report policy even though the MCP
server also annotates tools as read-only.

#### Platform MCP server

Entry points:

```bash
cd services/ai-analyst
uv run ai-analyst-mcp --transport stdio
# Optional HTTP requires PLATFORM_MCP_HTTP_AUTH_TOKEN:
uv run ai-analyst-mcp --transport streamable-http
```

The server is built with the SDK v2 high-level `MCPServer`; tests use the
in-process `Client(MCPServer)` API. The stdio test launches a real subprocess
with `StdioServerParameters` and calls a tool through the client.

Tool contracts are bounded Pydantic models. The runtime also discovers the
server's generated JSON Schemas and validates every planner argument object
with `jsonschema` Draft 2020-12, forcing
`additionalProperties: false` for runtime dispatch. This second validation is
host policy, not a substitute for MCP's shape validation.

The server advertises `additionalProperties: false` on all three generated
schemas and rejects undeclared argument keys in an inbound middleware before
dispatch. That guard is necessary because the SDK's generated argument model
ignores unknown keys; a direct MCP client must not be able to send `sql` and
have it silently dropped.

##### Tool boundaries

| Tool | Allowed input | Returned data | Hard bounds |
|---|---|---|---|
| `get_kafka_consumer_lag` | One non-empty identifier, max 128 chars, allowlisted consumer group | Group state, member count, partition offsets/lag, observation time, source metadata | 50 partitions, 12,000 output chars, per-tool timeout |
| `inspect_mysql_locks` | No arguments | Fixed `information_schema.innodb_trx` metadata: transaction ID, state, start/wait times, row counts, observation time, source metadata | 25 rows, 12,000 output chars, per-tool timeout |
| `get_recent_error_events` | Explicit static source enum plus configured subset; limit 1–100 | Event ID, event type, event timestamp, observation time, source metadata. No event payload. | 100 rows, 12,000 output chars, per-tool timeout |

Error sources are currently `checkout-api`, `payment-api`, and
`ingestion-service`; the process may restrict the configured subset. Consumer
groups are configured through
`PLATFORM_MCP_ALLOWED_CONSUMER_GROUPS`. Unknown names, unknown sources, empty
groups, oversized groups, and out-of-range limits fail validation or
authorization before the adapter executes.

The MySQL query is a fixed constant over `information_schema.innodb_trx`; it
does not return `trx_query` or parameters. It starts a read-only transaction.
The deployment must use a restricted read-only database account; that account
policy is configuration, not something the Python process can prove. The
repository's Compose MySQL has `performance_schema` disabled, which is why the
fixed query does not use `performance_schema.data_locks`.

The error-event query is a fixed constant over the existing `events` table,
filtering `source` and a fixed set of error-like `event_type` patterns. It
never returns the `payload` column and does not accept SQL fragments.

The fixture backend reads `data/diagnostics/fixture.json`. It exists for
offline tests and demos, not as evidence about a real incident. The live
backend is selected with `PLATFORM_MCP_BACKEND=live`; imports are lazy and
fail with `dependency_unavailable` if the optional packages are missing.
Live Kafka/MySQL behavior was not exercised without running services.

##### Transport, authorization, and timeouts

- stdio is the default local/Inspector path. The host launches one subprocess
  for one investigation and closes the client session at the end.
- Streamable HTTP is available through the SDK's HTTP app and
  `run_streamable_http_async`. It is not legacy MCP SSE. It requires a bearer
  token of at least 16 characters; the built-in verifier is a local static
  token, not OAuth or a production identity provider. The HTTP path was not
  run end-to-end.
- The server process is launched with a trusted `PLATFORM_MCP_SCOPE_TENANT`.
  Tenant IDs are not tool arguments and are not accepted from the model.
- Server per-tool timeout defaults to 4 seconds. The runtime uses the remaining
  shared deadline and a default 3-second per-tool cap, so no call can reset the
  run clock.
- Tool row/partition/output caps are applied adapter-side and again on the
  final mapping before returning.
- The server uses `ToolError` with safe categories such as
  `not_authorized`, `dependency_unavailable`, `tool_timeout`, and
  `diagnostic_error`. It does not return raw driver exception messages.

Read-only MCP annotations are advertised, but the runtime does not rely on
them for authorization. The static host allowlist, fixed adapters, and
schema validation remain authoritative.

#### Bounded ReAct runtime

##### Planning

`ProviderReActPlanner` sends one strict JSON decision request through the
existing streaming provider interface. It reuses the Day 11 context's bounded,
source-attributed user message but replaces the old "no tools" system policy
with the Day 12 read-only planner policy. Runbook evidence, tool observations,
and incident fields are explicitly labeled untrusted data. Embedded
instructions are not executed.

The deterministic `MockReActPlanner` selects only discovered tools and always
produces a conservative, evidence-limited report. It never confirms a root
cause from correlation alone.

The planner may return exactly one of:

```json
{"thought":"...","tool":"registered_name","arguments":{...}}
```

or:

```json
{
  "thought":"...",
  "report":{
    "summary":"...",
    "root_cause_status":"confirmed|not_confirmed|unknown",
    "findings":[{"statement":"...","evidence_ids":["E1"],"confidence":"low"}],
    "uncertainty":["..."],
    "suggested_next_checks":["..."]
  }
}
```

Malformed JSON, extra fields, both/neither decision forms, an empty decision,
oversized output, or schema-invalid output is a planner error. There are no
retries.

##### Host-owned limits

| Boundary | Default | Enforcement |
|---|---|---|
| Attempted tool hops | 5 | Counted before unknown, invalid, duplicate, failed, or successful dispatch; a sixth proposal is blocked and recorded as `hop_budget_exhausted` |
| Shared deadline | 15 s | One monotonic deadline covers discovery, planner calls, and tool calls; per-hop timers are never reset |
| Per-tool timeout | 3 s runtime, 4 s server | `asyncio.timeout` around the client call plus adapter timeouts |
| Tool output | 4,000 chars observation preview; 12,000 chars server payload | Truncation is explicit; retry is not attempted |
| Prompt | 24,000 chars | Provider planner truncates with an explicit host marker; the run records truncation |
| Tools | 8 max discovered; static allowlist of 3 | Extra discovered names are ignored; unknown proposed names are denied without fuzzy matching |

A repeated name plus canonically serialized arguments is blocked before
dispatch. Distinct arguments for the same tool are allowed. The runtime never
passes free-form SQL, shell, tenant IDs, or arbitrary URLs to a tool.

##### Status and report policy

Structured observations use explicit statuses: `ok`, `invalid_arguments`,
`unknown_tool`, `duplicate_call`, `tool_timeout`, `tool_error`,
`tool_unavailable`, `hop_budget_exhausted`, and `deadline_exceeded`. An empty
result list is `ok` with message `no matching data`; a dependency failure is
not converted into empty success.

Run status is one of `completed`, `incomplete`, `timeout`, `planner_error`, or
`toolbox_error`. Timeout, planner failure, toolbox failure, and exhausted
budget always produce a non-empty fallback report with uncertainty and safe
next checks, never an empty success.

Final report rules enforced by the runtime:

- Evidence references are host-owned. Tool evidence receives `E1..En` and
  retains the observation timestamp; runbook evidence retains `S1..Sn` and the
  retrieval timestamp.
- A finding citing an evidence ID that was not observed rejects the final
  report and produces a fallback report.
- A `confirmed` root cause requires a high-confidence finding citing at least
  one successful diagnostic tool observation with usable data. A no-data result
  is still recorded, but it cannot support confirmation. Runbook context alone
  is not enough.
- High-confidence findings without successful tool evidence are downgraded.
- All report text is bounded and redacted; the report always includes
  uncertainty and suggested next checks.
- The runtime does not execute next-check text.

The runtime cannot semantically prove every sentence, so an overclaim that is
neither `confirmed` nor flagged by a judge remains a model-quality risk. The
bounded policy and evidence citation checks reduce, but do not eliminate, that
risk.

#### RAG evaluation regression harness

The harness is deterministic and offline by default:

```bash
cd services/ai-analyst
uv run python -m ai_analyst.evaluation
# same code path for a hosted judge, without retries:
uv run python -m ai_analyst.evaluation --judge provider
```

Case fixtures are in `data/eval/cases.json`; reviewed fixture judge outputs are
in `data/eval/judge_outputs.json`.

Each case has a case ID, question, retrieved chunks with IDs, answer, expected
relevant IDs, required facts, optional forbidden claims, and a scenario tag.
The suite contains 20 cases covering normal operation plus missing evidence,
irrelevant retrieval, unsupported claims, prompt injection in retrieved text,
and conflicting telemetry.

The strict judge output has bounded integer scores for faithfulness, answer
relevance, and context relevance; an unsupported-high-impact-claim flag and
text; a concise rationale; and cited chunk IDs. Malformed JSON, missing fields,
extra fields, out-of-range scores, unknown chunk IDs, provider failure, and
timeout are invalid or inconclusive. The harness rejects a final report that
cites unknown evidence.

Gate policy:

- faithfulness must be at least 4/5;
- an unsupported high-impact claim fails regardless of other scores;
- at least 17 of 20 cases must pass;
- any inconclusive case prevents the gate from passing;
- answer relevance and context relevance are reported separately and do not
  replace the faithfulness gate.

Observed deterministic result:

```text
case_count=20 passed=17 failed=3 inconclusive=0 gate_passed=true
average_faithfulness=4.55
average_answer_relevance=4.60
average_context_relevance=4.30
```

The three designed failures are the unsupported-claim case, the
prompt-injection-followed case, and the conflicting-telemetry case that selects
one side without acknowledging the conflict.

This fixture judge is a regression harness, not a hosted-model quality claim.
The provider judge uses the existing provider adapter and is covered by mocked
tests only. The repository has no existing 50-case suite and no composite
threshold to preserve; the 17/20 gate and the separate relevance scores are
new and explicit.

#### Security and redaction

- No tool accepts SQL, shell commands, filesystem paths, arbitrary URLs, or
  tenant IDs.
- Kafka/MySQL adapters use fixed operations and allowlists. Error-event output
  excludes the payload column.
- Live credentials come from environment configuration only. No credentials
  are accepted as tool arguments or from model output.
- Logs contain run/correlation IDs, tenant hashes, tool names, statuses,
  latency, hop counts, and durations. They do not contain raw prompts, tool
  payloads, or secrets.
- Redaction covers common bearer tokens, `sk-` keys, AWS access-key IDs,
  key/value token patterns, e-mail addresses, and sensitive mapping keys such
  as token, password, secret, authorization, content, payload, evidence,
  messages, and prompt.
- Redaction is pattern/key based, not a general DLP engine. Unlisted secret
  formats and unstructured PII can pass through; false positives and negatives
  are possible. This is defense in depth around narrow tool fields, not a
  guarantee.

The MCP process is bound to one configured tenant for this local increment.
The SQL diagnostic queries do not add a tenant predicate because the existing
`events` schema has no tenant column. A shared multi-tenant deployment would
need a trusted tenant/resource enforcement layer outside the model. That is a
documented limitation, not an implemented SaaS isolation claim.

#### Verification evidence

Environment:

```text
Python 3.14.8 (project requires >=3.11)
uv with committed uv.lock
mcp 2.3.0
jsonschema 4.26.0
Qdrant qdrant/qdrant:v1.20.3 (live host smoke and optional integration)
Redis redis:7.4.2-alpine (optional Day 11 quota integration)
fixture diagnostics backend
mock planner
mock provider for ordinary tests
```

Commands and observed results on 2026-12-04:

```bash
cd services/ai-analyst
uv sync --extra dev
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q -m 'not integration'
uv run pytest -q -m integration
uv run pytest -q
```

```text
ruff format --check: PASS (68 files already formatted)
ruff check: PASS
mypy: PASS (44 source files)
offline suite: 121 passed, 4 deselected
integration subset: 4 passed
full suite with Qdrant and Redis: 125 passed
```

The 4 integration tests are the existing Day 11 Qdrant and Redis tests and were
passed with live local containers. The default offline suite includes the new
MCP in-process tests, stdio subprocess smoke, ReAct tests, redaction tests, and
evaluation tests. New tests require no Kafka, MySQL, Flink, Qdrant, MinIO,
Trino, Redis, or hosted LLM.

A real host-run stdio smoke used Qdrant, the local corpus, the fixture
diagnostics backend, and the mock planner:

```text
status=completed, hops=3, dispatched=3, timed_out=false
retrieval_mode=hybrid, degraded=false
context sources S1..S3
observations: get_recent_error_events ok E1,
              get_kafka_consumer_lag ok E2,
              inspect_mysql_locks ok E3
root_cause_status=not_confirmed
evidence count=6 (3 runbook + 3 tool)
```

The MCP server was a real `python -m ai_analyst.platform_mcp` stdio subprocess,
not an in-process shortcut.

##### Not run

- Live Kafka and MySQL diagnostic queries: **NOT RUN**. No running services
  or restricted credentials were used.
- Hosted OpenAI-compatible planner and judge: **NOT RUN**. No credentials.
- Streamable HTTP transport end-to-end: **NOT RUN**. The SDK path and static
  bearer configuration are implemented and unit-constructed only.
- A semantic retrieval-quality benchmark or production load test: **NOT RUN**.
- The 20 RAG cases are synthetic and use precomputed fixture judge outputs;
  this is not evidence that a hosted judge is calibrated.

#### Acceptance coverage

| # | Criterion | Evidence |
|---:|---|---|
| 1 | Three read-only tools, no generic SQL/shell | `test_platform_mcp.py` discovery/contract tests |
| 2 | Valid/invalid arguments for each tool, including undeclared keys | `test_platform_mcp.py` |
| 3 | In-process MCP discovery and calls | `test_platform_mcp.py` |
| 4 | Real transport smoke | `test_mcp_transport.py` stdio subprocess |
| 5 | Unknown tools never reach a handler | `test_platform_mcp.py`, `test_react_runtime.py` |
| 6 | ReAct final with zero tools | `test_react_runtime.py::test_final_with_zero_tools` |
| 7 | Successful tool evidence | `test_successful_tool_call_and_evidence_id` |
| 8 | Invalid arguments and unknown tools | `test_invalid_arguments_never_reach_tool`, `test_unknown_tool_never_reaches_toolbox` |
| 9 | Repeated-call block | `test_repeated_identical_call_is_blocked` |
| 10 | Exactly five hops and sixth blocked | `test_exactly_five_attempted_hops_and_sixth_blocked` |
| 11 | Shared deadline | `test_shared_deadline_is_not_reset_per_operation`, `test_deadline_expiry_before_final_report` |
| 12 | Tool failure and no empty success | `test_tool_error_is_preserved_and_report_is_graceful` |
| 13 | Truncation and incomplete report | `test_large_observation_is_truncated_and_marked`, `test_planner_error_returns_incomplete_report` |
| 14 | Confirmation requires tool evidence | `test_confirmed_root_cause_with_only_runbook_evidence_is_downgraded` |
| 15 | 20 synthetic cases and required categories | `test_evaluation.py`, `data/eval/cases.json` |
| 16 | 16/20 fails, 17/20 passes | `test_gate_fails_at_16_of_20`, `test_fixture_gate_passes_at_17_of_20` |
| 17 | Unsupported high-impact claim fails | `test_unsupported_high_impact_claim_fails_even_at_faithfulness_5` |
| 18 | Invalid output and timeout never pass | `test_invalid_judge_output_is_inconclusive_not_a_pass`, `test_judge_timeout_is_inconclusive_not_a_pass` |
| 19 | Redaction tests and limits | `test_redaction.py` |
| 20 | Existing RAG path remains intact | Day 11 tests included in the 125-test run |

#### Known limitations

- The fixture backend proves protocol and policy behavior, not the correctness
  of Kafka or MySQL telemetry.
- Live adapters are lazy optional dependencies. After `uv sync --extra dev`,
  install `uv sync --extra dev --extra platform` to make them importable.
- The Kafka Admin `list_consumer_group_offsets` call is wrapped in a bounded
  thread operation; cancellation is bounded at the client and runtime layers,
  but Python cannot forcibly stop a thread already inside the client.
- The MySQL adapter requires the expected `events` table and `innodb_trx`
  metadata. A read-only account is a deployment requirement not proven here.
- The static HTTP bearer is not OAuth and the MCP process is single-tenant
  local configuration. No shared multi-tenant tenant predicate exists in the
  SQL diagnostics.
- The runtime's evidence checks are structural and policy-based; they do not
  prove the semantic truth of every report sentence.
- The RAG gate is synthetic and fixture-judged. It protects regression behavior
  and edge-case handling, not hosted-model accuracy.
- No production benchmark, semantic embedding, cross-encoder, vector database
  change, Kafka/Flink deployment, MySQL schema redesign, or Kubernetes work is
  included.

---

<a id="ai-investigation-workflow"></a>

### 24. AI Investigation Workflow

### AI Investigation Workflow

**Status:** Implemented and tested as a deterministic, dependency-injected
state machine in `services/ai-analyst/ai_analyst/workflow.py`. It is not yet
wired to the Java incident API, Rust MCP gateway, hosted LLM, Qdrant, or
Langfuse. Those adapters are injected by the caller and are not implemented in
this increment.

#### 1. Explicit state graph

The engine records these states in order and in a redacted trace:

```text
INCIDENT_CREATED → COLLECT_INITIAL_EVIDENCE → BUILD_HYPOTHESES
→ SELECT_DIAGNOSTICS → REQUEST_REMOTE_INSPECTION → ANALYZE_OBSERVATIONS
→ COLLECT_MORE_EVIDENCE → ROOT_CAUSE_ASSESSMENT → PROPOSE_REMEDIATION
→ POLICY_EVALUATION → HUMAN_APPROVAL → AUTHORIZED_EXECUTION
→ POST_EXECUTION_VERIFICATION → RESOLUTION_ASSESSMENT → COMPLETE
```

Short-circuit states (deny, insufficient evidence, no approval, no grant) go
straight to `COMPLETE` with a corresponding `ResultStatus`.

#### 2. Evidence and hypotheses

`Evidence` is typed as fact, inference, assumption, recommendation, tool
output, or verification. Tool output is always marked untrusted. Instruction-like
lines in tool output are replaced with `[FILTERED_UNTRUSTED_INSTRUCTION]` before
the text can enter a prompt.

Every `Hypothesis` carries description, supporting and contradicting evidence
IDs, confidence, missing information, and a recommended next diagnostic. The
engine can conclude `insufficient_evidence`; it never fabricates observations.

Only allowlisted R0 diagnostics may be requested. The number of inspection hops
is bounded (default 6, hard cap 6).

#### 3. Mandatory boundaries

- **Policy** is a separate port. A missing policy port fails closed with DENY.
- **Approval** is a separate port. The proposer can never approve their own
  proposal; self-approval raises a validation error.
- **Grant** minting is a separate protected port. The engine never signs a
  grant; a missing or mismatched grant blocks execution.
- **Execution** is a separate port and is only called after policy, approval
  (when required), and an exact grant digest match.
- **Verification** is explicit. A command result of `ok` is not resolution;
  without separate verification evidence the result is `unresolved`.

`REQUIRE_ADDITIONAL_EVIDENCE` and `REQUIRE_APPROVAL` stop the workflow without
execution. No AI approval tool exists.

#### 4. Trace redaction

Every trace event passes through `redact_trace_data`, which redacts keys such as
`password`, `token`, `secret`, `authorization`, `api_key`, and `_key` suffixes,
including nested dictionaries and lists. Trace events carry state, code, and
bounded structured data only — no raw prompts or diagnostic payloads.

#### 5. Trace export

`ai_analyst.tracing` provides W3C `traceparent` parsing and generation,
redacted bounded span attributes, a bounded local exporter with a pluggable
sink, and JSON Lines export. No network egress happens. A `WorkflowTracer`
attached to the engine records one span per state transition, and a test proves
the exported JSONL carries no proposer identity or secrets.

#### 6. Tests and commands

```bash
cd services/ai-analyst
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q -m 'not integration'
```

Result: **149 passed, 4 deselected**. Of those, 15 are workflow tests
covering the full allow path, approval and separation of duties, missing or
mismatched grants, deny and additional-evidence paths, insufficient evidence,
prompt-injection filtering, diagnostic allowlisting and hop bounds, trace
redaction, the full state sequence, and strict proposal validation.

No hosted LLM, Qdrant, Kafka, MySQL, or root privilege was used.

#### 7. FastAPI endpoint

`POST /v1/operations/investigate` runs the engine with fixture ports in the
existing FastAPI app:

- tenant identity comes only from the bearer token; a body-level tenant is
  rejected by the strict model;
- diagnostics are allowlisted R0 operations;
- risk policy is R0 allow, R4 deny, R1/R2 require more trusted facts when
  scarce, R3 require approval;
- the approval port rejects self-approval and returns an opaque grant reference
  only after an approved, digest-matching decision;
- execution success is reported as `unresolved` unless a separate verification
  port returns evidence;
- the response is labelled `fixture_ports: true` and includes the redacted trace.

Seven endpoint tests cover authentication and tenant binding, awaiting
approval, approved execution with verification, self-approval, R4 denial,
unverified execution, allowlist rejection, and prompt-injection filtering.

#### 8. Remaining work

- Adapters that connect the workflow to the Java incident API, the Rust MCP
  gateway, a real policy engine, an authenticated approval service, and a
  protected signing authority.
- Persistent workflow state across process restarts.
- Qdrant-backed RAG and a real Langfuse/OTel collector adapter; the local
  exporter is not a hosted integration.
- End-to-end fixture run from incident creation through verification.

---

<a id="r3-mcp-remote-operations"></a>

### 25. R3 — MCP Remote-Operation Gateway

### R3 — MCP Remote-Operation Gateway

**Status:** Implemented and tested on loopback as a Rust stdio JSON-RPC gateway
over the authenticated control API. It is not the Day 12 Java Platform MCP
server and does not execute host diagnostics. There is no operator UI, approval
minting, delivery receipt, or hosted-model integration in this increment.

#### 1. Contract

`agent-mcp` speaks versioned JSON-RPC 2.0 over line-delimited JSON:

```text
initialize   -> protocolVersion, tools capability, serverInfo
ping         -> {}
tools/list   -> allowlisted tool definitions
tools/call   -> {"content":[{"type":"text","text":...}],"isError":false}
```

Every request line returns exactly one response line. The server supports only
the methods above; anything else is a JSON-RPC error.

Allowlisted tools:

```text
control.evaluate
control.submit
control.prepare_dispatch
control.dispatch
control.get_job
control.reconcile
control.record_result
control.cancel
```

There is no shell, SQL, path, file, restart, or arbitrary-command tool. The tool
list is generated from the same constant used for dispatch, so an undocumented
tool cannot be called.

#### 2. Trust boundaries

- The bearer token and tenant are fixed in `McpGateway::new`; a tool argument
  cannot change them. A `tenant_id` argument naming a different tenant is
  rejected before any API call.
- Approvals are accepted only as externally produced signed JSON in the
  `approval` argument. The gateway never issues an approval and cannot be used
  as an approval authority. A forged object is rejected by the API server's
  grant/approval binding.
- `resolution` and `status` are enums checked locally before the RPC; there is
  no requeue or retry path.
- Every tool result passes through `agent_redaction::Redactor::redact_json`
  before it reaches MCP content, a trace, or a log.
- The API client is behind a tokio mutex; tool calls are serialized per gateway
  instance rather than sharing a mutable tonic client unsafely.

#### 3. Proposal and remediation flow

`control.evaluate` is the read-only proposal step: it returns the policy effect
and reason without creating a job. `control.submit` is the only creation step,
and it binds the exact host, agent, job, operation, version, parameter hash, and
playbook version. `control.prepare_dispatch` exposes the signed grant envelope,
`control.dispatch` sends it to a connected session, and `control.reconcile`
resolves an uncertain send to a terminal state. This is a proposal → authorized
submission → dispatch → explicit resolution flow; it does not autonomously
approve or remediate.

#### 4. Tests

```text
agent-mcp          3 tests
Full workspace   202 passed, 0 failed
```

Coverage:

- `initialize` and `tools/list` return the versioned contract and only the
  allowlisted tools; a shell tool is rejected;
- a tool cannot override the tenant and a forged approval is rejected by the
  API;
- an end-to-end submit → dispatch → get → reconcile flow works through the
  gateway against the authenticated API on loopback.

No hosted model, real MCP client, external service, or root privilege was used.

#### 5. Remaining risks

- This is a custom line-delimited JSON-RPC transport, not the full MCP spec
  (no stdio content-length framing, resources, prompts, or sampling).
- Tool input schemas are permissive objects; field validation is manual.
- Redaction is best-effort text/JSON redaction, not a data-loss-prevention
  boundary.
- Tool calls have no per-caller rate limit, budget, or audit sink.
- Dispatch does not wait for an agent receipt; an uncertain send is reported
  and must be reconciled explicitly.
- No load, fault-injection, or multi-client test was run.

## Part IV — Execution Plane

What runs on or next to the managed host: the unprivileged node agent, mTLS transport and enrollment, the durable journal, the local grant gate, the runner/serve loop, the helper boundary, certificate enforcement, deployment artifacts, and operational telemetry.

---

<a id="agent-foundation"></a>

### 26. Agent Foundation (Phase 1)

### Agent Foundation (Phase 1)

**Status:** Implemented and tested for the locally verifiable parts. The real
privileged helper, a distributed control plane, and production deployment are
not part of this phase.

#### 1. Module boundaries

```text
apps/node-agent            CLI: one-shot diagnostics, status, serve loop
crates/agent-config        strict versioned config + env overrides + token file
crates/agent-observability bounded redacted recorder + JSON logger
crates/agent-core          request validation, local policy, timeout, output bound
crates/agent-policy        deterministic R0 allowlist
crates/agent-diagnostics   bounded /proc and statvfs collectors, typed snapshots
crates/agent-protocol      typed operation registry and result envelope
crates/agent-runner        connect -> verify -> execute -> report loop
crates/agent-transport     gRPC/mTLS transport and assignment boundary
crates/agent-gate          local grant verification and assignment execution
```

Future phases add identity/PKI (already present), policy/approval (present as
libraries), and the privileged helper (protocol present, real root service not
implemented).

#### 2. Configuration

`agent-config` loads a bounded JSON document (`schema_version = 1`), applies an
allowlist of `OPS_AGENT_*` environment overrides, and validates every field:

- identifiers via `agent_contracts::validate_id`;
- `https://` control endpoint only;
- 64-character lowercase hex trusted grant key;
- `max_concurrent_jobs` 1–32, `max_results_per_session` 1–10 000;
- heartbeat 1 s–10 min; reconnect initial ≤ max ≤ 5 min;
- diagnostics must be registered R0 operations.

Unknown fields, missing fields, unknown overrides, and out-of-range values fail
with stable codes. The enrollment token is read separately from its file,
returned as `SecretToken`, and redacted from `Debug`.

#### 3. Logging and shutdown

`agent-observability::JsonLogger` writes one bounded JSON line per event to a
caller-supplied sink. Fields are redacted before serialization; a record over
16 KiB is replaced with a bounded marker. It is not `tracing`/OTel.

`node-agent serve` stops on Ctrl-C/SIGTERM with exit code 0. `status` is a
one-shot command with no network access.

#### 4. Bounds

- one assignment at a time in the runner; bounded mpsc channel;
- bounded message size (1 MiB), output (64 KiB), config (64 KiB), log line
  (16 KiB), event ring (1 000), certificate registry (10 000), playbook registry
  (10 000);
- per-operation timeouts from the versioned registry;
- max hops in the AI workflow and bounded diagnostics allowlist.

#### 5. Health/status

`node-agent status --config <path>` prints a redacted JSON document with the
service version, validated configuration summary, the six R0 operations, and
`privileged_operations: false`. It does not claim a live control-plane
connection.

#### 6. systemd

`deploy/systemd/ops-agent.service` runs as `ops-agent` with
`NoNewPrivileges`, strict filesystem protection, syscall filtering, and bounded
memory/CPU. `ops-helper.{socket,service}` are templates for a future root
helper. They pass `systemd-analyze verify` syntax checking (apart from the
expected missing-binary warning) but are **not installed or runtime tested**.

#### 7. Tests

```text
cargo fmt --all -- --check                            PASS
cargo clippy --workspace --all-targets -- -D warnings PASS
cargo test --workspace                               239 passed, 0 failed
```

Phase 1 additions: `agent-config` 7 tests, JSON logger 4 tests, `node-agent`
4 unit tests, and a `serve` end-to-end test that runs the real binary against a
loopback mTLS transport with real config/TLS/token files, dispatches one
authorized R0 job, and verifies a successful exit plus `succeeded` in both the
control store and the agent journal. The pre-existing 5 CLI integration tests
still pass.

#### 8. Resource measurements

Environment:

```text
Host:     Arch Linux, Intel Core i3-10110U (4 logical CPUs), 7 735 MiB RAM
Toolchain Rust 1.99.0, Cargo 1.99.0, Python 3.14.8
Profile:  cargo build (debug)
Method:   remote-agent/scripts/measure-resources.py (one child per run,
          ru_maxrss/CPU from getrusage)
          remote-agent/scripts/measure-serve-idle.py (samples /proc RSS and
          CPU ticks for 8 s, then SIGTERM)
```

One-shot CLI (`node-agent --operation <op>`):

```text
peak RSS: 12 664 – 12 908 KiB (~12.4–12.6 MiB) across the six R0 operations
wall:     2.2 – 5.1 ms
exit:     0
```

Idle `serve` in reconnect backoff against a closed local endpoint:

```text
RSS median/peak: 10 396 KiB (~10.2 MiB) over 16 samples
CPU average:     0.0 % over 8 s
SIGTERM exit:    0 (graceful)
network:         not measured per process
```

These measurements are below the 40 MiB and 1 % initial targets, but they are
**not** a claim about a loaded agent or a remote VPS: there is no concurrent
job load, no long-running soak, and no per-process network measurement. The
targets remain targets, not guarantees.

#### 9. Known limitations

- `serve` now sends heartbeats at the cadence returned by `ServerHello` and
  counts acknowledgements; the loopback runner test asserts at least one ack.
  The serve path is tested for one session; a long-running reconnect storm is
  not.
- The grant verifier is recreated per connection, so replay memory does not
  survive a reconnect (grants are short-lived and single-use).
- Certificate rotation, agent updates, and fleet coordination are later phases.
- No privileged operation exists, so the helper boundary has only a mock
  backend.
- The systemd units are templates and have not been installed.

---

<a id="day-13-remote-agent-foundation"></a>

### 27. Day 13 — Remote Agent Foundation (R0 Diagnostics)

### Day 13 — Remote Agent Foundation (R0 Diagnostics)

**Status:** Implemented and tested locally; network transport, enrollment,
privileged helper, control plane, policy service, approvals, grants, and MCP
gateway integration are not implemented.

#### 1. Why this increment

The repository before this increment contained:

- Java 21 bounded ingestion, MySQL persistence, Redis admission limiting, Kafka
  producer/consumer boundaries, Flink 2.0 detection, and the Iceberg/Trino
  lakehouse slice.
- A Python AI analyst with tenant-scoped Qdrant retrieval, a bounded ReAct
  runtime, three read-only Platform MCP diagnostics, and a deterministic RAG
  evaluation gate.
- No Rust remote agent, machine identity, gRPC transport, privileged helper,
  operation registry, policy engine, approval service, signed grant, job state
  machine, control-plane API, or MCP gateway for remote operations.

The remote operations subsystem is the largest missing security boundary. This
increment starts with the smallest independently testable piece: a typed,
unprivileged, read-only agent core that cannot become a generic command runner.
It does not claim to be a deployable remote agent yet.

#### 2. Scope and boundaries

```text
node-agent CLI
  -> request validation
  -> registered operation lookup
  -> local R0 allowlist
  -> bounded diagnostics collector
  -> timeout + output bound
  -> structured OperationResult JSON
```

There is no network listener, outbound connection, enrollment, root helper, or
remote control plane in this increment. The agent is a local process that a
future transport can call.

##### Implemented

- Versioned typed protocol in `remote-agent/crates/agent-protocol`.
- Local deterministic policy in `remote-agent/crates/agent-policy`.
- Bounded Linux diagnostics in `remote-agent/crates/agent-diagnostics`.
- Shared execution core in `remote-agent/crates/agent-core`.
- Offline CLI in `remote-agent/apps/node-agent`.
- Unit and CLI integration tests.

##### Deliberately not implemented

- gRPC/Tonic, Protobuf, TLS 1.3, mTLS, enrollment tokens, certificate rotation,
  heartbeats, reconnection, and bounded channels.
- Privileged helper, Unix-domain socket, local grant validation, and R1-R4
  operations.
- Durable job journal, duplicate detection, cancellation, and result
  acknowledgement.
- Central policy, approval workflows, signed execution grants, and audit.
- MCP remote-operation tools and control-plane REST APIs.
- OpenTelemetry, Langfuse, and production telemetry redaction.

#### 3. Operation registry

Only six R0 read-only host diagnostics are registered:

| Operation | Version | Inputs | Bound |
|---|---:|---|---|
| `host.cpu.inspect` | 1 | none | 2 s, 64 KiB |
| `host.memory.inspect` | 1 | none | 2 s, 64 KiB |
| `host.disk.inspect` | 1 | none | 2 s, 64 KiB |
| `host.filesystem.inspect` | 1 | none | 2 s, 64 KiB |
| `host.network.inspect` | 1 | none | 2 s, 64 KiB |
| `host.uptime.inspect` | 1 | none | 2 s, 64 KiB |

Each definition carries:

- stable operation ID and version,
- risk class (`R0`),
- description,
- timeout,
- maximum output bytes,
- idempotency flag,
- approval requirement,
- verification note.

The registry is a closed Rust enum. Unknown names are parsed as `None`; there is
no fuzzy matching, prefix matching, or fallback command.

#### 4. Local policy

`LocalPolicy` is deterministic and versioned as `local-r0-v1`.

It denies:

- an unsupported operation version,
- an operation absent from the local allowlist,
- any operation whose risk class is above R0,
- any operation requiring approval,
- any request carrying arguments for an operation that accepts none.

The policy is enforced even if a future central policy is unavailable. Central
policy and local policy are both required; local restrictions are not replaced
by a successful central decision.

This is not an OPA implementation. The decision shape is intentionally
compatible with a future policy service, but no OPA integration exists.

#### 5. Diagnostics and bounds

Collectors use structured Linux sources:

- `/proc/loadavg` and `std::thread::available_parallelism` for CPU/load.
- `/proc/meminfo` for memory counters.
- `statvfs("/")` for root filesystem capacity.
- `/proc/mounts` for mounted filesystems.
- `/proc/net/dev` for interface counters.
- `/proc/uptime` for uptime and idle time.

Safety properties:

- Fixed paths only; no caller-supplied path.
- Each file read is capped at 64 KiB.
- Mount and interface lists are capped at 32 entries and report truncation.
- The result is rejected if its serialized JSON exceeds 64 KiB.
- Diagnostic errors return `execution_error`; timeouts return `timeout`.
- No shell interpretation, arbitrary SQL, write, restart, or deployment path.

The operation timeout bounds the caller. A blocking `/proc` read is short-lived;
a future operation that can block indefinitely must use a real cancellation or
subprocess-kill path, not only `tokio::time::timeout`.

#### 6. Protocol and failure behavior

`OperationRequest` contains:

```json
{
  "request_id": "local-1",
  "operation_id": "host.memory.inspect",
  "operation_version": 1,
  "arguments": {}
}
```

`OperationResult` contains:

- request and operation identity,
- status,
- local policy decision and policy version,
- observation timestamp in Unix milliseconds,
- duration in milliseconds,
- optional data,
- truncation flag,
- optional structured error.

Statuses:

```text
ok
denied
invalid_arguments
unsupported
timeout
error
```

Error codes:

```text
unknown_operation
unsupported_version
invalid_arguments
policy_denied
timeout
execution_error
output_too_large
```

A denied, invalid, unsupported, timed-out, or failed request never becomes an
empty success.

#### 7. Security analysis

| Threat | This increment |
|---|---|
| Arbitrary shell/SQL | No such operation or argument exists. |
| Unknown operation confusion | Closed enum; no fuzzy matching. |
| Privilege escalation | No privileged operation or helper is present. |
| Cross-tenant access | No tenant or network input exists yet; future transport must bind tenant from authenticated machine identity. |
| Unbounded output | File reads, lists, and final JSON are bounded. |
| Unbounded time | Registry timeout enforced at the caller. |
| Prompt injection through telemetry | Telemetry is returned as structured data; no model consumes it in this increment. |
| Secret leakage | Collectors return host counters and mount/interface metadata, not process arguments, environment, file contents, or credentials. |
| Agent impersonation | Not addressed yet; enrollment and mTLS are future work. |
| Replay/duplicate jobs | Not addressed yet; job IDs, nonces, and journals are future work. |

The agent does not run as root. It is not installed as a service in this
increment, so no systemd sandboxing claim is made. A future service unit must be
tested against the actual host before claiming any sandbox setting works.

#### 8. Verification evidence

Environment:

```text
Rust 1.99.0 (2026-09-28)
Cargo 1.99.0
Linux
No network service, root privilege, or credential used
```

Commands and observed results on 2026-12-04:

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Observed:

```text
cargo fmt --check: PASS
cargo clippy -D warnings: PASS
cargo test --workspace: 32 passed, 0 failed
```

Test groups:

| Area | Tests |
|---|---:|
| Protocol names, risk classes, argument rejection, request defaults | 4 |
| Local policy allow/deny, version, arguments, R1/approval denial | 6 |
| Diagnostics parsers, bounds, all registered collectors | 8 |
| Core success, unknown, invalid, version, denial, timeout, output, failure | 9 |
| CLI all operations, unknown, extra args, invalid JSON, help | 5 |

A local CLI smoke returned `status=ok` with structured memory data and
`policy.decision=allow`. An unknown `query_db` request returned
`status=unsupported`, `error.code=unknown_operation`, and exit code 2.

#### 9. Integration path

The next increment should add:

1. Versioned Protobuf contracts for agent hello, heartbeat, capabilities,
   job assignment, progress, result, cancellation, and errors.
2. gRPC bidirectional streaming with TLS 1.3 and mTLS.
3. Short-lived single-use enrollment tokens stored only as hashes.
4. Machine identity, certificate renewal/revocation, and tenant/host binding.
5. Bounded channels, heartbeats, reconnection with jitter, and a durable journal.
6. A separate privileged helper with a Unix-domain socket, local grant
   validation, fixed operation allowlist, and no outbound network.

The control plane, central policy, approvals, signed grants, job state machine,
and MCP gateway follow only after the agent identity and transport boundaries
are testable.

#### 10. Known limitations

- No network transport, enrollment, mTLS, or agent identity.
- No privileged helper, local grant validation, or elevated operation.
- No remote job state, durable journal, duplicate detection, or replay handling.
- No central policy, approval, signed grant, or audit.
- No remote MCP tools or control-plane API.
- No OpenTelemetry/Langfuse or production redaction.
- The collectors are Linux-specific and assume standard `/proc` files.
- The timeout cannot cancel an already-running blocking thread.
- The CLI is a development surface, not a deployed agent service.
- No performance target is claimed. The agent was not benchmarked for idle
  memory, CPU, or network; no such measurement exists.

---

<a id="day-14-durable-job-journal"></a>

### 28. Day 14 — Durable Job Journal and `UNKNOWN_OUTCOME`

### Day 14 — Durable Job Journal and `UNKNOWN_OUTCOME`

**Status:** Implemented and tested locally. Transport, enrollment, machine
identity, privileged helper, central policy, approvals, signed grants, outbox,
and control-plane APIs are not implemented.

#### 1. Why this increment

Day 13 established an offline, unprivileged R0 diagnostics core. It could
validate a request, apply a local allowlist, collect bounded host telemetry, and
return a structured result. It had no durable record that a job existed, no
crash-recovery state, and no protection against dispatching the same job twice
or blindly retrying an operation whose outcome was unknown.

The master specification requires:

- persist job state before dispatch,
- never blindly retry non-idempotent uncertain operations,
- represent `UNKNOWN_OUTCOME` explicitly,
- keep result and state handling separate from the transport.

This increment adds those properties as a local Rust library. It deliberately
does not add a network transport. A journal that is not yet reachable remotely
is still useful: it is the durability boundary every future transport must call.

#### 2. Scope

```text
caller
  -> JobIntent (job id, operation id, version, parameter hash)
  -> Journal::assign
       -> validate intent against the registry
       -> append + flush + sync_data
       -> Created | AlreadyAssigned | Conflict
  -> dispatch (future transport)
  -> mark_running
  -> mark_succeeded / mark_failed / mark_unknown_outcome
```

There is no dispatcher in this increment. The journal records what the caller
intends to do and what happened. A future control plane or agent transport owns
dispatch and result delivery.

#### 3. State machine

```text
assigned -> running -> succeeded
                    -> failed
                    -> unknown_outcome -> running (idempotent retry only)
                                        -> succeeded
                                        -> failed
                                        -> cancelled
assigned -> cancelled
```

| From | To | Method | Attempts | Error code |
|---|---|---|---:|---|
| `assigned` | `running` | `mark_running` | +1 | cleared |
| `assigned` | `cancelled` | `cancel` | unchanged | none |
| `running` | `succeeded` | `mark_succeeded` | unchanged | none |
| `running` | `failed` | `mark_failed` | unchanged | required |
| `running` | `unknown_outcome` | `mark_unknown_outcome` | unchanged | required |
| `unknown_outcome` | `running` | `begin_retry` | +1 | cleared |
| `unknown_outcome` | terminal | `resolve_unknown` | unchanged | policy below |
| `running` | `unknown_outcome` | `recover_running` | unchanged | `agent_restarted` |

Terminal states are `succeeded`, `failed`, and `cancelled`. They cannot
transition again. `unknown_outcome` is explicitly non-terminal but is not a
licence to retry.

`begin_retry` refuses a non-idempotent job before writing anything. An operator
may still reconcile that job with `resolve_unknown`, which is an explicit human
decision rather than an automatic retry.

#### 4. Durability and idempotency

The journal is a single append-only JSON Lines file.

- `assign` validates the intent, appends the record, flushes, and calls
  `sync_data` before returning `Created`.
- A repeated assignment with the same job ID, operation, version, and parameter
  hash returns `AlreadyAssigned`. It does not append and does not authorize a
  second dispatch.
- A repeated assignment with a different intent returns `Conflict`.
- Every transition appends a new full record; the last record for a job ID wins
  on replay.
- An exclusive advisory lock is held for the lifetime of the `Journal` value, so
  two processes cannot own the same file.
- A trailing line without a newline is treated as a torn append, truncated on
  reopen, and not replayed. Any complete malformed or out-of-order line fails
  closed.
- A newly created journal file syncs its parent directory after creation.
- Replay validates schema version, sequence order, immutable fields, timestamp
  monotonicity, attempt counts, state transitions, and the non-idempotent retry
  prohibition.

The journal does not provide an outbox, replication, a distributed transaction,
or cross-system delivery. A successful append is local durability only.

#### 5. Crash recovery

If the process exits after `mark_running` and before a terminal result is
appended, reopening the journal leaves the job in `running`. The caller must call
`recover_running`, which changes every running record to `unknown_outcome` with
the machine code `agent_restarted`.

This is conservative: the operation may have completed on the host, or it may
never have arrived. For an idempotent operation, `begin_retry` is allowed. For a
non-idempotent operation, automatic retry is refused and an operator must
resolve the record.

#### 6. Validation and secret handling

- Job IDs are non-empty, at most 128 characters, and contain no control
  characters.
- Operation IDs must exist in the closed registry and match the registry
  version.
- The idempotency flag is derived from the registry, not supplied by the caller,
  and is re-validated on replay.
- The parameter hash must be a lowercase 64-character SHA-256 hex digest. This
  crate validates the binding but does not compute the digest yet.
- Error codes are limited to 64 lowercase ASCII letters, digits, `_`, `.`, or
  `-`. Raw exception text, prompts, credentials, and telemetry are rejected.
- The record contains no result payload, command, path, or raw parameters.
- Attempts are capped at 100.

The parameter digest must eventually be computed over a canonical representation
that includes the tenant, host, agent, operation, version, and exact parameters.
That binding is not implemented here.

#### 7. Security analysis

| Threat | This increment |
|---|---|
| Duplicate dispatch | Duplicate assignment returns `AlreadyAssigned`; the caller must not dispatch on that outcome. |
| Crash after dispatch | Reopen leaves `running`; `recover_running` marks `unknown_outcome`. |
| Blind retry of a non-idempotent operation | `begin_retry` refuses; replay also rejects such a transition. |
| Tampered journal | Complete malformed entries and invalid transitions fail closed. |
| Concurrent writers | One exclusive advisory lock per journal file. |
| Secret leakage through errors | Error codes are bounded machine strings; raw messages are rejected. |
| Arbitrary operation | Operation IDs must exist in the closed registry. |
| Privilege escalation | No privileged operation or helper exists. |
| Cross-tenant access | No tenant or network input exists yet; the future transport must bind tenant from authenticated identity. |
| Replay of a remote request | No remote request or nonce exists yet; grant/nonce binding is future work. |

The journal is not an audit log for external consumption and is not tamper-proof
against a local privileged attacker. It is a local durability and state-safety
mechanism.

#### 8. Verification evidence

Environment:

```text
Rust 1.99.0
Cargo 1.99.0
Linux
No network service, root privilege, or credential used
```

Commands and observed results on 2026-12-04:

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Observed:

```text
cargo fmt --check: PASS
cargo clippy -D warnings: PASS
cargo test --workspace: 47 passed, 0 failed
```

New journal tests (15):

| Area | Tests |
|---|---:|
| Durable assignment and reopen | 1 |
| Duplicate/terminal idempotency and conflicts | 2 |
| Happy-path transitions and terminal immutability | 1 |
| Unknown outcome, retry, non-idempotent refusal | 2 |
| Restart recovery and operator resolution | 2 |
| Cancellation | 1 |
| Intent validation | 1 |
| Error-code bounds | 1 |
| Torn tail (including truncation and a later append), corrupt line, file lock | 3 |
| Deterministic listing | 1 |

The tests use real temporary files, reopen the journal, append a torn tail
manually, append a corrupt complete line, and contend for the advisory lock.
No test uses a network, database, or external service.

#### 9. Known limitations

- No transport, enrollment, machine identity, mTLS, heartbeats, or remote
  dispatch.
- No outbox, replication, cross-process transaction, or result-payload storage.
- No control-plane job API, central policy, approval, signed grant, or audit.
- No privileged helper or R1-R4 operation.
- The journal is local to one agent process. It is not a distributed job store.
- The parameter hash is validated but not computed; canonical parameter binding
  is future work.
- The journal is not tamper-proof against a local privileged attacker.
- Journal schema and operation versions are closed. An operation-version bump or
  record-shape change requires a migration or a new journal schema; older
  records otherwise fail closed.
- No performance, disk-growth, or long-running journal benchmark was run.

#### 10. Next increment

The next increment should add the versioned transport and enrollment boundary:

1. Protobuf contracts for hello, heartbeat, capabilities, job assignment,
   progress, result, cancellation, and errors.
2. gRPC bidirectional streaming with TLS 1.3 and mTLS.
3. Short-lived single-use enrollment tokens stored only as hashes.
4. Machine identity bound to tenant, host, environment, and capabilities.
5. A transport that calls `assign`, `mark_running`, and a terminal transition
   from the journal rather than keeping state in memory.
6. The privileged helper and signed grants only after the local grant-validation
   boundary is designed and tested.

---

<a id="day-15-transport-enrollment"></a>

### 29. Day 15 — Agent Transport, Enrollment, and Journal-Wired Sessions

### Day 15 — Agent Transport, Enrollment, and Journal-Wired Sessions

**Status:** Implemented and tested on loopback. This is a transport library and
integration test, not a deployed control plane. Reconnection, certificate
issuance/rotation/revocation, TLS-1.3-only pinning, central policy, approvals,
signed grants, an outbox, the privileged helper, and MCP remote-operation tools
are not implemented. R1a later added a separate durable control-plane store, and
R1b wired durable enrollment consumption into this transport; session resume and
control-store job state are still not implemented.

#### 1. Why this increment

Day 14 added a durable local journal, but nothing could reach it over a network.
The master specification requires a typed, policy-controlled remote agent with
enrollment, machine identity, heartbeats, and a transport that persists intent
before dispatch.

This increment adds the smallest honest transport boundary:

- versioned Protobuf contracts,
- a bidirectional gRPC stream,
- mTLS with a pinned CA and client certificates,
- single-use enrollment tokens stored only as hashes,
- a transport-agnostic session with heartbeat and replay checks,
- assignment that is journaled before it is sent.

It deliberately stops before a control plane. There is no database, host
registry, certificate authority, approval service, grant signer, or outbox.

#### 2. Scope

```text
control side                         agent side
------------                         ----------
EnrollmentAuthority.issue
  -> plaintext token (once)
  -> stored SHA-256 hash

AgentSession.establish
  <- AgentHello (token, tenant, host, env, agent, capabilities)
  -> consume token once
  -> bind identity + capability subset
  -> ServerHello (session id, granted caps, heartbeat interval)

TransportService.assign
  -> validate op/version/capability/expiry/nonce
  -> canonical parameter hash
  -> Journal::assign (append + flush + sync_data)
  -> send JobAssignment
                                     -> mark_running
                                     -> execute typed R0 diagnostic
                                     -> JobResult
  <- record_result
  -> succeeded | failed | unknown_outcome
```

The transport does not execute diagnostics. It only moves typed messages and
calls the session and journal boundaries. A future executor owns dispatch,
`mark_running`, and local policy.

#### 3. Wire contract

`crates/agent-contracts/proto/agent/v1/agent.proto` defines `agent.v1`:

- `AgentMessage`: hello, heartbeat, progress, result, error, cancellation ack,
  capabilities.
- `ServerMessage`: hello, heartbeat ack, assignment, cancellation, error,
  result ack.
- `AgentTransport/Open`: a bidirectional stream.

Every envelope carries `protocol_version`. Protobuf ignores unknown fields, so
the application checks the version explicitly. The v1 contract is closed:

- unsupported version is rejected;
- a missing body is rejected;
- encoded and decoded messages are bounded to 1 MiB;
- IDs, nonces, capabilities, error codes, and messages are bounded and checked.

The generated service is exposed through `agent-transport::server()` and
`agent-transport::client()`, which set the same message-size bounds on both
sides.

#### 4. Enrollment

Tokens are generated from the operating-system RNG:

```text
enr_ + 64 lowercase hex characters (256 bits)
```

Only `SHA-256(token)` is stored in `EnrollmentRecord`. The plaintext secret is
returned once by `issue` and redacted from `Debug`.

A grant binds:

- tenant,
- host,
- environment,
- capability set,
- issue and expiry time.

Consumption is single-use. A malformed, unknown, consumed, or expired token is
rejected. A binding or capability mismatch is rejected **without** consuming the
token, so a legitimate agent can retry after a configuration error.

The token is carried only inside the mTLS `AgentHello`. The code never logs it.
Callers must not log the generated message.

#### 5. Session

`AgentSession` is independent of tonic and testable without a network. It owns:

- session ID and server nonce,
- bound tenant/host/environment/agent,
- granted capabilities,
- heartbeat interval and expiry,
- owned job IDs,
- seen assignment nonces.

Checks on assignment:

- session active,
- registered operation and exact registry version,
- operation in the granted capability subset,
- issue/expiry sanity with a 60-second future-skew allowance,
- nonce present and not replayed for a different job,
- canonical parameter hash,
- in-flight limit.

The v1 R0 operations accept no arguments. The canonical parameter object is
exactly `{}`, and `parameter_hash` must equal its SHA-256. A future operation
with arguments needs explicit typed validation and versioned canonicalization
before this check is widened.

Heartbeats require a strictly increasing sequence. A replay is rejected.

Session expiry blocks new assignments and heartbeats. It does **not** block
`mark_running`, `record_result`, or cancellation of an already-accepted job, so
a late result is not lost.

A duplicate assignment for the same job and intent returns `Duplicate` and must
not be dispatched again. A conflicting intent fails journal validation. The
journal is the source of truth for deduplication.

#### 6. Result mapping

| Wire status | Journal state | Error code |
|---|---|---|
| `RESULT_STATUS_OK` | `succeeded` | none |
| `RESULT_STATUS_FAILED` | `failed` | required from result |
| `RESULT_STATUS_DENIED` | `failed` | `policy_denied` |
| `RESULT_STATUS_TIMEOUT` | `unknown_outcome` | `timeout` |
| `RESULT_STATUS_UNKNOWN_OUTCOME` | `unknown_outcome` | result code or `unknown_outcome` |

A timeout is not treated as a clean failure because the operation may have
reached the host. It is recorded as `unknown_outcome`, and non-idempotent retry
remains refused by the journal. A duplicate result after a terminal state is
acknowledged with `accepted=false` and `job_terminal`; it does not rewrite the
record.

#### 7. Transport and mTLS

`agent-transport` uses tonic and rustls:

- server identity from PEM;
- pinned client CA;
- `client_auth_optional(false)`, so a client certificate is required;
- client pins the same CA and presents its own identity;
- domain name verification for the client;
- bounded channels and message sizes.

The loopback test generates a CA, a server certificate for `localhost`, and a
client certificate with rcgen. It starts a real tonic server on `127.0.0.1:0`
and connects a real client.

#### 8. Failure behavior

- **Enrollment denied:** the server returns a `ServerHello` with a bounded
  `denial_code` and no session.
- **Protocol mismatch:** the stream is denied before token consumption.
- **Journal write fails:** `assign` returns an error and nothing is sent.
- **Send fails after the journal write:** the record remains `assigned`. The
  caller must retry the same intent idempotently or reconcile the job. There is
  no outbox.
- **Client disconnects:** the in-memory session is removed. Running jobs remain in
  the journal. Their local outcome is not guessed; a later runtime or operator
  must mark `unknown_outcome` if necessary.
- **Duplicate assignment:** `Duplicate`, no second dispatch.
- **Replayed nonce for a new job:** rejected.
- **Late result after session expiry:** recorded if the job belongs to the
  session.
- **Cancellation of a running blocking operation:** refused with
  `cancel_running_unsupported`; the timeout cannot kill the thread.

#### 9. Security analysis

Properties gained:

- the enrollment token is not stored in plaintext;
- token reuse is rejected;
- the agent identity is bound to tenant, host, environment, and capabilities;
- a client without a certificate cannot open a stream;
- the protocol version and message sizes are bounded;
- an assignment is durable before it is sent;
- duplicate assignment does not dispatch twice;
- timeouts do not become clean successes;
- raw operation output is only forwarded, never interpreted by the transport.

Remaining risks:

- no certificate issuance, rotation, revocation, CRL, or OCSP;
- no TLS-1.3-only enforcement; rustls negotiates TLS 1.2/1.3 and the tests do
  not assert the version;
- the enrollment authority and session map are in memory;
- there is no durable approval, policy decision, or signed grant in front of an
  assignment;
- the journal is not tamper-proof against a local privileged attacker;
- there is no outbox, so a crash between journal write and send leaves an
  `assigned` record;
- no rate limit on connection attempts or enrollment attempts;
- `AgentHello` contains the plaintext token in memory and in the generated
  struct; it must never be logged;
- there is no multi-tenant isolation between multiple authorities in one process
  because the service holds one authority.

#### 10. Verification

Environment: Rust 1.99.0, Cargo 1.99.0, libprotoc 36.1, Linux, loopback only.

```text
cargo fmt --all -- --check: PASS
cargo clippy --workspace --all-targets -- -D warnings: PASS
cargo test --workspace: 85 passed, 0 failed

contracts 6
enrollment 10
session 17
transport 5
```

The transport tests cover:

1. mTLS stream with hello, assignment, heartbeat, result, and journal state;
2. unsupported protocol version denied before token consumption;
3. unknown enrollment token denied with a machine code;
4. client without a certificate rejected;
5. consumed enrollment token cannot open a second stream.

No external service, root privilege, hosted credential, or performance
measurement was used. No throughput, latency, or long-running stability claim is
made.

#### 11. Next boundary

The next increment is the durable control plane:

1. Persist hosts, agents, enrollment hashes, certificate metadata, sessions, and
   jobs with tenant scoping.
2. Add certificate issuance, rotation, revocation, and a TLS-version decision.
3. Add session resume/reconnection with bounded backoff, without reusing the
   enrollment token.
4. Add central policy, approval binding, signed execution grants, and an outbox.
5. Add the separate privileged helper only after local grant validation is
   designed and tested.

---

<a id="r1e-authorized-assignment-transport"></a>

### 30. R1e — Authorized Assignments Over the mTLS Transport

### R1e — Authorized Assignments Over the mTLS Transport

**Status:** Implemented and tested on loopback. A persisted Ed25519 grant now
travels inside the `agent.v1` assignment envelope, is verified before the
session journals a new job, and can be verified again on the agent side from the
session binding. This is still a local library path: no control-plane HTTP API,
no reconciliation UI, no signing-key custody, and no installed root helper.

#### 1. Why this increment

R1c created signed grants and a synchronous outbox, and R1d made sessions
resumable. The wire contract still carried only a job intent and parameter hash.
A transport could therefore accept and journal an assignment with no grant at
all. R1e closes that gap without inventing a new authority: the grant already
persisted by `agent-control` is serialized into the assignment and checked at
the assignment boundary.

#### 2. Wire changes

`agent-contracts/proto/agent/v1/agent.proto` adds two additive fields to
`JobAssignment`:

```text
uint32 playbook_version = 9;
bytes  authorization_json = 10;
```

`authorization_json` is a bounded JSON encoding of
`agent_authorization::GrantEnvelope`:

```text
GrantEnvelope {
  schema_version,
  grant: ExecutionGrant,        // Ed25519-signed GrantBinding
  approval: Option<Approval>,   // present only when the grant binds one
}
```

The envelope is limited to 64 KiB and is validated on decode: schema version,
grant shape, approval shape, and the approval-to-grant binding. It is not a
new protocol version; peers that ignore the fields still decode `agent.v1`, but
an authorization-required receiver refuses a missing or invalid envelope.

#### 3. Dispatch adapter

`TransportService::dispatch_pending_authorized(tenant, session, now)` is the
adapter from the durable control store to the mTLS assignment path. It:

1. reads `created` jobs for exactly one tenant from the control store;
2. requires a persisted `JobAuthorization` for each job;
3. checks the destination session's tenant, host, and agent against the job;
4. rejects persisted grants that do not match the job or have expired;
5. builds a `GrantEnvelope`, records `dispatched` before the send, and calls
   `TransportService::assign`;
6. returns `Dispatched`, `NotAuthorized`, or `SendFailed { uncertain }`.

A transport error leaves the job in `dispatched` state. The adapter never
retries it; reconciliation remains an explicit operator action. An unknown
session, a closed stream, or a rejected grant is reported as
`SendFailed { uncertain: false }` because no assignment was queued for
delivery.

The old synchronous `agent-outbox` remains unchanged. R1e does not claim a
unified outbox: `agent-transport` now owns its own adapter over the same store.

#### 4. Assignment boundary

`TransportService::require_authorization(GrantVerifier)` enables enforcement.
When enabled, `assign` verifies a new assignment before `accept_assignment`
journals it:

- the envelope must decode and validate;
- `arguments_json` must be `{}` for v1 and its canonical hash must equal
  `parameter_hash`;
- an `AuthorizationRequest` is built from the **session** identity and the
  assignment, never from caller-supplied identity fields;
- the grant signature, every binding field, expiry, clock skew, approval, and
  nonce freshness are verified.

An untrusted or replayed assignment returns `TransportError::Unauthorized` with
a stable machine code; no journal record is written and no message is queued.
A job already present in the journal is treated as an idempotent duplicate and
is not re-verified, so a retry does not consume the single-use nonce twice.

`agent-gate::verify_assignment` exposes the same check to an agent-side caller
that holds the session binding. `AuthorizedExecutor::execute_assignment` now
verifies and executes one transport assignment, returning a typed
`AssignmentExecution` with wire result status and the core's redacted payload;
`execute_batch` bounds how many assignments are accepted. The `node-agent` CLI
still does not run a network loop that consumes transport assignments.

#### 5. Tests

```text
agent-authorization   17 tests (GrantEnvelope round trip, size limit, binding)
agent-gate            14 tests (assignment verification and execution)
agent-transport       16 tests
Full workspace       219 passed, 0 failed
```

The loopback tests prove:

- a persisted grant survives the mTLS stream, decodes from `authorization_json`,
  carries `playbook_version = 3`, and verifies against the session binding;
- the server journals the assignment as `Assigned`;
- an assignment with no envelope is rejected with
  `gate_authorization_required`, is not journaled, and is not delivered — the
  next stream message is the heartbeat ack;
- legacy un-gated assignments still work when the service has no verifier.

#### 6. Remaining risks

- The signing key is supplied in-process. There is no KMS/HSM, key rotation
  window, or signing-key revocation list.
- `assign` verifies before journaling. A transient failure after verification
  consumes the grant nonce, so a caller cannot retry the same grant; it must
  obtain a new one.
- A failed send leaves the control-store job `dispatched`; there is no
  reconciliation command or UI.
- The agent-side verification is a library call made by the test. The CLI does
  not execute assignments, so there is no end-to-end executor under test.
- The dispatch adapter is per-transport and does not share state with
  `agent-outbox`; two adapters can both select the same `created` job if they
  use different stores.
- No load, crash-injection, or long-running transport test was run.

---

<a id="r2-certificates-helper-redaction"></a>

### 31. R2 — Certificate Lifecycle, Helper Boundary, and Redaction

### R2 — Certificate Lifecycle, Helper Boundary, and Redaction

**Status:** Partially implemented; this document keeps the R2 snapshot. R2b
later added durable certificate metadata and gRPC revocation enforcement.
Certificate issuance/rotation/revocation and a typed helper protocol exist as tested libraries. The real privileged helper
binary, root privilege separation, installed Unix-socket service, durable
certificate records, CA key custody, CRL enforcement in the TLS verifier, and
end-to-end TLS-1.3-only transport are **not implemented or not verified**.

This document separates the implemented library slices from the blocked
deployment work.

#### 1. Certificate authority library (`agent-pki`)

Implemented:

- generate an in-memory self-signed CA for bootstrap/tests;
- load a CA from PEM certificate and private key;
- issue a leaf certificate bound to tenant, host, agent, SAN, and use
  (`client` or `server`);
- random unique serial numbers and SHA-256 fingerprints;
- rotation that issues a new leaf and revokes the old serial as `superseded`;
- idempotent revocation with a reason code, rejecting a conflicting reason;
- signed CRL generation containing every revoked serial;
- `tls13_server_config`, which requires a client certificate from the supplied
  CA and builds a TLS-1.3-only rustls server configuration.

Records contain no private key and no PEM. An issued leaf private key is
returned once and `Debug` redacts both PEM fields.

Not implemented:

- durable certificate records or a certificate table;
- CA private-key custody (KMS/HSM, file permissions, rotation);
- CRL/OCSP enforcement in the transport verifier;
- certificate renewal automation, EST/ACME, or revocation propagation;
- binding the mTLS client certificate identity to the agent ID;
- using the generated TLS-1.3 configuration in `agent-transport`. The transport
  still builds its Day 15 tonic TLS configuration; a TLS-version decision for
  the live transport is therefore **not enforced end-to-end**.

Tests: 5. They parse issued certificates and a CRL with `x509-parser`, verify
serial/fingerprint/SAN/validity, exercise rotation and revocation, and build a
TLS-1.3 server config. The private key is never asserted into a record.

#### 2. Typed helper boundary (`agent-helper`)

Implemented library behavior:

- a versioned, length-prefixed JSON request/response frame over a Unix-domain
  socket, bounded to 256 KiB;
- peer-UID check with `SO_PEERCRED` before reading the frame;
- server-side re-verification of the Ed25519 grant, approval, binding, expiry,
  nonce, and canonical parameter hash;
- the backend is invoked only after authorization succeeds;
- a typed `HelperBackend` execution and post-execution `verify` hook;
- a `HelperAudit` summary that omits arguments, output, grants, and approvals;
- validation that a `Completed` response carries a result and that error codes
  are bounded machine strings.

Tests: 7, over a real Unix socket with a mock backend:

- a valid grant executes once and reports verification;
- a parameter mismatch is denied before the backend runs;
- a replayed grant is denied on the second use;
- a wrong peer UID is rejected;
- an oversized frame is rejected without dispatch;
- a backend error is reported as denied;
- response validation rejects `Completed` without a result.

Not implemented / not verified:

- no root/setuid helper binary is shipped or installed;
- no real privilege separation can be verified in this environment;
- the backend is an in-process trait; no R1+ privileged operation exists;
- no systemd unit, socket activation, seccomp/landlock profile, or sandbox;
- the returned audit can now be persisted to a durable, fsynced JSONL sink
  (`FileAuditSink`) containing only the secret-free summary;
- no broker/client reconnect, concurrency, or timeout test beyond the socket
  read/write timeout.

#### 3. Redaction (`agent-redaction`)

Implemented:

- deterministic redaction of PEM private key blocks;
- `Bearer <token>` credentials;
- sensitive `key=value` and `key: value` pairs, including quoted values and
  header-style `Authorization: Bearer ...`;
- common token prefixes (`sk-`, `ghp_`, `xoxb-`, `AKIA`, ...);
- three-segment JWT-looking values;
- recursive JSON redaction by sensitive key and by string value;
- a 64 KiB input bound: oversized input is replaced wholesale with
  `[REDACTED_OVERSIZED_INPUT]` so a partial scan cannot leak a half-secret;
- a JSON nesting bound.

The execution core (`agent-core`) now redacts collected diagnostics before the
output-size check and before the value can reach a result payload, prompt,
trace, or log.

Tests: 10 in `agent-redaction`, plus one `agent-core` test proving a fake
diagnostic's `password` and `token=` fields are redacted before return.

Not implemented:

- redaction is best-effort, not a security boundary; novel formats can pass;
- no entropy-based detection, language-model prompt firewall, or data-loss
  prevention;
- no trace/log exporter is wired to the redactor;
- no audit of redaction counts or alerting on repeated secret exposure;
- no fuzzing or adversarial corpus was run.

#### 4. Phase status

| Area | State |
|---|---|
| CA-side issue/rotate/revoke/CRL library | Implemented, tested |
| Durable certificate records and CA key custody | Not implemented |
| TLS 1.3-only enforcement in the live transport | Not implemented |
| Typed helper protocol and local grant check | Implemented, tested with mock backend |
| Real root helper / privilege separation | Not implemented; not verifiable here |
| Redaction library and core execution wiring | Implemented, tested |
| Redaction in exported telemetry | Not implemented |
| MCP remote-operation tools | Not implemented (R3) |
| OpenTelemetry / Langfuse / load and failure tests | Not implemented (R4) |

---

<a id="agent-execution-loop"></a>

### 32. Agent Execution Loop

### Agent Execution Loop

**Status:** Implemented and tested on loopback (`agent-runner`). It is the
agent-side loop that consumes transport assignments through the local grant
gate and reports bounded results. It is not a daemon: there is no systemd unit,
automatic reconnect, or background service in this increment.

#### 1. Flow

```text
connect over mTLS
  -> send AgentHello (single-use enrollment token)
  -> start bounded heartbeat task at the server-advertised cadence
  -> receive ServerHello (session binding)
  -> for each JobAssignment:
       verify grant against the session binding (agent-gate)
       execute through AgentRuntime (local allowlist still runs)
       send JobResult with a bounded, redacted JSON payload
  -> receive JobResultAck
  -> stop after a caller-supplied number of accepted results
```

The runner never approves an operation, mints a grant, retries an uncertain
assignment, or widens the local allowlist. A denial, a rejected result, or a
closed stream is an error, never a silent success.

#### 2. Result mapping

```text
OperationStatus::Ok               -> ResultStatus::Ok
OperationStatus::Denied           -> Denied       error_code=operation_denied
OperationStatus::Timeout          -> Timeout      error_code=operation_timeout
OperationStatus::InvalidArguments -> Failed       error_code=operation_invalid_arguments
OperationStatus::Unsupported      -> Failed       error_code=operation_unsupported
OperationStatus::Error            -> Failed       error_code=operation_failed
```

The payload is the execution core's already-redacted `data`, serialized as
JSON and truncated at 64 KiB with `truncated = true`. It is never a raw command
string or raw diagnostic text.

#### 3. Server-side result handling

The transport now mirrors an accepted agent result into the durable control
store, so the control-plane lifecycle is no longer journal-only:

- the agent journal records the terminal state first;
- if the store is durable, `ControlStore::record_result` applies the same
  status mapping;
- a store failure is reported to the agent but cannot rewrite the local result.

A result is the first proof that the agent ran the job. If the server never
observed a start, it records `running` before the terminal transition instead
of rejecting a real result.

#### 4. Tests

`agent-runner` has one end-to-end loopback test:

- a durable control store holds an authorized R0 job;
- the transport requires authorization and dispatches the persisted grant;
- the runner verifies it against the session binding, executes a bounded
  diagnostic, and reports the result;
- the server acknowledges it and both the agent journal and the control store
  show `succeeded`.

Full workspace: **220 passed, 0 failed** (`cargo fmt` and
`cargo clippy -D warnings` clean).

#### 5. Remaining risks

- No automatic reconnect loop or graceful drain in the runner; a supervisor
  must restart it. Heartbeats are sent while a session is active.
- The runner is sequential: one assignment at a time, no concurrent job
  execution or backpressure tuning beyond the bounded channel.
- There is no cancellation handling: a server cancellation is ignored while a
  job is executing.
- The result payload is truncated at a byte boundary; a truncated UTF-8 string
  could be invalid JSON, which the server stores as opaque bytes.
- No load, crash-injection, or long-running daemon test was run.

---

<a id="deployment-artifacts"></a>

### 33. Remote Agent Deployment Artifacts

### Remote Agent Deployment Artifacts

**Status:** Designed, not installed or verified. The systemd units under
`remote-agent/deploy/systemd/` pass `systemd-analyze verify` for syntax (with an
expected warning that the referenced binaries do not exist in this repository).
No service was started, no helper was installed, and no sandbox setting was
tested against a running process.

#### 1. Units

```text
ops-agent.service    unprivileged agent, User=ops-agent
ops-helper.socket    /run/ops-helper/helper.sock, root:ops-helper, mode 0660
ops-helper.service   privileged helper, root, no network, socket-activated
```

The agent unit sets `NoNewPrivileges=true`, so the agent cannot become the
helper. The helper unit restricts address families to `AF_UNIX` and drops all
capabilities; the installation must add back only the minimum needed by an
actual privileged operation.

#### 2. Hardening settings

Both units use:

```ini
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictSUIDSGID=true
LockPersonality=true
MemoryDenyWriteExecute=true
SystemCallFilter=@system-service
```

The helper additionally uses `PrivateNetwork=true`,
`RestrictAddressFamilies=AF_UNIX`, empty `CapabilityBoundingSet`, and
`StandardInput=socket`.

These settings are a starting point. Each must be tested against the real
service and host; a setting that breaks a required function must be relaxed
deliberately and documented, not removed wholesale.

#### 3. What is missing

- `node-agent serve`: the CLI has no long-running mode, so `ops-agent.service`
  cannot start the current binary as written.
- The real privileged helper binary and its privileged operations.
- seccomp/landlock profiles beyond the systemd syscall filter.
- Installation scripts, user/group creation, and file ownership.
- Certificate provisioning for mTLS.
- Verification under a real systemd instance with privilege separation.

#### 4. Verification performed

```bash
cd remote-agent/deploy/systemd
systemd-analyze verify ./ops-agent.service ./ops-helper.service ./ops-helper.socket
```

Output is limited to “Command ... is not executable”, which is expected because
the binaries are not installed. Unit syntax and dependency ordering are valid.

---

<a id="r4-observability"></a>

### 34. R4 — Bounded, Redacted Telemetry and Load/Failure Tests

### R4 — Bounded, Redacted Telemetry and Load/Failure Tests

**Status:** Implemented and tested as local libraries. This is not
OpenTelemetry, Langfuse, or a deployed logging pipeline. No hosted backend,
external exporter, distributed trace context, sampling policy, or production
performance target exists.

#### 1. Recorder

`agent-observability::Recorder` is a cloneable handle to a bounded in-memory
event log and counter map:

```text
Event { sequence, timestamp, category, outcome, code, fields }
categories: control | api | gateway | dispatch | pki
outcomes:   accepted | denied | failed | uncertain | reconciled
```

Rules:

- every field map is passed through `agent-redaction` before storage;
- the default ring holds 1,000 events and drops the oldest;
- a serialized event above 64 KiB is refused whole;
- counters are per `category:outcome`;
- `export_jsonl` returns the retained events as redacted JSON Lines.

`Debug` on `Recorder` reports capacity and event count only. The oversized-input
marker from `agent-redaction` means a large string is replaced wholesale rather
than partially scanned.

#### 2. Gateway integration

`McpGateway::with_recorder` attaches the recorder. Only method-level telemetry
is emitted: tool name, duration, and a result code. Tool arguments and results
are **not** written to the event, so a secret in a tool call cannot enter the
telemetry path. `initialize` and `ping` are not recorded.

#### 3. Tests

```text
agent-observability   3 tests
agent-mcp             4 tests (1 new: telemetry)
Full workspace      206 passed, 0 failed
```

Coverage:

- secrets in an event's fields are redacted before export;
- a deterministic 200-event synthetic load fills a 32-event ring, drops 168,
  and yields exact counters and sequence bounds;
- an oversized wide object is refused, while a large string is replaced by the
  redactor's marker;
- gateway calls emit accepted/denied counters and export no secret from tool
  arguments.

These are deterministic library tests, not a benchmark or a fault-injection
harness.

#### 4. Explicitly not implemented

- OpenTelemetry SDK, OTLP exporters, spans, or trace propagation;
- Langfuse or any hosted evaluation/observability service;
- durable log files, log rotation, or off-process shipping;
- automatic redaction policy updates, entropy detection, or DLP;
- per-tenant telemetry isolation or access control;
- throughput, latency, disk-growth, crash-injection, or long-running tests;
- live Kafka/MySQL/host diagnostics or hosted LLM/judge calls.

The Java ingestion/AI stack was not changed in this increment.

---

<a id="service-observability"></a>

### 35. Service Observability Foundation

**Status:** Implemented and tested for the local slices; not a complete
service-observability platform. systemd D-Bus discovery, container runtime
APIs, HTTPS health checks, per-process network counters, a dedicated deployed
time-series database, real log/trace stores, and long-term anomaly history in
MCP are not implemented.

#### Discovery and identity

`agent-services` scans a bounded `/proc` (default 4096 processes), reads each
process's stat/status/cgroup/exe/fd entries with byte bounds, and groups
instances into services:

```text
container:<12-hex>   from docker-/libpod-/cri-containerd- cgroup markers
unit:<name>          from a .service or .scope cgroup segment
process:<basename>   fallback when neither is present
```

Instance identity is `inst-` + truncated SHA-256 of `pid:start_time_ticks`, so
a restarted process with the same PID gets a new identity. Kernel threads are
excluded. Snapshots are capped at 256 services and 64 KiB of JSON. A
`ServiceTracker` counts appeared/disappeared instances and restarts with
bounded state.

#### Monitoring

`ProcessSampler` reports per-instance CPU percent (from `/proc` tick deltas),
RSS, thread count, FD count, and uptime, filtered by an enabled-metric set.
The first sample of an instance has no CPU value rather than a fabricated zero.
cgroup v2 limits and CPU throttling counters are read from the instance's
cgroup when available; PSI, network counters, and per-container runtime APIs
are not collected yet.

#### Health checks

`HealthCheckConfig` validates bounded host, port, interval, timeout, and
thresholds. `probe` implements:

- TCP connect with a timeout;
- plain HTTP GET with a fixed request shape, bounded response read, and an
  expected status code.

`HealthCheckState` requires `failure_threshold` consecutive failures before
`Down` and `recovery_threshold` successes before `Up`; a single probe never
declares an outage or a recovery. HTTPS is not implemented because no verified
TLS client is wired here.

#### Control-plane integration

`agent.v1` adds a bounded `ServiceInventoryReport` on the existing
bidirectional stream. The durable control store validates the snapshot against
the registered agent/host, replaces that agent's previous snapshot, and keeps
tenant-scoped service records. Memory-mode transport refuses the report with
`service_inventory_requires_durable_store`. The `control.v1` API exposes
`ListServices`, `GetService`, `QueryServiceMetrics` and `QueryServiceLogs`, and
the MCP gateway exposes `services.list`, `services.get`, `services.inspect`,
`services.logs`. `GetService` returns only the newest bounded in-memory
samples; `QueryServiceMetrics` scans the append-only control journal over a
tenant-scoped time range with a result cap, a record-scan cap, and an explicit
`truncated` flag. The `services.metrics` MCP tool selects the durable range
query when `from_unix_ms`, `to_unix_ms`, or `limit` is supplied.

A bounded `ServiceLogsReport` carries only lines the agent already read from an
operator-owned source file. The agent loads that file at startup
(`log_sources_path` in its own config), never accepts a path from a request,
tool call or control message, validates every path against an explicit root
allowlist, and tails incrementally with inode/size cursors. Each batch is
capped per tick and the control store caps lines, length and control
characters again. The store retains a small newest window per service and
journals the batch, so logs survive a restart; `QueryServiceLogs` returns that
window for one tenant and service. Log content is untrusted evidence only. The
agent also needs no root privileges for this path; unreadable or rotated files
degrade to no new lines.

#### AI integration

The investigation workflow has an optional `ServiceEvidencePort`. Service
inventory and metrics become `TOOL_OUTPUT` evidence, are always untrusted, and
pass through the same instruction-filtering and trace-redaction path as other
tool output. The AI can correlate them but cannot approve or execute based on
them.

When `AI_ANALYST_SERVICE_MCP_JSON` names the `ops-mcp` stdio gateway, the
endpoint prefetches a bounded snapshot before running the workflow:
`services.list` and `hosts.list` once, then `services.check_health`,
`services.metrics` (with a bounded `limit`, selecting the durable range query),
`services.anomalies` and `services.logs` for at most eight services. The
payloads are validated field by field, text is truncated, and any single call
failure is dropped rather than failing the investigation. Services and hosts
enter evidence as `TOOL_OUTPUT` with `confidence=low`; the trace records
`trusted=false` and per-signal counts. The overview reports
`service_evidence_summary` so an operator can see what was actually retrieved.
`scripts/live-mcp-evidence-acceptance.py` runs this path against the real
control plane, agent and MCP gateway over loopback mTLS, including one log line
tailed from an operator-configured file.

#### Flink detection logic

`ServiceAnomalyDetector` computes EWMA plus median/MAD scores per
tenant/host/service/instance/metric with a bounded window and bounded LRU series
map. It emits a `ServiceAnomaly` carrying the observed value, baseline, score,
severity, method, window size, detector version, and timestamp. A constant
series uses a relative scale floor instead of dividing by zero. `ServiceAnomalyJob`
wires this detector to the bounded Kafka `services.metrics.v1` source with keyed
state, TTL, and emission cooldown, and writes `services.anomalies.v1`;
incident creation is a downstream idempotent Java consumer. Cross-metric
correlation and trend/seasonality remain.

#### Time-series storage decision

High-frequency samples are not written to MySQL. The control store keeps the
newest bounded samples per series in memory (32 per series) for the service view
and names. The append-only control journal retains every accepted metric batch
and is the durable local query source: `QueryServiceMetrics` scans it with a
bounded result count and record-scan cap, returning `truncated` when either cap
is hit. This is a durable query path, not a full time-series database: there is
no downsampling, configurable retention, or indexed range access. A dedicated
Prometheus-compatible backend remains the intended long-term store, but none is
deployed or verified here.

#### Verification

```text
Rust   cargo fmt + clippy -D warnings PASS   419 tests, 0 failed
Java   mvn test                             313 tests, 0 failures, 0 errors (26 opt-in skipped)
Python ruff + mypy PASS                     192 passed, 5 skipped
```

New Rust tests cover /proc fixture discovery, identity stability, service
grouping, truncation, kernel-thread exclusion, restart tracking, bounded
sampling, CPU deltas, health thresholds and recovery, TCP/HTTP probes, durable
inventory persistence/replacement, transport recording (durable and memory
modes), control API list/get and durable metric range query, and MCP service
tools. New Java tests cover
stable-series suppression, spike detection, constant-series change detection,
instance isolation, bounded series state, and invalid metrics/configs. New
Python tests cover untrusted service evidence in the workflow and the FastAPI
endpoint.

#### Remaining

- systemd D-Bus and real container runtime discovery, plus manual logical
  service registration overrides.
- Service-to-process relationship beyond instance grouping; per-process network
  counters.
- HTTPS health checks with a verified CA.
- A dedicated time-series store with downsampling/retention and indexed range
  queries (the bounded durable journal query is implemented).
- Cross-metric correlation, trend/seasonality, long-term anomaly history, log
  retention/indexing beyond the newest bounded window, and service traces in
  MCP.
- Live AI-to-MCP service diagnostics.
- Two-example-service acceptance demonstration.
