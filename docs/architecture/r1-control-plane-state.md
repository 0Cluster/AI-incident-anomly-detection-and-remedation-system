# R1a — Durable Control-Plane State

**Status:** Implemented and tested as a local Rust library. It is not a deployed
control plane. R1b wired durable enrollment consumption into the transport; R1c
added durable authorization, central policy, approvals, signed grants, a local
gate, and an outbox; R1d added durable session records and resume; R2 added
certificate lifecycle, a helper protocol, and redaction. This document keeps
the R1a snapshot. A control-plane API, live outbox-to-transport dispatch, a real
privileged helper, and MCP remote-operation tools remain unimplemented.

## 1. Why this increment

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

## 2. Scope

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

## 3. File format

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

## 4. Records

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

## 5. Commands and invariants

### Host and agent registration

- IDs are bounded and reject control characters.
- A host is unique per tenant.
- An agent belongs to exactly one registered host and inherits its environment.
- Re-registering the same binding is idempotent and returns the original record.
- Re-registering with a different environment, host, or public key is a
  conflict.

### Enrollment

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

### Jobs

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

### Result mapping

| Wire status | Control state | Error code |
|---|---|---|
| `OK` | `succeeded` | none |
| `FAILED` | `failed` | required |
| `DENIED` | `failed` | supplied or `policy_denied` |
| `TIMEOUT` | `unknown_outcome` | supplied or `timeout` |
| `UNKNOWN_OUTCOME` | `unknown_outcome` | supplied or `unknown_outcome` |
| `UNSPECIFIED` | rejected | rejected |

## 6. Durability and recovery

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

## 7. Security analysis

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

## 8. Verification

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

## 9. Later boundaries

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
