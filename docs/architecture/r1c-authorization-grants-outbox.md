# R1c — Central Authorization, Signed Grants, and the Outbox

**Status:** Implemented and tested as local Rust libraries. Not a deployed
control plane. No HTTP/gRPC control-plane API, tenant database, or key custody
service is implemented. R1e later added a transport dispatch adapter that
carries these signed grants over mTLS; this document keeps the R1c snapshot.
R1f later exposed a versioned control API and explicit reconciliation. A
single shared outbox and reconciliation UI remain unimplemented.

## 1. Why this increment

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

## 2. Policy and approval binding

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

## 3. Signed execution grant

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

## 4. Local gate before diagnostics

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

## 5. Durable authorization and dispatch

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

## 6. Control-plane facade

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

## 7. Tests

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

## 8. Remaining risks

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
