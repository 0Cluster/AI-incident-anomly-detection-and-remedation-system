# R1f — Versioned Control-Plane API and Explicit Reconciliation

**Status:** Implemented and tested on loopback as local libraries and a
versioned gRPC service; this document keeps the R1f snapshot. R1g later added
tenant-bound bearer authentication, hashed token storage, mTLS, and a
reconciliation policy on the transport dispatch adapter. It is not a deployed
control plane: there is no production identity provider, token rotation,
CRL enforcement, rate limit, audit export, or reconciliation UI. Dispatch
remains the R1e/R1g transport adapter; this API prepares plans and records
outcomes.

## 1. Why this increment

R1c provided policy, grants, and a facade; R1e carried persisted grants over
mTLS and verified them before journaling. Callers still had to embed the Rust
facade directly, and a `dispatched` job with an uncertain send had no explicit
resolution path. R1f adds a versioned request/response contract and a safe,
terminal reconciliation model.

## 2. Contract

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

## 3. Dispatch plans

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

## 4. Reconciliation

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

## 5. Tests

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

## 6. Remaining risks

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
