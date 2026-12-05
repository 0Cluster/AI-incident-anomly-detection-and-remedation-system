# R1e — Authorized Assignments Over the mTLS Transport

**Status:** Implemented and tested on loopback. A persisted Ed25519 grant now
travels inside the `agent.v1` assignment envelope, is verified before the
session journals a new job, and can be verified again on the agent side from the
session binding. This is still a local library path: no control-plane HTTP API,
no reconciliation UI, no signing-key custody, and no installed root helper.

## 1. Why this increment

R1c created signed grants and a synchronous outbox, and R1d made sessions
resumable. The wire contract still carried only a job intent and parameter hash.
A transport could therefore accept and journal an assignment with no grant at
all. R1e closes that gap without inventing a new authority: the grant already
persisted by `agent-control` is serialized into the assignment and checked at
the assignment boundary.

## 2. Wire changes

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

## 3. Dispatch adapter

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

## 4. Assignment boundary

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

## 5. Tests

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

## 6. Remaining risks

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
