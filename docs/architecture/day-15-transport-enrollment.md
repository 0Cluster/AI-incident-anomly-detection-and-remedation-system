# Day 15 — Agent Transport, Enrollment, and Journal-Wired Sessions

**Status:** Implemented and tested on loopback. This is a transport library and
integration test, not a deployed control plane. Reconnection, certificate
issuance/rotation/revocation, TLS-1.3-only pinning, central policy, approvals,
signed grants, an outbox, the privileged helper, and MCP remote-operation tools
are not implemented. R1a later added a separate durable control-plane store, and
R1b wired durable enrollment consumption into this transport; session resume and
control-store job state are still not implemented.

## 1. Why this increment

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

## 2. Scope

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

## 3. Wire contract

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

## 4. Enrollment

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

## 5. Session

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

## 6. Result mapping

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

## 7. Transport and mTLS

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

## 8. Failure behavior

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

## 9. Security analysis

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

## 10. Verification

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

## 11. Next boundary

The next increment is the durable control plane:

1. Persist hosts, agents, enrollment hashes, certificate metadata, sessions, and
   jobs with tenant scoping.
2. Add certificate issuance, rotation, revocation, and a TLS-version decision.
3. Add session resume/reconnection with bounded backoff, without reusing the
   enrollment token.
4. Add central policy, approval binding, signed execution grants, and an outbox.
5. Add the separate privileged helper only after local grant validation is
   designed and tested.
