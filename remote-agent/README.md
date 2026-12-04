# Remote Agent Workspace

This workspace is the Rust track of the remote infrastructure operations work.
It is deliberately unprivileged. It currently contains three independently
testable pieces:

1. A typed R0 host-diagnostics core with a local allowlist.
2. A durable, append-only job journal with an explicit `unknown_outcome` state.
3. A versioned mTLS gRPC transport with single-use enrollment and
   journal-wired sessions.

It is **not** a deployable remote agent or control plane. The transport is a
library with a loopback integration test; it is not started by the CLI. There is
no certificate authority, durable session/job store, reconnection, privileged
helper, central policy, approval, signed grant, or audit layer.

## Current scope

Implemented:

- A versioned, typed operation protocol with six R0 read-only host diagnostics.
- A deterministic local allowlist that denies unknown, version-mismatched,
  non-R0, approval-required, and argument-bearing requests.
- Bounded Linux collectors for CPU/load, memory, root filesystem, mounts,
  network counters, and uptime.
- A shared execution core that enforces request validation, the operation
  timeout, and the final output bound.
- A `node-agent` CLI that emits one structured JSON result and uses distinct
  exit codes for success, rejected requests, and execution failures.
- A file-backed job journal that persists intent before dispatch, deduplicates
  assignment by job ID, locks the file, and reconciles a crash as
  `unknown_outcome`.
- Versioned `agent.v1` Protobuf envelopes and a bidirectional gRPC service.
- Single-use 256-bit enrollment tokens stored only as SHA-256 hashes, bound to
  tenant, host, environment, agent, and capabilities.
- A transport-agnostic session with heartbeat sequencing, assignment expiry,
  nonce replay checks, in-flight limits, and per-session job ownership.
- mTLS with a pinned CA and required client certificates, plus bounded message
  sizes.
- Assignment that is written to the journal before it is sent; a timeout is
  journaled as `unknown_outcome`.
- Unit, journal, session, transport, and CLI tests. No live service, root
  privilege, hosted credential, or external network is required.

Not implemented in this increment:

- Reconnection/resume, certificate issuance, rotation, revocation, and
  TLS-1.3-only pinning.
- A durable control plane, host/agent registry, session store, certificate
  authority, central policy, approvals, signed grants, outbox, or audit.
- A privileged helper process or Unix-domain-socket boundary.
- Remote dispatch from the CLI, cross-process transactions, or replication.
- MCP gateway integration for remote operations.
- OpenTelemetry, Langfuse, or production redaction of exported telemetry.

The node agent is intentionally **not** a root shell, a generic command runner,
or a policy authority. It exposes only the operations below.

## Workspace layout

```text
remote-agent/
├── Cargo.toml
├── Cargo.lock
├── crates/
│   ├── agent-protocol/     # typed requests, results, operation registry
│   ├── agent-contracts/    # versioned Protobuf envelopes and gRPC service
│   ├── agent-enrollment/   # single-use hashed enrollment tokens
│   ├── agent-policy/       # local R0 allowlist and deterministic decisions
│   ├── agent-diagnostics/  # bounded /proc and statvfs collectors
│   ├── agent-journal/      # durable job intent and state machine
│   ├── agent-session/      # enrollment, heartbeat, assignment, result mapping
│   ├── agent-transport/    # tonic gRPC mTLS server/client and journal wiring
│   └── agent-core/         # validation, policy, timeout, output bound
├── apps/
│   └── node-agent/         # offline CLI
└── tests/                  # workspace-level checks can be added here later
```

## Operation registry

| Operation | Risk | Inputs | Output |
|---|---|---|---|
| `host.cpu.inspect` | R0 | none | logical CPUs, load averages, runnable/total tasks, last PID |
| `host.memory.inspect` | R0 | none | `/proc/meminfo` counters in KiB and computed used memory |
| `host.disk.inspect` | R0 | none | root filesystem capacity, free/available/used bytes, used percent |
| `host.filesystem.inspect` | R0 | none | up to 32 mounted filesystems |
| `host.network.inspect` | R0 | none | up to 32 interface counter sets |
| `host.uptime.inspect` | R0 | none | uptime and idle seconds |

Every definition has a version, timeout, maximum output size, idempotency flag,
approval flag, and verification note. The local allowlist currently contains all
six R0 operations and nothing else.

## Job journal

`agent-journal` persists the immutable intent of a job and its lifecycle. A
caller must call `assign` and receive `Created` before dispatching the operation.
The append is flushed and `sync_data` is called before `assign` returns.

States:

```text
assigned -> running -> succeeded
                    -> failed
                    -> unknown_outcome -> running (idempotent retry only)
                                        -> succeeded / failed / cancelled
assigned -> cancelled
```

| From | To | Method | Rule |
|---|---|---|---|
| `assigned` | `running` | `mark_running` | increments attempts |
| `assigned` | `cancelled` | `cancel` | never dispatched |
| `running` | `succeeded` | `mark_succeeded` | terminal |
| `running` | `failed` | `mark_failed` | requires a machine error code |
| `running` | `unknown_outcome` | `mark_unknown_outcome` | transport timeout or crash |
| `unknown_outcome` | `running` | `begin_retry` | idempotent operations only |
| `unknown_outcome` | terminal | `resolve_unknown` | operator reconciliation |
| `running` | `unknown_outcome` | `recover_running` | startup reconciliation |

Invariants:

- A duplicate `assign` with the same intent returns `AlreadyAssigned`; it does
  not create a second record or authorize a second dispatch.
- A conflicting intent for an existing job ID returns `Conflict`.
- A terminal record cannot transition again.
- A non-idempotent job in `unknown_outcome` cannot be retried automatically.
- Attempts are capped at 100 and are incremented exactly on dispatch/retry.
- Error codes are bounded machine strings such as `timeout`; raw error text is
  rejected so credentials or telemetry cannot leak into the journal.
- The parameter hash must be a lowercase 64-character SHA-256 hex digest. The
  journal validates it; for v1 R0 operations `agent-session` computes it from
  the canonical empty object `{}`. A future operation with arguments must add
  typed validation and versioned canonicalization.
- The file is append-only JSON Lines with one exclusive advisory lock. A torn
  final line is discarded and truncated on reopen before the next append; a
  complete malformed line fails closed. A newly created journal file syncs its
  parent directory.
- Replay validates sequence numbers, immutable fields, attempts, timestamps,
  state transitions, and the non-idempotent retry prohibition.

File shape:

```json
{"schema_version":1,"seq":1,"record":{"job_id":"job-1","operation_id":"host.uptime.inspect","operation_version":1,"parameter_hash":"<64 hex>","idempotent":true,"state":"assigned","attempts":0,"created_at_unix_ms":1000,"updated_at_unix_ms":1000,"last_error_code":null}}
```

The journal is a local file, not a distributed database. It has no outbox,
replication, cross-process transaction, or result payload storage. Journal
schema and operation versions are closed; a future operation-version bump or
record-shape change must add a migration or a new journal schema, otherwise
older records fail closed.

## Transport, enrollment, and sessions

`agent-contracts` defines the versioned `agent.v1` Protobuf envelopes and a
bidirectional `AgentTransport/Open` gRPC service. `agent-transport` adapts the
service to `agent-session` and `agent-journal`.

Enrollment:

```text
enr_ + 64 lowercase hex characters
stored: SHA-256(token)
bound: tenant, host, environment, capabilities, expiry
consumed: once
```

The plaintext token is returned once by `issue` and is redacted from `Debug`.
A binding or capability mismatch does not consume the token. Unknown, expired,
malformed, and already-consumed tokens are rejected with bounded machine codes.

Session checks before an assignment reaches the journal:

- supported protocol version;
- registered operation and exact registry version;
- operation in the granted capability subset;
- valid issue/expiry window and no more than 60 seconds of future clock skew;
- single-use assignment nonce;
- canonical parameter hash for the empty `{}` argument object;
- session in-flight limit.

The control side calls `TransportService::assign`. It validates the assignment,
writes the journal and syncs it, and only then sends the `JobAssignment`. A
duplicate delivery for the same job and intent returns `Duplicate` and must not
be dispatched again. The executor calls `mark_running` before execution.

Result mapping:

| Wire result | Journal state |
|---|---|
| `OK` | `succeeded` |
| `FAILED` | `failed` with a required code |
| `DENIED` | `failed` / `policy_denied` |
| `TIMEOUT` | `unknown_outcome` / `timeout` |
| `UNKNOWN_OUTCOME` | `unknown_outcome` |

mTLS:

- server presents a caller-supplied certificate and key;
- server requires a client certificate signed by the pinned CA;
- client pins the same CA and presents its own certificate;
- both sides enforce a 1 MiB message bound.

The loopback test generates a CA, server certificate for `localhost`, and a
client certificate, then runs a real tonic server and client. It is a test
fixture, not a certificate authority.

Not provided: session resume, reconnection, certificate rotation/revocation,
TLS-1.3-only pinning, durable session state, or an outbox. A dropped stream
removes the in-memory session; running jobs remain in the journal and must be
reconciled explicitly.

## Safety properties

- No shell, SQL, filesystem path, URL, tenant ID, or arbitrary command is
  accepted by the diagnostics core.
- The `node-agent` CLI opens no network listener or outbound connection. The
  transport server and client exist only as a library and are exercised on
  loopback by tests.
- No privileged helper is called. There are no R1-R4 operations in this build.
- Arguments must be an empty JSON object; extra keys are rejected.
- Unknown operation names are rejected without fuzzy matching.
- Local policy is enforced even if a future central policy is unavailable.
- Each file read is capped at 64 KiB; lists are capped at 32 entries.
- Each operation has a 2-second registry timeout and a 64 KiB result bound.
- Diagnostics errors and timeouts return explicit structured failures, never
  empty success.
- Request and job IDs are bounded to 128 non-control characters.
- The journal rejects malformed or out-of-order entries rather than guessing.
- Enrollment tokens are single-use, stored only as hashes, and redacted from
  `Debug`. A client without a certificate cannot open a stream.
- The protocol version and wire message size are bounded and closed.
- Assignment is persisted before it is sent; a timeout is never recorded as a
  clean success.

## Build, test, and run

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

cargo test -p agent-journal
cargo test -p agent-enrollment -p agent-session -p agent-transport
cargo run -q -p node-agent -- \
  --operation host.memory.inspect \
  --request-id local-smoke-1 \
  --pretty
```

Full workspace suite: **85 passed, 0 failed** (protocol 4, diagnostics 8, policy
6, core 9, CLI 5, journal 15, contracts 6, enrollment 10, session 17, transport
4).

Unknown operation and extra-argument behavior:

```bash
cargo run -q -p node-agent -- \
  --operation query_db \
  --arguments '{"sql":"SELECT * FROM secrets"}'
# exit 2, status=unsupported, error.code=unknown_operation

cargo run -q -p node-agent -- \
  --operation host.uptime.inspect \
  --arguments '{"sql":"SELECT 1"}'
# exit 2, status=invalid_arguments
```

Exit codes:

| Code | Meaning |
|---:|---|
| 0 | `status=ok` |
| 2 | denied, invalid arguments, or unsupported operation |
| 3 | timeout or execution error |

## Limits and next steps

The diagnostics timeout bounds the caller. A blocking `/proc` read is
short-lived here; a future operation with cancellable or subprocess work must
use a real kill or cancellation path rather than relying on the timeout alone.

The transport proves a versioned mTLS handshake, single-use enrollment, session
checks, and journal-before-send ordering on loopback. It is not a control plane
and has no durable session, certificate lifecycle, resume/reconnection, central
policy, approval, signed grant, or outbox.

The next increment should add the durable control-plane boundary: persist hosts,
agents, enrollment hashes, certificate metadata, sessions, and jobs; add
certificate issuance/rotation/revocation and a TLS-version decision; add session
resume with bounded backoff without reusing the enrollment token; then add
central policy, approval binding, signed grants, and an outbox. The privileged
helper and any R1+ operation must not be added before the local authorization
and grant-validation boundary is designed and tested.
