# Remote Agent Workspace

This workspace is the Rust track of the remote infrastructure operations work.
It is deliberately unprivileged. It currently contains these independently
testable pieces:

1. A typed R0 host-diagnostics core with a local allowlist.
2. A durable, append-only job journal with an explicit `unknown_outcome` state.
3. A versioned mTLS gRPC transport with single-use enrollment and
   journal-wired sessions.
4. A durable control-plane store for hosts, agents, enrollment hashes, jobs,
   authorizations, and session records.
5. Durable enrollment consumption in the transport through that store.
6. Exact-match central policy, bound approvals, and Ed25519-signed execution
   grants.
7. A local grant gate and an authorized-only outbox dispatcher.
8. A control-plane facade that composes the store, authorizer, and outbox.
9. Durable session registration and resume with rotating hashed tokens.
10. A CA-side certificate lifecycle library.
11. A typed Unix-domain-socket helper protocol with a mock backend.
12. Deterministic text/JSON secret redaction wired into the execution core.
13. Persisted signed grants on the mTLS assignment path, verified before a job
    is journaled.
14. A versioned control-plane gRPC API and durable reconciliation of uncertain
    sends.
15. Tenant-bound bearer authentication, hashed token storage, mTLS, and
    failed-send reconciliation in the dispatch adapter.
16. One shared dispatch coordinator used by both the control API and the
    transport adapter.
17. Durable certificate metadata and revocation enforcement at gRPC Open.
18. An allowlisted MCP stdio gateway over the authenticated control API.
19. Bounded, redacted telemetry with counters and JSON Lines export.
20. An immutable, signed, versioned playbook registry.
21. Bounded service discovery, monitoring, and health checks.
21. An agent-side execution loop that consumes assignments through the gate and
    reports bounded results.

It is **not** a deployable remote agent or control plane. The transport is a
library with a loopback integration test; it is not started by the CLI. There is no production identity provider or token rotation, CA key custody, or
external CRL/OCSP enforcement (the gRPC API has hashed bearer tokens and mTLS on
loopback, and revocation is checked from durable records), no distributed queue
or cross-process job ownership, no distributed job/session ownership, no
installed root helper, no MySQL certificate table, no end-to-end TLS-1.3
pinning, no deployed MCP service or approval authority, and no
OpenTelemetry/Langfuse/external telemetry exporters. The one-shot `node-agent`
CLI remains an offline R0 diagnostic tool; `serve` connects over mTLS and does
invoke the gate.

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
- A tenant-scoped control-plane store for host and agent registration,
  single-use enrollment hashes, durable job intent before dispatch, dispatch
  records, and terminal job state.
- An `EnrollmentConsumer` boundary so the transport can consume enrollment
  through the durable store instead of only the in-memory authority. The
  consumed session ID is persisted with the grant.
- Exact-match central policy, approvals bound to the exact job, Ed25519
  execution grants, bounded TTLs, clock skew, and nonce replay protection.
- A local gate that verifies a grant and canonical parameter hash before the
  runtime; local policy still runs and is never widened.
- Durable job authorization; dispatch without a persisted grant is refused.
- An authorized-only outbox that records dispatch before the send and never
  retries an uncertain send.
- A control-plane facade that resolves the host environment from the store,
  authorizes, persists, and delegates dispatch.
- Durable session registration/resume with a rotating `sres_` token stored only
  as a SHA-256 hash, revocation, and bounded reconnect backoff.
- CA-side certificate issuance, rotation, revocation, CRL, and a TLS-1.3-only
  server-config builder.
- A typed Unix-domain-socket helper protocol with peer-UID checks, server-side
  grant verification, a verification hook, and a secret-free audit summary.
- Deterministic redaction of common secrets in text and JSON, wired into the
  execution core before the output bound.
- Unit, journal, session, control, authorization, gate, outbox, facade,
  certificate, helper, redaction, transport, and CLI tests. No live service,
  root privilege, hosted credential, or external network is required.

Not implemented in this workspace:

- A control-plane HTTP/gRPC API, operator UI, or tenant authentication.
- Live outbox dispatch over `agent-transport`; the outbox transport is
  synchronous and test-supplied.
- A single distributed owner for job state or sessions; the control store is
  one local file and sessions are per-process.
- Reconciliation of an uncertain send.
- Real root/setuid helper, privilege separation, sandboxing, or socket
  activation. The helper backend is an in-process mock.
- Durable certificate records, CA key custody, CRL/OCSP enforcement in the live
  verifier, or certificate-to-agent identity binding.
- End-to-end TLS-1.3-only enforcement in `agent-transport`.
- MCP gateway remote-operation tools.
- OpenTelemetry, Langfuse, trace/log export redaction, benchmarks, or
  load/failure tests.

The node agent is intentionally **not** a root shell, a generic command runner,
or a policy authority. It exposes only the operations below.

## Workspace layout

```text
remote-agent/
├── Cargo.toml
├── Cargo.lock
├── crates/
│   ├── agent-protocol/       # typed requests, results, operation registry
│   ├── agent-contracts/      # versioned Protobuf envelopes and gRPC service
│   ├── agent-enrollment/     # enrollment tokens and session resume contracts
│   ├── agent-policy/         # local R0 allowlist and deterministic decisions
│   ├── agent-diagnostics/    # bounded /proc and statvfs collectors
│   ├── agent-journal/        # durable job intent and state machine
│   ├── agent-session/        # enrollment, heartbeat, assignment, resume
│   ├── agent-control/        # durable hosts, agents, jobs, auth, sessions
│   ├── agent-authorization/  # central policy, approvals, Ed25519 grants
│   ├── agent-gate/           # local grant validation before diagnostics
│   ├── agent-outbox/         # authorized-only dispatch, no blind retry
│   ├── agent-control-plane/  # store + authorizer + outbox composition
│   ├── agent-pki/            # CA-side issue/rotate/revoke/CRL library
│   ├── agent-helper/         # typed Unix-socket helper boundary
│   ├── agent-redaction/      # deterministic text/JSON secret redaction
│   ├── agent-transport/      # tonic gRPC mTLS server/client and journal wiring
│   └── agent-core/           # validation, policy, timeout, redaction, bound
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

Session resume is provided for the durable mode (see below). Not provided:
an automatic reconnect loop in the CLI, certificate-to-agent identity binding,
end-to-end TLS-1.3-only pinning, or an outbox-to-transport adapter. A dropped
stream removes the in-memory session; running jobs remain in the journal and
must be reconciled explicitly.

## Control-plane store (R1a), transport enrollment (R1b), and later increments

`agent-control` is the first durable control-plane boundary. It keeps one
append-only JSON Lines file behind an exclusive advisory lock and records:

```text
host registration   -> tenant, host, environment
agent registration  -> tenant, host, agent, Ed25519 public key (shape only)
enrollment grant    -> SHA-256 token hash, tenant, host, environment, agent,
                       capabilities, issue/expiry, session on consumption
job intent          -> tenant, host, agent, job, operation, version,
                       parameter hash, created
authorization       -> signed Ed25519 grant, optional approval
session             -> tenant, host, environment, agent, session,
                       rotating resume-token hash, capabilities, expiry,
                       resume/revocation timestamps
dispatch            -> session ID and dispatch time
terminal state      -> succeeded | failed | cancelled | unknown_outcome
```

Every mutation is validated against the current projection, appended to the
file, flushed, and `sync_data`d before the in-memory projection changes. A
reopen replays the log, truncates only a trailing partial record, requires
monotonic sequence numbers, and fails closed on a corrupt complete record or an
unsupported schema version.

Enrollment tokens use the same 256-bit `enr_` format as `agent-enrollment`.
Only the hash is written. A binding or capability mismatch does not consume the
token. `pending_jobs(tenant)` returns never-dispatched jobs oldest first; it is
the restart retry set, **not** an outbox dispatcher.

R1b wires enrollment into the transport. `AgentSession` consumes through an
`EnrollmentConsumer` trait; `TransportService::with_control_store` selects the
durable store. Issuance requires a registered host and agent, consumption records
the session ID on the grant, and the token remains hash-only. `TransportService::new`
still selects the Day 15 in-memory authority.

Durable enrollment performs a blocking append and fsync under the transport's
enrollment mutex; this is a library and loopback slice, not a measured server
design. Job state is split intentionally: the control plane owns durable job
intent, authorization, dispatch, and terminal state, while the agent journal
owns local execution state. They are joined by job and session ID; there is no
cross-store transaction. Assignments and results inside the transport are still
journal-only, so the transport does not yet write control-store job state.

### R1c — authorization, grants, and outbox

`agent-authorization` provides a versioned exact-match policy (zero matches
deny, duplicate rules fail), approvals bound to the exact job and parameter
hash, and Ed25519-signed execution grants with bounded TTLs, clock skew, and a
nonce replay cache.

`agent-gate` verifies the grant and recomputes the canonical parameter hash
before it builds an `OperationRequest`; the local allowlist still runs inside
the runtime. `agent-control` persists `JobAuthorization` and refuses dispatch
without it. `agent-outbox` dispatches only authorized, never-dispatched jobs,
records dispatch before the send, and reports `NotDelivered` versus
`UnknownOutcome` without retrying. `agent-control-plane` resolves the host
environment from the store, authorizes, persists, and delegates dispatch.

### R1d — session resume

`agent.v1` adds `ResumeHello` and `ServerHello.session_resume_token`/`resumed`.
A session is registered after a consumed enrollment and stores only the
SHA-256 hash of a rotating `sres_` token. Resume rotates the token and rejects
unknown, replayed, malformed, expired, revoked, and binding-mismatched
requests. Memory enrollment mode returns `session_resume_unavailable`.
`ReconnectBackoff` is bounded and exhausts.

### R1e — authorized assignments over mTLS

`agent.v1` `JobAssignment` carries `playbook_version` and bounded
`authorization_json` (`GrantEnvelope`: signed grant plus optional bound
approval). `TransportService::dispatch_pending_authorized` reads authorized
jobs from the durable control store, checks the destination session's tenant,
host, and agent, records dispatch before the send, and transmits the envelope.
`TransportService::require_authorization` verifies the envelope, canonical
parameter hash, signature, binding, expiry, approval, and nonce before
`accept_assignment` journals a new job. `agent-gate::verify_assignment` exposes
the same check to an agent-side caller. The CLI does not yet consume assignments
through this path.

### R1f — control API and reconciliation

`control/v1/control.proto` defines a versioned gRPC API (`api_version = 1`)
with evaluate, submit, get, pending, prepare-dispatch, reconcile, result, and
cancel. It resolves environment from the registered host, exposes persisted
`GrantEnvelope` JSON in dispatch plans, and provides `assignment_from_plan` to
build `agent.v1` assignments. It does not dispatch and has no TLS or caller
authentication.

`agent-control` records `ReconciliationRecord` events: confirm delivered,
unknown outcome, and cancel. Only a dispatched job can be reconciled, terminal
state is final, repeated resolution is idempotent, and requeue is absent.

### R1g — API authentication and reconciled dispatch

`ApiAuth` requires `Authorization: Bearer <ctl_...>`, keeps only SHA-256 token
hashes, binds each token to one tenant, and rejects cross-tenant RPCs. The API
has a `server_tls_config` that requires a CA-signed client certificate. The
transport adapter records dispatch before destination checks and the send;
`DispatchFailurePolicy::MarkUnknownOutcome` terminates a failed send with
reason `transport_send_failed` instead of retrying. Explicit reconciliation is
one-shot and idempotent.

### R1h — shared dispatch coordinator

`agent-dispatch` owns plan preparation, plan-to-assignment conversion, dispatch
state ordering, `DispatchFailurePolicy`, and reconciliation. Both
`TransportService::dispatch_pending_authorized` and the control API `Dispatch`
RPC call it. Neither retries or requeues. The API requires an attached transport
for `Dispatch`.

### Agent execution loop

`agent-runner` connects over mTLS, verifies each assignment's grant against the
session binding, executes it through the bounded runtime, and reports a typed
JSON result. The transport mirrors accepted results into the durable control
store. It is a library loop, not a daemon: no reconnect, heartbeat, or
cancellation handling yet.

### Service observability

`agent-services` discovers bounded `/proc` process instances, groups them by
cgroup container or systemd unit into stable service identities, tracks
restarts, samples CPU/RSS/threads/FDs/uptime, and runs bounded TCP/HTTP health
checks with failure and recovery thresholds. `node-agent services` prints the
bounded inventory. Agents report inventories over the mTLS stream into the
durable control store; the control API exposes `ListServices`/`GetService` and
the MCP gateway exposes `services.list`/`get`/`inspect`. The AI workflow can
consume service evidence only as untrusted tool output. The Flink module has a
bounded EWMA + median/MAD detector; it is not yet wired to a Kafka topic or a
running job.

The agent can also tail operator-owned log files. `log_sources_path` in the
agent config names a small JSON file with `schema_version`, an `allowed_roots`
array and a bounded `sources` array of `{service_id, path}`; paths are absolute
and must stay under a root. The agent never accepts a log path from a request,
tool call or control message. New complete lines are redacted, capped per line,
per tick and per report, carried as `ServiceLogsReport`, retained in a bounded
newest window by the control store, and exposed through `services.logs` as
untrusted evidence. Traces have no backing store yet.

### Playbook registry

`agent-playbook` verifies Ed25519-signed, content-hashed playbooks from trusted
publishers, rejects mutable versions and unregistered operations, enforces
risk/approval and timeout/output bounds, and selects a version only for the
exact canonical parameter hash and granted capabilities. `ControlPlane::with_playbook_registry` enforces it before a grant is issued;
the control API does not construct a registry yet.

### R2b — durable certificate records and revocation enforcement

`CertificateStore` persists issued/revoked certificate metadata in a locked,
fsynced append-only log with no private keys or PEM. `CertificateAuthority`
replays it, persists before updating memory, and `verify_der` rejects unknown,
revoked, expired, and fingerprint-mismatched certificates.
`TransportService::with_certificate_authority` enforces this at gRPC `Open`.

### R3 — MCP remote-operation gateway

`agent-mcp` exposes allowlisted JSON-RPC tools for evaluate, submit,
prepare-dispatch, dispatch, get-job, reconcile, record-result, and cancel over
the authenticated control API. Tenant and bearer token are fixed at
construction, approvals are externally signed JSON only, and every tool result
is redacted before it reaches MCP content. There is no shell/SQL/path tool and
no approval minting.

### R4 — bounded redacted telemetry

`agent-observability::Recorder` keeps a bounded ring of redacted events and
per-category/outcome counters. The MCP gateway records only tool name,
duration, and result code — tool arguments and results are never written to
telemetry. Synthetic load tests cover ring bounds, exact counters, and
oversized-input handling.

### R2 — certificate lifecycle, helper boundary, and redaction

`agent-pki` issues, rotates, revokes, and CRLs leaf certificates in an in-memory
CA-side registry, and can build a TLS-1.3-only server configuration that
requires a client certificate. `agent-helper` defines a bounded length-prefixed
JSON protocol over a Unix-domain socket with a peer-UID check, server-side grant
and parameter verification, a verification hook, and a secret-free audit
summary; its backend is an in-process mock. `agent-redaction` deterministically
redacts common secrets in text and JSON, and `agent-core` applies it to collected
diagnostics before the output bound.

See
[docs/ARCHITECTURE.md#r1c-authorization-grants-outbox](../docs/ARCHITECTURE.md#r1c-authorization-grants-outbox),
[docs/ARCHITECTURE.md#r1d-session-resume](../docs/ARCHITECTURE.md#r1d-session-resume),
[docs/ARCHITECTURE.md#r1e-authorized-assignment-transport](../docs/ARCHITECTURE.md#r1e-authorized-assignment-transport),
[docs/ARCHITECTURE.md#r1f-control-api-reconciliation](../docs/ARCHITECTURE.md#r1f-control-api-reconciliation),
[docs/ARCHITECTURE.md#r1g-api-auth-mtls-reconciled-dispatch](../docs/ARCHITECTURE.md#r1g-api-auth-mtls-reconciled-dispatch),
[docs/ARCHITECTURE.md#r1h-shared-dispatch](../docs/ARCHITECTURE.md#r1h-shared-dispatch),
[docs/ARCHITECTURE.md#r2b-durable-certificates-crl](../docs/ARCHITECTURE.md#r2b-durable-certificates-crl),
[docs/ARCHITECTURE.md#r3-mcp-remote-operations](../docs/ARCHITECTURE.md#r3-mcp-remote-operations),
[docs/ARCHITECTURE.md#r4-observability](../docs/ARCHITECTURE.md#r4-observability),
[docs/ARCHITECTURE.md#r2-certificates-helper-redaction](../docs/ARCHITECTURE.md#r2-certificates-helper-redaction),
[docs/ARCHITECTURE.md#r1-control-plane-state](../docs/ARCHITECTURE.md#r1-control-plane-state),
and
[docs/ARCHITECTURE.md#r1b-durable-enrollment-transport](../docs/ARCHITECTURE.md#r1b-durable-enrollment-transport).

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
- Control-plane hosts, agents, enrollment hashes, and jobs are persisted in
  one append-only file with an exclusive lock and fsync before in-memory state
  changes.
- Control-plane replay fails closed on a corrupt complete record, bad sequence,
  illegal transition, or unsupported schema version; only a torn tail is
  truncated.
- Control-plane accessors are tenant-scoped, and enrollment tokens are stored
  only as hashes.
- The transport can consume enrollment from the durable store; only the hash
  reaches disk and the consumed session ID is persisted.
- A binding or capability mismatch does not consume a durable enrollment token,
  and reuse is rejected with `enrollment_already_consumed`.
- A session resume token is stored only as a hash, is single-use, rotates on
  every resume, and cannot be replayed after rotation.
- A job cannot be dispatched without a persisted signed grant; the outbox
  records dispatch before sending and never blindly retries an uncertain send.
- A replayed, tampered, expired, or parameter-mismatched grant is rejected
  before diagnostics; local policy still runs afterwards.
- An assignment with no valid grant is rejected before the job is journaled and
  before any message is queued to the agent.
- The helper verifies the grant and canonical parameter hash server-side before
  invoking its backend, and checks the peer UID on the Unix socket.
- Collected diagnostics are redacted before the output bound and before they
  can reach a result payload, prompt, trace, or log.

## Configuration, status, and serve

The node agent reads a versioned JSON configuration (see
`docs/ARCHITECTURE.md#agent-foundation`):

```bash
node-agent status --config /etc/ops-agent/agent.json
node-agent serve --config /etc/ops-agent/agent.json
```

`status` validates the document and prints a redacted summary without network
access. `serve` connects over mTLS, runs assignments through the grant gate,
reconnects with bounded exponential backoff and jitter, and exits 0 on
Ctrl-C/SIGTERM. The enrollment token is read from its own file and never logged.

Resource measurement scripts:

```bash
python3 scripts/measure-resources.py ./target/debug/node-agent \
  --operation host.memory.inspect --request-id measure-1
python3 scripts/measure-serve-idle.py ./target/debug/node-agent
```

## Build, test, and run

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

cargo test -p agent-journal
cargo test -p agent-enrollment -p agent-session -p agent-control -p agent-transport
cargo run -q -p node-agent -- \
  --operation host.memory.inspect \
  --request-id local-smoke-1 \
  --pretty
```

Full workspace suite: **256 passed, 0 failed** (authorization 17, config 7, contracts 7,
control 29, control-api 9, control-plane 7, core 10, diagnostics 8, dispatch 2,
enrollment 10, gate 14, helper 10, journal 15, mcp 5, observability 7, outbox 4,
pki 7, policy 6, protocol 4, redaction 10, session 20, transport 18, CLI 10,
ops-console 3, playbook 5, runner 1, services 9).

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

The transport proves a versioned mTLS handshake, durable single-use enrollment,
session resume/rotation, session checks, and journal-before-send ordering on
loopback. R1c adds policy, approvals, grants, durable authorization, the gate,
and the outbox; R1d adds durable session resume; R2 adds the CA-side certificate
library, the typed helper protocol, and redaction.

Still missing before this can be called an operations platform: a production
identity provider, token rotation, CA key custody, external CRL/OCSP
enforcement, a distributed queue or cross-process job ownership, a deployed
executor service (the loop is a library), a host-outcome probe for
reconciliation, a distributed owner for job and session state, signing-key
custody, a MySQL certificate table, a real root helper with verified privilege
separation, a deployed MCP service, and observability/load/failure testing.

The next safe increment is an operator reconciliation workflow and CA key
custody, followed by real privilege separation and external telemetry
exporters. Any R1+ privileged operation
must not be added before the real helper's privilege boundary and local
authorization path are implemented and verified; the current helper is a tested
protocol boundary with a mock backend, not a root service.
