# Remote Agent Workspace

This workspace is the Rust track of the remote infrastructure operations work.
It is deliberately offline and unprivileged. It currently contains two
independently testable pieces:

1. A typed R0 host-diagnostics core with a local allowlist.
2. A durable, append-only job journal with an explicit `unknown_outcome` state.

It is **not** a deployable remote agent. There is no network listener,
enrollment, machine identity, transport, privileged helper, or central policy.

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
- Unit, journal, and CLI integration tests. No live service, root privilege,
  network, or credential is required.

Not implemented in this increment:

- gRPC/Tonic transport, Protobuf contracts, TLS/mTLS, enrollment, machine
  identity, heartbeats, and reconnection.
- A privileged helper process or Unix-domain-socket boundary.
- Remote dispatch, an outbox, cross-process transactions, or replication.
- Central policy, approvals, signed grants, control-plane APIs, and audit.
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
│   ├── agent-policy/       # local R0 allowlist and deterministic decisions
│   ├── agent-diagnostics/  # bounded /proc and statvfs collectors
│   ├── agent-journal/      # durable job intent and state machine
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
- The parameter hash must be a lowercase 64-character SHA-256 hex digest. This
  crate validates it but does not compute it; the future grant/transport layer
  must derive it from canonical parameters.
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

## Safety properties

- No shell, SQL, filesystem path, URL, tenant ID, or arbitrary command is
  accepted by the diagnostics core.
- No network listener or outbound connection exists.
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

## Build, test, and run

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

cargo test -p agent-journal
cargo run -q -p node-agent -- \
  --operation host.memory.inspect \
  --request-id local-smoke-1 \
  --pretty
```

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

The journal proves durable intent and state transitions, but it is not yet wired
to a transport or control plane. The next increment should add versioned
Protobuf contracts, gRPC bidirectional streaming, TLS 1.3/mTLS, short-lived
single-use enrollment tokens, machine identity, heartbeats, and bounded
channels. The privileged helper and any R1+ operation must not be added before
the local authorization and grant-validation boundary is designed and tested.
