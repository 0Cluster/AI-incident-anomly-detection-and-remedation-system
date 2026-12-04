# Remote Agent Foundation

This workspace is the first Rust increment of the remote infrastructure
operations track. It is deliberately offline and unprivileged.

## Current scope

Implemented:

- A versioned, typed operation protocol with six R0 read-only host diagnostics.
- A deterministic local allowlist that denies unknown, version-mismatched,
  non-R0, approval-required, and argument-bearing requests.
- Bounded Linux collectors for CPU/load, memory, root filesystem, mounts,
  network counters, and uptime.
- One shared execution core that enforces request validation, the operation
  timeout, and the final output bound.
- A `node-agent` CLI that emits one structured JSON result and uses distinct
  exit codes for success, rejected requests, and execution failures.
- Unit and CLI integration tests. No live service, root privilege, network, or
  credential is required.

Not implemented in this increment:

- gRPC/Tonic transport, TLS/mTLS, enrollment, machine identity, heartbeats, and
  reconnection.
- A privileged helper process or Unix-domain-socket boundary.
- Remote job dispatch, durable journals, duplicate detection, or cancellation.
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

## Safety properties

- No shell, SQL, filesystem path, URL, tenant ID, or arbitrary command is
  accepted.
- No network listener or outbound connection exists.
- No privileged helper is called. There are no R1-R4 operations in this build.
- Arguments must be an empty JSON object; extra keys are rejected.
- Unknown operation names are rejected without fuzzy matching.
- Local policy is enforced even if a future central policy is unavailable.
- Each file read is capped at 64 KiB; lists are capped at 32 entries.
- Each operation has a 2-second registry timeout and a 64 KiB result bound.
- Diagnostics errors and timeouts return explicit structured failures, never
  empty success.
- Request IDs are bounded to 128 non-control characters.

## Build, test, and run

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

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

The timeout bounds the caller. A blocking `/proc` read is short-lived here; a
future operation with cancellable or subprocess work must use a real kill or
cancellation path rather than relying on the timeout alone.

The next increment should add the agent transport and enrollment boundary:
versioned Protobuf messages, gRPC bidirectional streaming, TLS 1.3/mTLS,
short-lived single-use enrollment tokens, machine identity, heartbeats,
reconnection with jitter, bounded channels, and a durable job journal. The
privileged helper and any R1+ operation must not be added before the local
authorization and grant-validation boundary is designed.
