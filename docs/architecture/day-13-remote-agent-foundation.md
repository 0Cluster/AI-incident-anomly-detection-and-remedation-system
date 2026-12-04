# Day 13 — Remote Agent Foundation (R0 Diagnostics)

**Status:** Implemented and tested locally; network transport, enrollment,
privileged helper, control plane, policy service, approvals, grants, and MCP
gateway integration are not implemented.

## 1. Why this increment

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

## 2. Scope and boundaries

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

### Implemented

- Versioned typed protocol in `remote-agent/crates/agent-protocol`.
- Local deterministic policy in `remote-agent/crates/agent-policy`.
- Bounded Linux diagnostics in `remote-agent/crates/agent-diagnostics`.
- Shared execution core in `remote-agent/crates/agent-core`.
- Offline CLI in `remote-agent/apps/node-agent`.
- Unit and CLI integration tests.

### Deliberately not implemented

- gRPC/Tonic, Protobuf, TLS 1.3, mTLS, enrollment tokens, certificate rotation,
  heartbeats, reconnection, and bounded channels.
- Privileged helper, Unix-domain socket, local grant validation, and R1-R4
  operations.
- Durable job journal, duplicate detection, cancellation, and result
  acknowledgement.
- Central policy, approval workflows, signed execution grants, and audit.
- MCP remote-operation tools and control-plane REST APIs.
- OpenTelemetry, Langfuse, and production telemetry redaction.

## 3. Operation registry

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

## 4. Local policy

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

## 5. Diagnostics and bounds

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

## 6. Protocol and failure behavior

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

## 7. Security analysis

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

## 8. Verification evidence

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

## 9. Integration path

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

## 10. Known limitations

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
