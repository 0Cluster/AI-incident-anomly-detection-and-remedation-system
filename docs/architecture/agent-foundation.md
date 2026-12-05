# Agent Foundation (Phase 1)

**Status:** Implemented and tested for the locally verifiable parts. The real
privileged helper, a distributed control plane, and production deployment are
not part of this phase.

## 1. Module boundaries

```text
apps/node-agent            CLI: one-shot diagnostics, status, serve loop
crates/agent-config        strict versioned config + env overrides + token file
crates/agent-observability bounded redacted recorder + JSON logger
crates/agent-core          request validation, local policy, timeout, output bound
crates/agent-policy        deterministic R0 allowlist
crates/agent-diagnostics   bounded /proc and statvfs collectors, typed snapshots
crates/agent-protocol      typed operation registry and result envelope
crates/agent-runner        connect -> verify -> execute -> report loop
crates/agent-transport     gRPC/mTLS transport and assignment boundary
crates/agent-gate          local grant verification and assignment execution
```

Future phases add identity/PKI (already present), policy/approval (present as
libraries), and the privileged helper (protocol present, real root service not
implemented).

## 2. Configuration

`agent-config` loads a bounded JSON document (`schema_version = 1`), applies an
allowlist of `OPS_AGENT_*` environment overrides, and validates every field:

- identifiers via `agent_contracts::validate_id`;
- `https://` control endpoint only;
- 64-character lowercase hex trusted grant key;
- `max_concurrent_jobs` 1–32, `max_results_per_session` 1–10 000;
- heartbeat 1 s–10 min; reconnect initial ≤ max ≤ 5 min;
- diagnostics must be registered R0 operations.

Unknown fields, missing fields, unknown overrides, and out-of-range values fail
with stable codes. The enrollment token is read separately from its file,
returned as `SecretToken`, and redacted from `Debug`.

## 3. Logging and shutdown

`agent-observability::JsonLogger` writes one bounded JSON line per event to a
caller-supplied sink. Fields are redacted before serialization; a record over
16 KiB is replaced with a bounded marker. It is not `tracing`/OTel.

`node-agent serve` stops on Ctrl-C/SIGTERM with exit code 0. `status` is a
one-shot command with no network access.

## 4. Bounds

- one assignment at a time in the runner; bounded mpsc channel;
- bounded message size (1 MiB), output (64 KiB), config (64 KiB), log line
  (16 KiB), event ring (1 000), certificate registry (10 000), playbook registry
  (10 000);
- per-operation timeouts from the versioned registry;
- max hops in the AI workflow and bounded diagnostics allowlist.

## 5. Health/status

`node-agent status --config <path>` prints a redacted JSON document with the
service version, validated configuration summary, the six R0 operations, and
`privileged_operations: false`. It does not claim a live control-plane
connection.

## 6. systemd

`deploy/systemd/ops-agent.service` runs as `ops-agent` with
`NoNewPrivileges`, strict filesystem protection, syscall filtering, and bounded
memory/CPU. `ops-helper.{socket,service}` are templates for a future root
helper. They pass `systemd-analyze verify` syntax checking (apart from the
expected missing-binary warning) but are **not installed or runtime tested**.

## 7. Tests

```text
cargo fmt --all -- --check                            PASS
cargo clippy --workspace --all-targets -- -D warnings PASS
cargo test --workspace                               239 passed, 0 failed
```

Phase 1 additions: `agent-config` 7 tests, JSON logger 4 tests, `node-agent`
4 unit tests, and a `serve` end-to-end test that runs the real binary against a
loopback mTLS transport with real config/TLS/token files, dispatches one
authorized R0 job, and verifies a successful exit plus `succeeded` in both the
control store and the agent journal. The pre-existing 5 CLI integration tests
still pass.

## 8. Resource measurements

Environment:

```text
Host:     Arch Linux, Intel Core i3-10110U (4 logical CPUs), 7 735 MiB RAM
Toolchain Rust 1.99.0, Cargo 1.99.0, Python 3.14.8
Profile:  cargo build (debug)
Method:   remote-agent/scripts/measure-resources.py (one child per run,
          ru_maxrss/CPU from getrusage)
          remote-agent/scripts/measure-serve-idle.py (samples /proc RSS and
          CPU ticks for 8 s, then SIGTERM)
```

One-shot CLI (`node-agent --operation <op>`):

```text
peak RSS: 12 664 – 12 908 KiB (~12.4–12.6 MiB) across the six R0 operations
wall:     2.2 – 5.1 ms
exit:     0
```

Idle `serve` in reconnect backoff against a closed local endpoint:

```text
RSS median/peak: 10 396 KiB (~10.2 MiB) over 16 samples
CPU average:     0.0 % over 8 s
SIGTERM exit:    0 (graceful)
network:         not measured per process
```

These measurements are below the 40 MiB and 1 % initial targets, but they are
**not** a claim about a loaded agent or a remote VPS: there is no concurrent
job load, no long-running soak, and no per-process network measurement. The
targets remain targets, not guarantees.

## 9. Known limitations

- `serve` now sends heartbeats at the cadence returned by `ServerHello` and
  counts acknowledgements; the loopback runner test asserts at least one ack.
  The serve path is tested for one session; a long-running reconnect storm is
  not.
- The grant verifier is recreated per connection, so replay memory does not
  survive a reconnect (grants are short-lived and single-use).
- Certificate rotation, agent updates, and fleet coordination are later phases.
- No privileged operation exists, so the helper boundary has only a mock
  backend.
- The systemd units are templates and have not been installed.
