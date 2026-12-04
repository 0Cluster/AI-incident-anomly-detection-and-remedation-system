# Day 14 — Durable Job Journal and `UNKNOWN_OUTCOME`

**Status:** Implemented and tested locally. Transport, enrollment, machine
identity, privileged helper, central policy, approvals, signed grants, outbox,
and control-plane APIs are not implemented.

## 1. Why this increment

Day 13 established an offline, unprivileged R0 diagnostics core. It could
validate a request, apply a local allowlist, collect bounded host telemetry, and
return a structured result. It had no durable record that a job existed, no
crash-recovery state, and no protection against dispatching the same job twice
or blindly retrying an operation whose outcome was unknown.

The master specification requires:

- persist job state before dispatch,
- never blindly retry non-idempotent uncertain operations,
- represent `UNKNOWN_OUTCOME` explicitly,
- keep result and state handling separate from the transport.

This increment adds those properties as a local Rust library. It deliberately
does not add a network transport. A journal that is not yet reachable remotely
is still useful: it is the durability boundary every future transport must call.

## 2. Scope

```text
caller
  -> JobIntent (job id, operation id, version, parameter hash)
  -> Journal::assign
       -> validate intent against the registry
       -> append + flush + sync_data
       -> Created | AlreadyAssigned | Conflict
  -> dispatch (future transport)
  -> mark_running
  -> mark_succeeded / mark_failed / mark_unknown_outcome
```

There is no dispatcher in this increment. The journal records what the caller
intends to do and what happened. A future control plane or agent transport owns
dispatch and result delivery.

## 3. State machine

```text
assigned -> running -> succeeded
                    -> failed
                    -> unknown_outcome -> running (idempotent retry only)
                                        -> succeeded
                                        -> failed
                                        -> cancelled
assigned -> cancelled
```

| From | To | Method | Attempts | Error code |
|---|---|---|---:|---|
| `assigned` | `running` | `mark_running` | +1 | cleared |
| `assigned` | `cancelled` | `cancel` | unchanged | none |
| `running` | `succeeded` | `mark_succeeded` | unchanged | none |
| `running` | `failed` | `mark_failed` | unchanged | required |
| `running` | `unknown_outcome` | `mark_unknown_outcome` | unchanged | required |
| `unknown_outcome` | `running` | `begin_retry` | +1 | cleared |
| `unknown_outcome` | terminal | `resolve_unknown` | unchanged | policy below |
| `running` | `unknown_outcome` | `recover_running` | unchanged | `agent_restarted` |

Terminal states are `succeeded`, `failed`, and `cancelled`. They cannot
transition again. `unknown_outcome` is explicitly non-terminal but is not a
licence to retry.

`begin_retry` refuses a non-idempotent job before writing anything. An operator
may still reconcile that job with `resolve_unknown`, which is an explicit human
decision rather than an automatic retry.

## 4. Durability and idempotency

The journal is a single append-only JSON Lines file.

- `assign` validates the intent, appends the record, flushes, and calls
  `sync_data` before returning `Created`.
- A repeated assignment with the same job ID, operation, version, and parameter
  hash returns `AlreadyAssigned`. It does not append and does not authorize a
  second dispatch.
- A repeated assignment with a different intent returns `Conflict`.
- Every transition appends a new full record; the last record for a job ID wins
  on replay.
- An exclusive advisory lock is held for the lifetime of the `Journal` value, so
  two processes cannot own the same file.
- A trailing line without a newline is treated as a torn append, truncated on
  reopen, and not replayed. Any complete malformed or out-of-order line fails
  closed.
- A newly created journal file syncs its parent directory after creation.
- Replay validates schema version, sequence order, immutable fields, timestamp
  monotonicity, attempt counts, state transitions, and the non-idempotent retry
  prohibition.

The journal does not provide an outbox, replication, a distributed transaction,
or cross-system delivery. A successful append is local durability only.

## 5. Crash recovery

If the process exits after `mark_running` and before a terminal result is
appended, reopening the journal leaves the job in `running`. The caller must call
`recover_running`, which changes every running record to `unknown_outcome` with
the machine code `agent_restarted`.

This is conservative: the operation may have completed on the host, or it may
never have arrived. For an idempotent operation, `begin_retry` is allowed. For a
non-idempotent operation, automatic retry is refused and an operator must
resolve the record.

## 6. Validation and secret handling

- Job IDs are non-empty, at most 128 characters, and contain no control
  characters.
- Operation IDs must exist in the closed registry and match the registry
  version.
- The idempotency flag is derived from the registry, not supplied by the caller,
  and is re-validated on replay.
- The parameter hash must be a lowercase 64-character SHA-256 hex digest. This
  crate validates the binding but does not compute the digest yet.
- Error codes are limited to 64 lowercase ASCII letters, digits, `_`, `.`, or
  `-`. Raw exception text, prompts, credentials, and telemetry are rejected.
- The record contains no result payload, command, path, or raw parameters.
- Attempts are capped at 100.

The parameter digest must eventually be computed over a canonical representation
that includes the tenant, host, agent, operation, version, and exact parameters.
That binding is not implemented here.

## 7. Security analysis

| Threat | This increment |
|---|---|
| Duplicate dispatch | Duplicate assignment returns `AlreadyAssigned`; the caller must not dispatch on that outcome. |
| Crash after dispatch | Reopen leaves `running`; `recover_running` marks `unknown_outcome`. |
| Blind retry of a non-idempotent operation | `begin_retry` refuses; replay also rejects such a transition. |
| Tampered journal | Complete malformed entries and invalid transitions fail closed. |
| Concurrent writers | One exclusive advisory lock per journal file. |
| Secret leakage through errors | Error codes are bounded machine strings; raw messages are rejected. |
| Arbitrary operation | Operation IDs must exist in the closed registry. |
| Privilege escalation | No privileged operation or helper exists. |
| Cross-tenant access | No tenant or network input exists yet; the future transport must bind tenant from authenticated identity. |
| Replay of a remote request | No remote request or nonce exists yet; grant/nonce binding is future work. |

The journal is not an audit log for external consumption and is not tamper-proof
against a local privileged attacker. It is a local durability and state-safety
mechanism.

## 8. Verification evidence

Environment:

```text
Rust 1.99.0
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
cargo test --workspace: 47 passed, 0 failed
```

New journal tests (15):

| Area | Tests |
|---|---:|
| Durable assignment and reopen | 1 |
| Duplicate/terminal idempotency and conflicts | 2 |
| Happy-path transitions and terminal immutability | 1 |
| Unknown outcome, retry, non-idempotent refusal | 2 |
| Restart recovery and operator resolution | 2 |
| Cancellation | 1 |
| Intent validation | 1 |
| Error-code bounds | 1 |
| Torn tail (including truncation and a later append), corrupt line, file lock | 3 |
| Deterministic listing | 1 |

The tests use real temporary files, reopen the journal, append a torn tail
manually, append a corrupt complete line, and contend for the advisory lock.
No test uses a network, database, or external service.

## 9. Known limitations

- No transport, enrollment, machine identity, mTLS, heartbeats, or remote
  dispatch.
- No outbox, replication, cross-process transaction, or result-payload storage.
- No control-plane job API, central policy, approval, signed grant, or audit.
- No privileged helper or R1-R4 operation.
- The journal is local to one agent process. It is not a distributed job store.
- The parameter hash is validated but not computed; canonical parameter binding
  is future work.
- The journal is not tamper-proof against a local privileged attacker.
- Journal schema and operation versions are closed. An operation-version bump or
  record-shape change requires a migration or a new journal schema; older
  records otherwise fail closed.
- No performance, disk-growth, or long-running journal benchmark was run.

## 10. Next increment

The next increment should add the versioned transport and enrollment boundary:

1. Protobuf contracts for hello, heartbeat, capabilities, job assignment,
   progress, result, cancellation, and errors.
2. gRPC bidirectional streaming with TLS 1.3 and mTLS.
3. Short-lived single-use enrollment tokens stored only as hashes.
4. Machine identity bound to tenant, host, environment, and capabilities.
5. A transport that calls `assign`, `mark_running`, and a terminal transition
   from the journal rather than keeping state in memory.
6. The privileged helper and signed grants only after the local grant-validation
   boundary is designed and tested.
