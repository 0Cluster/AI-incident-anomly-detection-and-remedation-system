# Agent Execution Loop

**Status:** Implemented and tested on loopback (`agent-runner`). It is the
agent-side loop that consumes transport assignments through the local grant
gate and reports bounded results. It is not a daemon: there is no systemd unit,
automatic reconnect, or background service in this increment.

## 1. Flow

```text
connect over mTLS
  -> send AgentHello (single-use enrollment token)
  -> start bounded heartbeat task at the server-advertised cadence
  -> receive ServerHello (session binding)
  -> for each JobAssignment:
       verify grant against the session binding (agent-gate)
       execute through AgentRuntime (local allowlist still runs)
       send JobResult with a bounded, redacted JSON payload
  -> receive JobResultAck
  -> stop after a caller-supplied number of accepted results
```

The runner never approves an operation, mints a grant, retries an uncertain
assignment, or widens the local allowlist. A denial, a rejected result, or a
closed stream is an error, never a silent success.

## 2. Result mapping

```text
OperationStatus::Ok               -> ResultStatus::Ok
OperationStatus::Denied           -> Denied       error_code=operation_denied
OperationStatus::Timeout          -> Timeout      error_code=operation_timeout
OperationStatus::InvalidArguments -> Failed       error_code=operation_invalid_arguments
OperationStatus::Unsupported      -> Failed       error_code=operation_unsupported
OperationStatus::Error            -> Failed       error_code=operation_failed
```

The payload is the execution core's already-redacted `data`, serialized as
JSON and truncated at 64 KiB with `truncated = true`. It is never a raw command
string or raw diagnostic text.

## 3. Server-side result handling

The transport now mirrors an accepted agent result into the durable control
store, so the control-plane lifecycle is no longer journal-only:

- the agent journal records the terminal state first;
- if the store is durable, `ControlStore::record_result` applies the same
  status mapping;
- a store failure is reported to the agent but cannot rewrite the local result.

A result is the first proof that the agent ran the job. If the server never
observed a start, it records `running` before the terminal transition instead
of rejecting a real result.

## 4. Tests

`agent-runner` has one end-to-end loopback test:

- a durable control store holds an authorized R0 job;
- the transport requires authorization and dispatches the persisted grant;
- the runner verifies it against the session binding, executes a bounded
  diagnostic, and reports the result;
- the server acknowledges it and both the agent journal and the control store
  show `succeeded`.

Full workspace: **220 passed, 0 failed** (`cargo fmt` and
`cargo clippy -D warnings` clean).

## 5. Remaining risks

- No automatic reconnect loop or graceful drain in the runner; a supervisor
  must restart it. Heartbeats are sent while a session is active.
- The runner is sequential: one assignment at a time, no concurrent job
  execution or backpressure tuning beyond the bounded channel.
- There is no cancellation handling: a server cancellation is ignored while a
  job is executing.
- The result payload is truncated at a byte boundary; a truncated UTF-8 string
  could be invalid JSON, which the server stores as opaque bytes.
- No load, crash-injection, or long-running daemon test was run.
