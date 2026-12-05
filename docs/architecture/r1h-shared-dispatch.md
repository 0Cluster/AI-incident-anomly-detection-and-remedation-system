# R1h — One Shared Dispatch and Reconciliation Coordinator

**Status:** Implemented and tested on loopback. The control API and the mTLS
transport now call the same `agent-dispatch` library for planning, dispatch-state
ordering, failed-send policy, and reconciliation. This is still a local library:
there is no distributed queue, leader election, lease, or cross-process
ownership of a job.

## 1. Why this increment

R1f exposed `PrepareDispatch`, R1g added a `Dispatch` RPC and a failure policy,
and R1e/R1g had a transport-side adapter. Each path repeated the same decisions:
which jobs are authorized, when `dispatched` is persisted, what a failed send
means, and how an uncertain job is resolved. Duplicated logic is exactly where
a blind retry or a missing authorization check would appear first.

R1h moves those decisions into one crate, `agent-dispatch`, and makes both
adapters call it.

## 2. Shared coordinator

`agent-dispatch` provides:

```text
prepare(store, tenant)          -> Vec<DispatchPlan>
DispatchPlan::assignment(now)   -> agent.v1 JobAssignment
mark_dispatched(store, …)       -> persist before send
reconcile(store, …)             -> terminal, one-shot resolution
send_failure(store, …, policy)  -> DispatchOutcome, no retry
```

`DispatchPlan` contains the job fields plus bounded `GrantEnvelope` JSON and
the expiry and nonce from the signed grant. `assignment` refuses a plan whose
advertised fields disagree with the grant or whose expiry has passed. Signature
and nonce verification still happen in `agent-transport` and `agent-gate`.

`DispatchFailurePolicy` is defined once:

- `LeaveDispatched` — the job stays `dispatched` for an explicit decision;
- `MarkUnknownOutcome` — terminal `unknown_outcome` with reason
  `transport_send_failed`.

Neither variant requeues or retries. Pre-dispatch failures (no grant,
mismatched grant, expired grant, bad plan) do not change state.

## 3. Two adapters, one coordinator

`agent-transport`:

- `dispatch_pending_authorized` calls `prepare`, then `mark_dispatched`, then
  `TransportService::assign` for each plan;
- `with_control_store_mut` gives the shared coordinator access to the durable
  store without exposing it globally;
- `reconcile_job`, `control_job`, and `reconciliations` delegate to the shared
  functions.

`agent-control-api`:

- `PrepareDispatch` uses the same `prepare`, so plans are identical to the
  transport's view;
- a new `Dispatch` RPC attaches an optional `TransportService`, marks dispatch
  through the shared coordinator, sends the assignment, and applies the same
  failure policy;
- without an attached transport, `Dispatch` fails with `FailedPrecondition`
  rather than silently pretending to deliver.

Both adapters still use the same durable `ControlStore` shape, but each process
owns its own store handle. There is no cross-process lock beyond the store's
exclusive file lock and no leader election.

## 4. Tests

```text
agent-dispatch       2 tests
agent-control-api    8 tests (3 new: dispatch RPC paths)
Full workspace     195 passed, 0 failed
```

Coverage includes:

- one plan prepared from a persisted grant becomes a valid assignment;
- altering a plan after preparation is rejected;
- dispatch RPC with no connected session marks `dispatched` and, under
  `MarkUnknownOutcome`, terminates with `transport_send_failed`;
- explicit reconciliation after a failed RPC send is terminal;
- dispatch without an attached transport is rejected.

## 5. Remaining risks

- A process still owns one store file. Two control-plane processes with two
  handles to different files can disagree; there is no shared queue.
- `Dispatch` uses a shared `TransportService` clone. It assumes the session ID
  names a connected agent; tenant/host/agent mismatch is checked after the
  dispatch record, so a wrong session leaves a job needing reconciliation.
- No delivery receipt from the agent is awaited. `Dispatched` means queued to
  the transport, not executed.
- `PrepareDispatch` and `Dispatch` can both prepare the same job if called
  concurrently in different processes; only the store's state transition
  prevents a double send within one store handle.
- No load, crash-injection, or multi-process test was run.
