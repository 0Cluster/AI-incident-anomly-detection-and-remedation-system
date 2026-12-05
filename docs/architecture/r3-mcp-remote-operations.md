# R3 — MCP Remote-Operation Gateway

**Status:** Implemented and tested on loopback as a Rust stdio JSON-RPC gateway
over the authenticated control API. It is not the Day 12 Java Platform MCP
server and does not execute host diagnostics. There is no operator UI, approval
minting, delivery receipt, or hosted-model integration in this increment.

## 1. Contract

`agent-mcp` speaks versioned JSON-RPC 2.0 over line-delimited JSON:

```text
initialize   -> protocolVersion, tools capability, serverInfo
ping         -> {}
tools/list   -> allowlisted tool definitions
tools/call   -> {"content":[{"type":"text","text":...}],"isError":false}
```

Every request line returns exactly one response line. The server supports only
the methods above; anything else is a JSON-RPC error.

Allowlisted tools:

```text
control.evaluate
control.submit
control.prepare_dispatch
control.dispatch
control.get_job
control.reconcile
control.record_result
control.cancel
```

There is no shell, SQL, path, file, restart, or arbitrary-command tool. The tool
list is generated from the same constant used for dispatch, so an undocumented
tool cannot be called.

## 2. Trust boundaries

- The bearer token and tenant are fixed in `McpGateway::new`; a tool argument
  cannot change them. A `tenant_id` argument naming a different tenant is
  rejected before any API call.
- Approvals are accepted only as externally produced signed JSON in the
  `approval` argument. The gateway never issues an approval and cannot be used
  as an approval authority. A forged object is rejected by the API server's
  grant/approval binding.
- `resolution` and `status` are enums checked locally before the RPC; there is
  no requeue or retry path.
- Every tool result passes through `agent_redaction::Redactor::redact_json`
  before it reaches MCP content, a trace, or a log.
- The API client is behind a tokio mutex; tool calls are serialized per gateway
  instance rather than sharing a mutable tonic client unsafely.

## 3. Proposal and remediation flow

`control.evaluate` is the read-only proposal step: it returns the policy effect
and reason without creating a job. `control.submit` is the only creation step,
and it binds the exact host, agent, job, operation, version, parameter hash, and
playbook version. `control.prepare_dispatch` exposes the signed grant envelope,
`control.dispatch` sends it to a connected session, and `control.reconcile`
resolves an uncertain send to a terminal state. This is a proposal → authorized
submission → dispatch → explicit resolution flow; it does not autonomously
approve or remediate.

## 4. Tests

```text
agent-mcp          3 tests
Full workspace   202 passed, 0 failed
```

Coverage:

- `initialize` and `tools/list` return the versioned contract and only the
  allowlisted tools; a shell tool is rejected;
- a tool cannot override the tenant and a forged approval is rejected by the
  API;
- an end-to-end submit → dispatch → get → reconcile flow works through the
  gateway against the authenticated API on loopback.

No hosted model, real MCP client, external service, or root privilege was used.

## 5. Remaining risks

- This is a custom line-delimited JSON-RPC transport, not the full MCP spec
  (no stdio content-length framing, resources, prompts, or sampling).
- Tool input schemas are permissive objects; field validation is manual.
- Redaction is best-effort text/JSON redaction, not a data-loss-prevention
  boundary.
- Tool calls have no per-caller rate limit, budget, or audit sink.
- Dispatch does not wait for an agent receipt; an uncertain send is reported
  and must be reconciled explicitly.
- No load, fault-injection, or multi-client test was run.
