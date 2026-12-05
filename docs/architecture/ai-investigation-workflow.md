# AI Investigation Workflow

**Status:** Implemented and tested as a deterministic, dependency-injected
state machine in `services/ai-analyst/ai_analyst/workflow.py`. It is not yet
wired to the Java incident API, Rust MCP gateway, hosted LLM, Qdrant, or
Langfuse. Those adapters are injected by the caller and are not implemented in
this increment.

## 1. Explicit state graph

The engine records these states in order and in a redacted trace:

```text
INCIDENT_CREATED → COLLECT_INITIAL_EVIDENCE → BUILD_HYPOTHESES
→ SELECT_DIAGNOSTICS → REQUEST_REMOTE_INSPECTION → ANALYZE_OBSERVATIONS
→ COLLECT_MORE_EVIDENCE → ROOT_CAUSE_ASSESSMENT → PROPOSE_REMEDIATION
→ POLICY_EVALUATION → HUMAN_APPROVAL → AUTHORIZED_EXECUTION
→ POST_EXECUTION_VERIFICATION → RESOLUTION_ASSESSMENT → COMPLETE
```

Short-circuit states (deny, insufficient evidence, no approval, no grant) go
straight to `COMPLETE` with a corresponding `ResultStatus`.

## 2. Evidence and hypotheses

`Evidence` is typed as fact, inference, assumption, recommendation, tool
output, or verification. Tool output is always marked untrusted. Instruction-like
lines in tool output are replaced with `[FILTERED_UNTRUSTED_INSTRUCTION]` before
the text can enter a prompt.

Every `Hypothesis` carries description, supporting and contradicting evidence
IDs, confidence, missing information, and a recommended next diagnostic. The
engine can conclude `insufficient_evidence`; it never fabricates observations.

Only allowlisted R0 diagnostics may be requested. The number of inspection hops
is bounded (default 6, hard cap 6).

## 3. Mandatory boundaries

- **Policy** is a separate port. A missing policy port fails closed with DENY.
- **Approval** is a separate port. The proposer can never approve their own
  proposal; self-approval raises a validation error.
- **Grant** minting is a separate protected port. The engine never signs a
  grant; a missing or mismatched grant blocks execution.
- **Execution** is a separate port and is only called after policy, approval
  (when required), and an exact grant digest match.
- **Verification** is explicit. A command result of `ok` is not resolution;
  without separate verification evidence the result is `unresolved`.

`REQUIRE_ADDITIONAL_EVIDENCE` and `REQUIRE_APPROVAL` stop the workflow without
execution. No AI approval tool exists.

## 4. Trace redaction

Every trace event passes through `redact_trace_data`, which redacts keys such as
`password`, `token`, `secret`, `authorization`, `api_key`, and `_key` suffixes,
including nested dictionaries and lists. Trace events carry state, code, and
bounded structured data only — no raw prompts or diagnostic payloads.

## 5. Trace export

`ai_analyst.tracing` provides W3C `traceparent` parsing and generation,
redacted bounded span attributes, a bounded local exporter with a pluggable
sink, and JSON Lines export. No network egress happens. A `WorkflowTracer`
attached to the engine records one span per state transition, and a test proves
the exported JSONL carries no proposer identity or secrets.

## 6. Tests and commands

```bash
cd services/ai-analyst
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q -m 'not integration'
```

Result: **142 passed, 4 deselected**. Of those, 15 are workflow tests
covering the full allow path, approval and separation of duties, missing or
mismatched grants, deny and additional-evidence paths, insufficient evidence,
prompt-injection filtering, diagnostic allowlisting and hop bounds, trace
redaction, the full state sequence, and strict proposal validation.

No hosted LLM, Qdrant, Kafka, MySQL, or root privilege was used.

## 7. Remaining work

- Adapters that connect the workflow to the Java incident API, the Rust MCP
  gateway, a real policy engine, an authenticated approval service, and a
  protected signing authority.
- Persistent workflow state across process restarts.
- Qdrant-backed RAG and a real Langfuse/OTel collector adapter; the local
  exporter is not a hosted integration.
- End-to-end fixture run from incident creation through verification.
