# Day 12: Bounded ReAct Incident Investigator and Platform MCP Tools

**Status:** Implemented and verified offline with the deterministic fixture
diagnostics backend, the deterministic mock planner, a live local Qdrant
`v1.20.3`, and a real stdio MCP subprocess. Live Kafka/MySQL adapters, hosted
LLM planning, hosted judging, and the optional Streamable HTTP transport were
**NOT RUN** because the corresponding services or credentials were not
available.

This note documents Day 12 only. The Day 11 SSE analysis endpoint remains the
grounded RAG path; Day 12 adds a separate bounded investigation path that reuses
its retriever, context builder, provider abstraction, and source attribution.

## Scope

Included:

- A standalone read-only Platform MCP server using MCP Python SDK `2.3.0`
  (`mcp==2.3.0`).
- Exactly three diagnostic tools:
  - `get_kafka_consumer_lag(consumer_group)`
  - `inspect_mysql_locks()`
  - `get_recent_error_events(source, limit)`
- A deterministic fixture diagnostics backend and optional lazy live Kafka
  (`confluent-kafka==2.16.2`) and MySQL (`pymysql==1.2.4`) adapters behind the
  `platform` package extra.
- stdio as the default local transport and an opt-in SDK Streamable HTTP
  transport with a required static bearer token. Legacy MCP SSE is not used.
- A host-owned bounded ReAct runtime using the existing
  `ai_analyst.providers.base.LLMProvider` abstraction. No LangChain, CrewAI, or
  generic agent framework was added.
- A deterministic mock planner for offline tests/demo and a provider-backed
  planner for a configured hosted model.
- A deterministic 20-case RAG evaluation harness with separate faithfulness,
  answer-relevance, and context-relevance scores and a 17/20 gate.

Explicitly absent:

- Arbitrary SQL, shell, filesystem, write, restart, deployment, or mutation
  tools.
- An Iceberg metrics tool. No safe metrics adapter exists in the repository, so
  it was omitted rather than invented.
- Autonomous remediation. Report next checks are suggestions; nothing executes
  them.
- A production OAuth identity provider, multi-tenant shared database isolation,
  HA, TLS, benchmarking, or hosted-model quality claims.
- A 50-case RAG suite or composite threshold. No such suite exists in this
  repository.

## Flow

```text
authenticated incident request
  |
  +-- existing RunbookRetriever (tenant-scoped Qdrant dense + BM25)
  +-- existing assemble_context (bounded runbook evidence, source IDs)
  |
  +-- ReActRuntime (host owns policy)
  |     +-- tool discovery over MCP
  |     +-- registered-name allowlist + JSON Schema validation
  |     +-- 5 attempted-hop cap
  |     +-- one shared 15-second monotonic deadline
  |     +-- duplicate name + canonical-arguments suppression
  |     +-- per-tool timeout, output truncation
  |     +-- redacted telemetry only
  |
  +-- MCP client (in-process test client or stdio subprocess)
  |     +-- Platform MCP server
  |           +-- fixed read-only adapters
  |           +-- fixture or live backend
  |
  +-- structured observations
  +-- evidence IDs E1..En, source timestamps, runbook IDs S1..Sn
  +-- final report: summary, findings, root-cause status, uncertainty,
      suggested next checks
```

The MCP protocol is the tool boundary, not the orchestration or authorization
layer. The host runtime enforces the allowlist, budgets, duplicate suppression,
argument validation, truncation, and final-report policy even though the MCP
server also annotates tools as read-only.

## Platform MCP server

Entry points:

```bash
cd services/ai-analyst
uv run ai-analyst-mcp --transport stdio
# Optional HTTP requires PLATFORM_MCP_HTTP_AUTH_TOKEN:
uv run ai-analyst-mcp --transport streamable-http
```

The server is built with the SDK v2 high-level `MCPServer`; tests use the
in-process `Client(MCPServer)` API. The stdio test launches a real subprocess
with `StdioServerParameters` and calls a tool through the client.

Tool contracts are bounded Pydantic models. The runtime also discovers the
server's generated JSON Schemas and validates every planner argument object
with `jsonschema` Draft 2020-12, forcing
`additionalProperties: false` for runtime dispatch. This second validation is
host policy, not a substitute for MCP's shape validation.

The server advertises `additionalProperties: false` on all three generated
schemas and rejects undeclared argument keys in an inbound middleware before
dispatch. That guard is necessary because the SDK's generated argument model
ignores unknown keys; a direct MCP client must not be able to send `sql` and
have it silently dropped.

### Tool boundaries

| Tool | Allowed input | Returned data | Hard bounds |
|---|---|---|---|
| `get_kafka_consumer_lag` | One non-empty identifier, max 128 chars, allowlisted consumer group | Group state, member count, partition offsets/lag, observation time, source metadata | 50 partitions, 12,000 output chars, per-tool timeout |
| `inspect_mysql_locks` | No arguments | Fixed `information_schema.innodb_trx` metadata: transaction ID, state, start/wait times, row counts, observation time, source metadata | 25 rows, 12,000 output chars, per-tool timeout |
| `get_recent_error_events` | Explicit static source enum plus configured subset; limit 1–100 | Event ID, event type, event timestamp, observation time, source metadata. No event payload. | 100 rows, 12,000 output chars, per-tool timeout |

Error sources are currently `checkout-api`, `payment-api`, and
`ingestion-service`; the process may restrict the configured subset. Consumer
groups are configured through
`PLATFORM_MCP_ALLOWED_CONSUMER_GROUPS`. Unknown names, unknown sources, empty
groups, oversized groups, and out-of-range limits fail validation or
authorization before the adapter executes.

The MySQL query is a fixed constant over `information_schema.innodb_trx`; it
does not return `trx_query` or parameters. It starts a read-only transaction.
The deployment must use a restricted read-only database account; that account
policy is configuration, not something the Python process can prove. The
repository's Compose MySQL has `performance_schema` disabled, which is why the
fixed query does not use `performance_schema.data_locks`.

The error-event query is a fixed constant over the existing `events` table,
filtering `source` and a fixed set of error-like `event_type` patterns. It
never returns the `payload` column and does not accept SQL fragments.

The fixture backend reads `data/diagnostics/fixture.json`. It exists for
offline tests and demos, not as evidence about a real incident. The live
backend is selected with `PLATFORM_MCP_BACKEND=live`; imports are lazy and
fail with `dependency_unavailable` if the optional packages are missing.
Live Kafka/MySQL behavior was not exercised without running services.

### Transport, authorization, and timeouts

- stdio is the default local/Inspector path. The host launches one subprocess
  for one investigation and closes the client session at the end.
- Streamable HTTP is available through the SDK's HTTP app and
  `run_streamable_http_async`. It is not legacy MCP SSE. It requires a bearer
  token of at least 16 characters; the built-in verifier is a local static
  token, not OAuth or a production identity provider. The HTTP path was not
  run end-to-end.
- The server process is launched with a trusted `PLATFORM_MCP_SCOPE_TENANT`.
  Tenant IDs are not tool arguments and are not accepted from the model.
- Server per-tool timeout defaults to 4 seconds. The runtime uses the remaining
  shared deadline and a default 3-second per-tool cap, so no call can reset the
  run clock.
- Tool row/partition/output caps are applied adapter-side and again on the
  final mapping before returning.
- The server uses `ToolError` with safe categories such as
  `not_authorized`, `dependency_unavailable`, `tool_timeout`, and
  `diagnostic_error`. It does not return raw driver exception messages.

Read-only MCP annotations are advertised, but the runtime does not rely on
them for authorization. The static host allowlist, fixed adapters, and
schema validation remain authoritative.

## Bounded ReAct runtime

### Planning

`ProviderReActPlanner` sends one strict JSON decision request through the
existing streaming provider interface. It reuses the Day 11 context's bounded,
source-attributed user message but replaces the old "no tools" system policy
with the Day 12 read-only planner policy. Runbook evidence, tool observations,
and incident fields are explicitly labeled untrusted data. Embedded
instructions are not executed.

The deterministic `MockReActPlanner` selects only discovered tools and always
produces a conservative, evidence-limited report. It never confirms a root
cause from correlation alone.

The planner may return exactly one of:

```json
{"thought":"...","tool":"registered_name","arguments":{...}}
```

or:

```json
{
  "thought":"...",
  "report":{
    "summary":"...",
    "root_cause_status":"confirmed|not_confirmed|unknown",
    "findings":[{"statement":"...","evidence_ids":["E1"],"confidence":"low"}],
    "uncertainty":["..."],
    "suggested_next_checks":["..."]
  }
}
```

Malformed JSON, extra fields, both/neither decision forms, an empty decision,
oversized output, or schema-invalid output is a planner error. There are no
retries.

### Host-owned limits

| Boundary | Default | Enforcement |
|---|---|---|
| Attempted tool hops | 5 | Counted before unknown, invalid, duplicate, failed, or successful dispatch; a sixth proposal is blocked and recorded as `hop_budget_exhausted` |
| Shared deadline | 15 s | One monotonic deadline covers discovery, planner calls, and tool calls; per-hop timers are never reset |
| Per-tool timeout | 3 s runtime, 4 s server | `asyncio.timeout` around the client call plus adapter timeouts |
| Tool output | 4,000 chars observation preview; 12,000 chars server payload | Truncation is explicit; retry is not attempted |
| Prompt | 24,000 chars | Provider planner truncates with an explicit host marker; the run records truncation |
| Tools | 8 max discovered; static allowlist of 3 | Extra discovered names are ignored; unknown proposed names are denied without fuzzy matching |

A repeated name plus canonically serialized arguments is blocked before
dispatch. Distinct arguments for the same tool are allowed. The runtime never
passes free-form SQL, shell, tenant IDs, or arbitrary URLs to a tool.

### Status and report policy

Structured observations use explicit statuses: `ok`, `invalid_arguments`,
`unknown_tool`, `duplicate_call`, `tool_timeout`, `tool_error`,
`tool_unavailable`, `hop_budget_exhausted`, and `deadline_exceeded`. An empty
result list is `ok` with message `no matching data`; a dependency failure is
not converted into empty success.

Run status is one of `completed`, `incomplete`, `timeout`, `planner_error`, or
`toolbox_error`. Timeout, planner failure, toolbox failure, and exhausted
budget always produce a non-empty fallback report with uncertainty and safe
next checks, never an empty success.

Final report rules enforced by the runtime:

- Evidence references are host-owned. Tool evidence receives `E1..En` and
  retains the observation timestamp; runbook evidence retains `S1..Sn` and the
  retrieval timestamp.
- A finding citing an evidence ID that was not observed rejects the final
  report and produces a fallback report.
- A `confirmed` root cause requires a high-confidence finding citing at least
  one successful diagnostic tool observation with usable data. A no-data result
  is still recorded, but it cannot support confirmation. Runbook context alone
  is not enough.
- High-confidence findings without successful tool evidence are downgraded.
- All report text is bounded and redacted; the report always includes
  uncertainty and suggested next checks.
- The runtime does not execute next-check text.

The runtime cannot semantically prove every sentence, so an overclaim that is
neither `confirmed` nor flagged by a judge remains a model-quality risk. The
bounded policy and evidence citation checks reduce, but do not eliminate, that
risk.

## RAG evaluation regression harness

The harness is deterministic and offline by default:

```bash
cd services/ai-analyst
uv run python -m ai_analyst.evaluation
# same code path for a hosted judge, without retries:
uv run python -m ai_analyst.evaluation --judge provider
```

Case fixtures are in `data/eval/cases.json`; reviewed fixture judge outputs are
in `data/eval/judge_outputs.json`.

Each case has a case ID, question, retrieved chunks with IDs, answer, expected
relevant IDs, required facts, optional forbidden claims, and a scenario tag.
The suite contains 20 cases covering normal operation plus missing evidence,
irrelevant retrieval, unsupported claims, prompt injection in retrieved text,
and conflicting telemetry.

The strict judge output has bounded integer scores for faithfulness, answer
relevance, and context relevance; an unsupported-high-impact-claim flag and
text; a concise rationale; and cited chunk IDs. Malformed JSON, missing fields,
extra fields, out-of-range scores, unknown chunk IDs, provider failure, and
timeout are invalid or inconclusive. The harness rejects a final report that
cites unknown evidence.

Gate policy:

- faithfulness must be at least 4/5;
- an unsupported high-impact claim fails regardless of other scores;
- at least 17 of 20 cases must pass;
- any inconclusive case prevents the gate from passing;
- answer relevance and context relevance are reported separately and do not
  replace the faithfulness gate.

Observed deterministic result:

```text
case_count=20 passed=17 failed=3 inconclusive=0 gate_passed=true
average_faithfulness=4.55
average_answer_relevance=4.60
average_context_relevance=4.30
```

The three designed failures are the unsupported-claim case, the
prompt-injection-followed case, and the conflicting-telemetry case that selects
one side without acknowledging the conflict.

This fixture judge is a regression harness, not a hosted-model quality claim.
The provider judge uses the existing provider adapter and is covered by mocked
tests only. The repository has no existing 50-case suite and no composite
threshold to preserve; the 17/20 gate and the separate relevance scores are
new and explicit.

## Security and redaction

- No tool accepts SQL, shell commands, filesystem paths, arbitrary URLs, or
  tenant IDs.
- Kafka/MySQL adapters use fixed operations and allowlists. Error-event output
  excludes the payload column.
- Live credentials come from environment configuration only. No credentials
  are accepted as tool arguments or from model output.
- Logs contain run/correlation IDs, tenant hashes, tool names, statuses,
  latency, hop counts, and durations. They do not contain raw prompts, tool
  payloads, or secrets.
- Redaction covers common bearer tokens, `sk-` keys, AWS access-key IDs,
  key/value token patterns, e-mail addresses, and sensitive mapping keys such
  as token, password, secret, authorization, content, payload, evidence,
  messages, and prompt.
- Redaction is pattern/key based, not a general DLP engine. Unlisted secret
  formats and unstructured PII can pass through; false positives and negatives
  are possible. This is defense in depth around narrow tool fields, not a
  guarantee.

The MCP process is bound to one configured tenant for this local increment.
The SQL diagnostic queries do not add a tenant predicate because the existing
`events` schema has no tenant column. A shared multi-tenant deployment would
need a trusted tenant/resource enforcement layer outside the model. That is a
documented limitation, not an implemented SaaS isolation claim.

## Verification evidence

Environment:

```text
Python 3.14.8 (project requires >=3.11)
uv with committed uv.lock
mcp 2.3.0
jsonschema 4.26.0
Qdrant qdrant/qdrant:v1.20.3 (live host smoke and optional integration)
Redis redis:7.4.2-alpine (optional Day 11 quota integration)
fixture diagnostics backend
mock planner
mock provider for ordinary tests
```

Commands and observed results on 2026-12-04:

```bash
cd services/ai-analyst
uv sync --extra dev
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q -m 'not integration'
uv run pytest -q -m integration
uv run pytest -q
```

```text
ruff format --check: PASS (68 files already formatted)
ruff check: PASS
mypy: PASS (44 source files)
offline suite: 121 passed, 4 deselected
integration subset: 4 passed
full suite with Qdrant and Redis: 125 passed
```

The 4 integration tests are the existing Day 11 Qdrant and Redis tests and were
passed with live local containers. The default offline suite includes the new
MCP in-process tests, stdio subprocess smoke, ReAct tests, redaction tests, and
evaluation tests. New tests require no Kafka, MySQL, Flink, Qdrant, MinIO,
Trino, Redis, or hosted LLM.

A real host-run stdio smoke used Qdrant, the local corpus, the fixture
diagnostics backend, and the mock planner:

```text
status=completed, hops=3, dispatched=3, timed_out=false
retrieval_mode=hybrid, degraded=false
context sources S1..S3
observations: get_recent_error_events ok E1,
              get_kafka_consumer_lag ok E2,
              inspect_mysql_locks ok E3
root_cause_status=not_confirmed
evidence count=6 (3 runbook + 3 tool)
```

The MCP server was a real `python -m ai_analyst.platform_mcp` stdio subprocess,
not an in-process shortcut.

### Not run

- Live Kafka and MySQL diagnostic queries: **NOT RUN**. No running services
  or restricted credentials were used.
- Hosted OpenAI-compatible planner and judge: **NOT RUN**. No credentials.
- Streamable HTTP transport end-to-end: **NOT RUN**. The SDK path and static
  bearer configuration are implemented and unit-constructed only.
- A semantic retrieval-quality benchmark or production load test: **NOT RUN**.
- The 20 RAG cases are synthetic and use precomputed fixture judge outputs;
  this is not evidence that a hosted judge is calibrated.

## Acceptance coverage

| # | Criterion | Evidence |
|---:|---|---|
| 1 | Three read-only tools, no generic SQL/shell | `test_platform_mcp.py` discovery/contract tests |
| 2 | Valid/invalid arguments for each tool, including undeclared keys | `test_platform_mcp.py` |
| 3 | In-process MCP discovery and calls | `test_platform_mcp.py` |
| 4 | Real transport smoke | `test_mcp_transport.py` stdio subprocess |
| 5 | Unknown tools never reach a handler | `test_platform_mcp.py`, `test_react_runtime.py` |
| 6 | ReAct final with zero tools | `test_react_runtime.py::test_final_with_zero_tools` |
| 7 | Successful tool evidence | `test_successful_tool_call_and_evidence_id` |
| 8 | Invalid arguments and unknown tools | `test_invalid_arguments_never_reach_tool`, `test_unknown_tool_never_reaches_toolbox` |
| 9 | Repeated-call block | `test_repeated_identical_call_is_blocked` |
| 10 | Exactly five hops and sixth blocked | `test_exactly_five_attempted_hops_and_sixth_blocked` |
| 11 | Shared deadline | `test_shared_deadline_is_not_reset_per_operation`, `test_deadline_expiry_before_final_report` |
| 12 | Tool failure and no empty success | `test_tool_error_is_preserved_and_report_is_graceful` |
| 13 | Truncation and incomplete report | `test_large_observation_is_truncated_and_marked`, `test_planner_error_returns_incomplete_report` |
| 14 | Confirmation requires tool evidence | `test_confirmed_root_cause_with_only_runbook_evidence_is_downgraded` |
| 15 | 20 synthetic cases and required categories | `test_evaluation.py`, `data/eval/cases.json` |
| 16 | 16/20 fails, 17/20 passes | `test_gate_fails_at_16_of_20`, `test_fixture_gate_passes_at_17_of_20` |
| 17 | Unsupported high-impact claim fails | `test_unsupported_high_impact_claim_fails_even_at_faithfulness_5` |
| 18 | Invalid output and timeout never pass | `test_invalid_judge_output_is_inconclusive_not_a_pass`, `test_judge_timeout_is_inconclusive_not_a_pass` |
| 19 | Redaction tests and limits | `test_redaction.py` |
| 20 | Existing RAG path remains intact | Day 11 tests included in the 125-test run |

## Known limitations

- The fixture backend proves protocol and policy behavior, not the correctness
  of Kafka or MySQL telemetry.
- Live adapters are lazy optional dependencies. After `uv sync --extra dev`,
  install `uv sync --extra dev --extra platform` to make them importable.
- The Kafka Admin `list_consumer_group_offsets` call is wrapped in a bounded
  thread operation; cancellation is bounded at the client and runtime layers,
  but Python cannot forcibly stop a thread already inside the client.
- The MySQL adapter requires the expected `events` table and `innodb_trx`
  metadata. A read-only account is a deployment requirement not proven here.
- The static HTTP bearer is not OAuth and the MCP process is single-tenant
  local configuration. No shared multi-tenant tenant predicate exists in the
  SQL diagnostics.
- The runtime's evidence checks are structural and policy-based; they do not
  prove the semantic truth of every report sentence.
- The RAG gate is synthetic and fixture-judged. It protects regression behavior
  and edge-case handling, not hosted-model accuracy.
- No production benchmark, semantic embedding, cross-encoder, vector database
  change, Kafka/Flink deployment, MySQL schema redesign, or Kubernetes work is
  included.
