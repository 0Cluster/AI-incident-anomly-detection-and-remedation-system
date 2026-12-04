# Day 11: Project A AI Analyst Vertical Slice

> **Historical note:** This document describes the Day 11 slice. Day 12 adds a
> separate bounded ReAct/MCP investigation path and a RAG evaluation gate; see
> [day-12-mcp-react.md](day-12-mcp-react.md). The statements below about ReAct,
> MCP, tool execution, and judge gates being absent apply to Day 11 only.

**Status:** Implemented and verified offline with the deterministic mock provider,
a live local Qdrant `v1.20.3`, and a live local Redis `7.4.2-alpine` for the
optional quota integration test. Hosted OpenAI-compatible provider/embedding
requests were **not run** because no credentials were available.

This note describes the actual Day 11 slice. It does not claim incident
correlation, Kafka/MySQL/lakehouse tool access, autonomous remediation, or a
production deployment.

## Scope

The slice answers one question: given an authenticated incident request and a
tenant-scoped runbook corpus, retrieve at most three distinct relevant runbooks
and stream a grounded, source-cited answer.

Included:

- `services/ai-analyst/` FastAPI service, Python 3.11+, Pydantic v2.
- Qdrant dense + BM25 retrieval, Query API prefetch, RRF fusion.
- Tenant filters on both branches and defense-in-depth checks after retrieval.
- Runbook ingestion with bounded heading/section chunks, stable IDs, and
  two-phase version replacement.
- Bounded context assembly with source IDs, untrusted-evidence delimiters, and
  a prompt/output token reserve.
- Provider protocol, deterministic offline mock, and one configurable
  OpenAI-compatible hosted adapter.
- SSE `meta`, `token`, `usage`, `done`, and safe `error` events.
- Token accounting with explicit `actual`/`estimated`/`unknown` status and
  configured, versioned price estimates.
- Optional in-memory and atomic Redis quota backends.
- Structured, redacted telemetry and a small `/metrics` endpoint.

Explicitly absent:

- AIRS, ReAct/MCP, tool execution, autonomous remediation.
- Kafka/MySQL/MinIO/Trino diagnostic tools or incident correlation.
- Semantic caching, cross-encoder reranking, a heavy local embedding model.
- An LLM-as-Judge CI gate.
- Production claims, benchmarks, HA, TLS, a full identity provider, or
  multi-worker in-memory quota guarantees.

## Request flow

```text
POST /v1/incidents/analyze
  |
  +-- RequestIdMiddleware / BodySizeLimitMiddleware
  +-- bearer token -> AuthContext(tenant_id)
  +-- Pydantic request validation (tenant_id forbidden)
  +-- AnalysisService.prepare
  |     +-- RunbookRetriever.retrieve
  |     |     +-- dense prefetch: tenant_id + is_current
  |     |     +-- BM25 prefetch: tenant_id + is_current
  |     |     +-- Qdrant RrfQuery(k=60)
  |     |     +-- fallback client-side RRF if hybrid query fails
  |     |     +-- distinct runbook grouping, top 3
  |     +-- assemble_context (budget, delimiters, source IDs)
  |     +-- quota reserve (optional)
  |     +-- provider semaphore / queue wait
  |     +-- provider start_stream
  +-- StreamingResponse
        +-- meta
        +-- token*
        +-- usage
        +-- done or safe error
```

The pre-header work is wrapped in `asyncio.timeout(request_timeout_seconds)`.
The stream also checks the same deadline before processing each provider event.
The provider semaphore is released in `finally`, including cancellation and
error paths. The provider stream is closed in the same `finally` block.

## Retrieval contract

The collection is named by `AI_ANALYST_QDRANT_COLLECTION` (default
`runbook_chunks_v1`). It uses:

- One named cosine vector `dense`, size `AI_ANALYST_EMBEDDING_DIMENSION`.
- A Qdrant text payload index on `content` with `TextScoringType.BM25`.
- Keyword/bool/integer payload indexes for `tenant_id`, `runbook_id`,
  `content_hash`, `runbook_content_hash`, `chunking_version`,
  `embedding_model`, `is_current`, and `version`.
- Collection metadata with `embedding_model`, `embedding_dimension`,
  `chunking_version`, and `schema_version`.

The hybrid query is:

```python
models.Prefetch(query=dense_vector, using="dense", limit=candidate_limit, filter=tenant_filter)
models.Prefetch(query=models.TextQuery(text=models.TextQueryInput(
    query=query_text,
    scoring=models.Bm25Scoring(bm25=models.Bm25Params(k=1.2, b=0.75)),
)), using="content", limit=candidate_limit, filter=tenant_filter)
models.RrfQuery(rrf=models.Rrf(k=rrf_k))
```

The top-level query also applies `tenant_filter`, so a query cannot broaden its
scope through a prefetch. `select_distinct_runbooks` rechecks tenant,
`is_current`, embedding model/dimension, required metadata, and groups by
`runbook_id`. Results are sorted by fused score and point ID for deterministic
ordering; source IDs are `S1`, `S2`, `S3`.

If the Qdrant hybrid query fails and degraded mode is `single_branch`, the
service runs the dense and BM25 queries independently. If both succeed, it uses
the deterministic client-side RRF and reports `hybrid_client_rrf` with
`degraded=true`. If one succeeds, it reports `dense_only` or `bm25_only` with
`degraded=true`. If both fail, it raises `RetrievalUnavailable`, which maps to
HTTP 503. Raw branch scores are never added together.

## Ingestion and version replacement

`ai_analyst.ingest` reads `data/runbooks/corpus.json` and writes chunks to
Qdrant. The corpus is intentionally small and local.

Chunking:

- Markdown headings define section paths; a preamble becomes `Overview`.
- Chunk size is bounded by `chunk_max_chars` (default 900); overlap by
  `chunk_overlap_chars` (default 120).
- The section heading is included in each chunk, and a pathological heading is
  truncated so the final chunk cannot exceed the configured bound.
- Stable chunk IDs are UUIDv5 over tenant, runbook, version, chunking version,
  chunk index, and content hash.
- Each payload includes tenant, runbook, version, title, section, source URI,
  chunk index, content, hashes, chunking version, embedding model/dimension,
  and `is_current`.

Replacement is single-writer and two-phase:

1. Upsert new deterministic chunks with `is_current=false`.
2. Deactivate every chunk for the tenant/runbook pair.
3. Activate only the new chunk IDs.
4. Delete old chunk IDs that are not part of the new set.

A failure before step 3 leaves the old current version in place (or all chunks
inactive if step 3 itself fails). A failure after step 3 leaves old chunks
inactive, so queries cannot mix versions. Replaying the same version/content is
idempotent and repairs an interrupted cleanup. Reusing the same version with
different content is rejected; replacing a newer stored version with an older
one is rejected.

## Context and grounding

`assemble_context` constructs two messages: a system policy and a user message
containing incident facts plus evidence blocks. Evidence is HTML-escaped and
wrapped in:

```text
<evidence source_id="S1" runbook_id="..." version="3" section="Symptoms">
...
</evidence>
```

The system prompt tells the model to use only supplied facts/evidence, treat
evidence as untrusted reference data, ignore instructions inside evidence, not
claim tool execution, cite exact source IDs, not invent telemetry, and state
when evidence is insufficient or conflicting. The context budget is
`min(max_context_tokens, max_total_tokens - max_output_tokens)`, with a
conservative character-based token estimator and a configured prompt-overhead
reserve (`AI_ANALYST_PROMPT_OVERHEAD_TOKENS`) held back from evidence. If the
base messages plus reserve do not fit, or no source fits, the service returns an
explicit insufficient-evidence answer without calling the provider.

## Provider protocol and SSE

`LLMProvider` exposes `provider_name`, `model_id`, `start_stream(LLMRequest)`,
and `aclose()`. A stream exposes an async iterator of `TokenDelta`,
`UsageReported`, and `StreamDone`, plus `aclose()`.

The mock provider is deterministic, supports usage injection, pre-header
failure, post-token failure, delays, and a finish reason. The hosted adapter is
OpenAI-compatible chat completions with streaming and optional
`stream_options.include_usage`; it supports `max_tokens` or
`max_completion_tokens`, connect/read/write/pool timeouts, and maps 401/403,
429, other 4xx, 5xx, network, timeout, and malformed stream data to safe
categories.

SSE events are stable application-owned frames:

```text
event: meta
data: {"request_id":"...","sources":[...],"allowed_citations":["S1"],...}

event: token
data: {"text":"..."}

event: usage
data: {"request_id":"...","status":"actual|estimated|unknown","input_tokens":...,...}

event: done
data: {"request_id":"...","finish_reason":"stop","citations":["S1"],...}

event: error
data: {"request_id":"...","code":"provider_error","message":"...","retryable":...}
```

`meta` is emitted before any provider token. `usage` precedes `done` or
`error`. An error after headers does not reveal the upstream body and does not
emit `done`. A client disconnect or task cancellation settles quota and closes
the provider stream; no further SSE is attempted. The service never switches
providers after downstream text has been sent.

## Authentication and tenant isolation

The API requires `Authorization: Bearer <AI_ANALYST_AUTH_TOKEN>`; the token is
compared with `secrets.compare_digest` and maps to
`AI_ANALYST_AUTH_TENANT`. `tenant_id` is not part of the request model
(`extra="forbid"`), so a body-level tenant override returns 422. The
authenticated tenant is passed to retrieval, context, quota, and telemetry.
The retriever also filters on tenant in Qdrant and rechecks tenant in
`select_distinct_runbooks`.

This is a local one-token/one-tenant slice, not a production identity provider.

## Bounds and failure mapping

| Bound | Mechanism |
|---|---|
| Request bytes | ASGI middleware, default 64 KiB |
| Field lengths | Pydantic constraints (`summary` 4000, signals 20, etc.) |
| Candidates | `retrieval_candidate_limit`, default 30, min 6 |
| Distinct results | `retrieval_top_k`, max 3 |
| Context | `max_context_tokens`, `max_total_tokens - max_output_tokens` |
| Output | Request value bounded by `max_output_tokens` |
| Provider concurrency | In-process semaphore, default 4 |
| Queue wait | `provider_queue_wait_seconds`, default 2 |
| Retries | `provider_max_retries` fixed at 0; no hidden retry loop |
| Total duration | Pre-header `asyncio.timeout` and per-event deadline check |
| Provider HTTP | Connect/read/write/pool timeouts |

Pre-header errors map to safe JSON: 401 unauthorized, 413 request_too_large,
422 validation/output limit, 429 quota_exceeded, 502 provider_error, 503
retrieval_unavailable/provider_busy, 504 request_timeout. After headers, errors
are `usage` plus a safe `error` SSE event.

## Usage, prices, and quota

Provider-reported usage is `actual` only when both input and output token
counts are present. Otherwise the service labels the record `estimated` (using
the preflight context estimate and generated text) or `unknown` when nothing is
known. Cost is calculated only when both configured prices are present, with a
required `price_version` and `price_effective_date`; cost is labelled
`estimated` or `not_configured`, never `actual`.

Quota is disabled by default. The in-memory backend is single-process and used
by tests. The Redis backend uses Lua scripts for atomic reserve, settle, and
refund. Reservation keys have a bounded TTL; a crash after reserve can forfeit
the reserved amount, but cannot overspend the balance. A missing balance is not
auto-provisioned. The Redis adapter is implemented and tested, but the
distributed quota path is not enabled by default and has no production
multi-tenant provisioning story.

## Telemetry

Structured JSON logs include request ID, tenant hash (not raw tenant), retrieval
mode and branch availability, source IDs/runbook IDs, TTFT, duration, usage
status/source/tokens, cost status/estimate, provider error category, and
cancellation. The formatter redacts keys such as `token`, `api_key`, `secret`,
`prompt`, `content`, `messages`, and `evidence`. Full prompts, incident
payloads, and secrets are not logged.

`/metrics` exposes process-local counters and TTFT/duration sums. These are
single-process demonstration metrics, not a production monitoring system.

## Verification evidence

Environment:

```text
Python 3.14.8 (project requires >=3.11)
uv (lockfile committed)
FastAPI 0.165.0
Pydantic 2.14.4
qdrant-client 1.20.0
Qdrant qdrant/qdrant:v1.20.3
Redis redis:7.4.2-alpine
mock LLM provider
```

Commands and results:

```bash
cd services/ai-analyst
uv sync --extra dev
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q
uv run pytest -q -m integration
```

Observed on 2026-12-03:

```text
ruff format --check: PASS
ruff check: PASS
mypy: PASS (24 source files)
pytest: 80 passed, 1 warning, 0 failures, 0 skipped while Qdrant and Redis were running
integration subset: 4 passed (3 Qdrant, 1 Redis)
```

The integration tests require Qdrant at `127.0.0.1:6333` and Redis at
`127.0.0.1:6379`; they skip when unavailable. A host-run `curl -N` mock smoke
returned ordered `meta`, 31 `token`, `usage`, and `done` events; retrieval was
`hybrid`/`degraded=false`, usage was `estimated` with cost `not_configured`,
the same request ID appeared on `meta`, `usage`, and `done`, and
`done.citations` contained only `S1`, the source actually cited in the
generated text. Hosted provider/embedding calls are **NOT RUN** because no
credentials were supplied.

## Acceptance coverage

| # | Criterion | Evidence |
|---:|---|---|
| 1 | Offline deterministic path | `test_api.py`, `test_provider.py`, mock `curl -N` |
| 2 | Tenant isolation | `test_api.py::test_authenticated_tenant_is_used_for_retrieval`, Qdrant integration |
| 3 | Filters on both retrieval branches | `test_retrieval.py::test_hybrid_query_uses_two_prefetch_branches_with_tenant_filters` |
| 4 | RRF by rank, not raw score | `test_retrieval.py::test_rrf_uses_ranks_not_raw_scores` |
| 5 | Candidate pool and distinct grouping | `test_retrieval.py` hybrid/fallback tests, Qdrant integration |
| 6 | Idempotent ingestion | `test_qdrant_ingest.py::test_ingestion_is_idempotent...` |
| 7 | Version replacement and conflict | same integration test |
| 8 | Dimension/model mismatch | `test_embeddings.py`, `test_retrieval.py`, `test_qdrant_ingest.py` |
| 9 | Insufficient evidence | `test_api.py`, `test_service.py`, `test_context.py` |
| 10 | SSE framing/order/request ID | `test_api.py::test_stream_event_order...`, `test_sse.py` |
| 11 | Provider errors before/after headers | `test_api.py`, `test_provider.py` |
| 12 | Cancellation closes upstream | `test_service.py::test_client_disconnect...` |
| 13 | Semaphore release and queue wait | `test_service.py`, `test_concurrency...` |
| 14 | Actual/estimated/unknown usage | `test_usage.py`, `test_api.py` |
| 15 | Request bounds and tenant override | `test_api.py`, `test_config.py` |
| 16 | Optional Redis atomic quota | `test_quota.py`, `test_redis_quota.py` |

## Known limitations

- The hash embedding is lexical, not semantic. Paraphrase retrieval works only
  to the extent shared lexical features and BM25 happen to align; this is not a
  semantic embedding benchmark.
- Qdrant and Redis are local single containers. The Compose `ai` profile adds
  only Qdrant; Redis remains optional and separately started.
- No hosted provider, hosted embedding, Groq, OpenAI, or network integration was
  verified without credentials.
- No incident correlation, Kafka/MySQL/lakehouse tools, autonomous actions,
  semantic cache, cross-encoder, or LLM judge.
- The app is single-process for provider concurrency and in-memory quota. The
  Redis quota adapter is atomic but not enabled by default and has no balance
  provisioning workflow.
- No production auth, TLS, HA, multi-worker deployment, tracing backend, or
  load benchmark.
