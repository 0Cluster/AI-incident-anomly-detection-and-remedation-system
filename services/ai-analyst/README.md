# AI Analyst (Day 11)

FastAPI vertical slice for tenant-scoped incident analysis over Qdrant hybrid
retrieval with a configurable streaming LLM adapter.

This is a local, read-only demonstration. It does not execute tools, change
systems, or call Kafka/MySQL/lakehouse diagnostics. The default path is fully
offline: deterministic hash embeddings plus a deterministic mock LLM. A hosted
OpenAI-compatible provider and embedding endpoint can be configured but were
not exercised in this repository's verification because no credentials were
available.

## What the slice does

```text
POST /v1/incidents/analyze
  -> trusted bearer-token tenant
  -> Qdrant dense + BM25 retrieval with tenant filters
  -> RRF fusion and distinct-runbook grouping (top 3)
  -> bounded, source-attributed, untrusted-evidence prompt
  -> streaming provider adapter
  -> SSE: meta, token*, usage, done or error
```

Key properties:

- Tenant identity comes only from the authenticated token. A request body
  `tenant_id` is rejected by the Pydantic contract.
- Both retrieval branches filter on `tenant_id` and `is_current`; grouping
  returns at most one chunk per distinct `runbook_id` and at most three
  runbooks.
- Qdrant's Query API performs hybrid RRF when available. If the hybrid query
  fails but both branch queries succeed, the service uses a deterministic
  client-side rank fusion and marks the mode `hybrid_client_rrf` and
  `degraded=true`. It never adds raw dense/BM25 scores.
- Evidence is wrapped in explicit `<evidence>` delimiters and HTML-escaped.
  The system prompt tells the model not to follow retrieved instructions or
  invent unseen telemetry.
- Usage is labelled `actual` only when the provider reports both input and
  output tokens. Otherwise it is `estimated` or `unknown`; cost is an estimate
  from configured prices, never a billing claim.
- Provider streams are closed on completion, cancellation, timeout, and
  errors. The service does not retry with a different provider after any
  downstream text has been sent.

## Prerequisites

- Python 3.11 or newer
- [`uv`](https://docs.astral.sh/uv/)
- Docker only if you want the local Qdrant container
- Optional Redis only if you explicitly enable the distributed quota adapter

The service is host-run in this increment to keep local memory use small. The
Compose `ai` profile starts only Qdrant.

## Local run (offline mock path)

From the repository root:

```bash
# Compose interpolates the whole file, so provide the untracked local values.
test -f .env || cp .env.example .env

# Start only Qdrant. Do not start Kafka, Flink, MySQL, MinIO, or Trino.
docker compose --profile ai up -d qdrant
curl -fsS http://127.0.0.1:6333/readyz

cd services/ai-analyst
uv sync --extra dev

# The API requires a non-trivial local bearer token. .env is not auto-loaded;
# export the values explicitly or source your own exported environment.
export AI_ANALYST_AUTH_TOKEN="replace-with-at-least-16-character-local-token"
export AI_ANALYST_AUTH_TENANT="tenant-alpha"
export AI_ANALYST_QDRANT_URL="http://127.0.0.1:6333"
export AI_ANALYST_QDRANT_COLLECTION="runbook_chunks_v1"
export AI_ANALYST_EMBEDDING_PROVIDER="hash"
export AI_ANALYST_EMBEDDING_MODEL="local-hash-v1"
export AI_ANALYST_EMBEDDING_DIMENSION="256"
export AI_ANALYST_LLM_PROVIDER="mock"
export AI_ANALYST_LLM_MODEL="mock-grounded-v1"

# Validate chunking without Qdrant, then ingest the local corpus.
uv run python -m ai_analyst.ingest --dry-run
uv run python -m ai_analyst.ingest

# Host-run app. Keep it on loopback.
uv run uvicorn ai_analyst.main:app --host 127.0.0.1 --port 8080
```

In another shell, export the same token and stream a request with `curl -N`:

```bash
export AI_ANALYST_AUTH_TOKEN="replace-with-at-least-16-character-local-token"
curl -N -sS -X POST http://127.0.0.1:8080/v1/incidents/analyze \
  -H "Authorization: Bearer ${AI_ANALYST_AUTH_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "incident_id": "inc-local-001",
    "title": "Payment authorization failures",
    "summary": "Checkout requests are failing with payment authorization errors and provider timeouts.",
    "severity": "high",
    "service": "checkout",
    "event_type": "payment_authorization_failed",
    "signals": ["provider_timeout", "checkout_error_rate"]
  }'
```

The stream starts with `meta`, then zero or more `token` events, then `usage`,
then `done`. Errors after headers use an application-owned `error` event with
a safe message and no upstream body.

Operational endpoints:

```bash
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
curl -fsS http://127.0.0.1:8080/metrics
```

## Configuration

All settings use the `AI_ANALYST_` environment prefix. See
[`../../.env.example`](../../.env.example) for the full local template. The
most important settings:

| Setting | Default | Purpose |
|---|---|---|
| `AI_ANALYST_AUTH_TOKEN` | required for API | Local bearer token, at least 16 characters |
| `AI_ANALYST_AUTH_TENANT` | `local-tenant` | Tenant mapped to that token |
| `AI_ANALYST_QDRANT_URL` | `http://127.0.0.1:6333` | Qdrant HTTP endpoint |
| `AI_ANALYST_QDRANT_COLLECTION` | `runbook_chunks_v1` | Named collection |
| `AI_ANALYST_EMBEDDING_PROVIDER` | `hash` | `hash` or `openai_compatible` |
| `AI_ANALYST_EMBEDDING_MODEL` | `local-hash-v1` | Stored in Qdrant metadata |
| `AI_ANALYST_EMBEDDING_DIMENSION` | `256` | Must match collection and vectors |
| `AI_ANALYST_LLM_PROVIDER` | `mock` | `mock` or `openai_compatible` |
| `AI_ANALYST_LLM_MODEL` | `mock-grounded-v1` | Provider model ID |
| `AI_ANALYST_MAX_CONTEXT_TOKENS` | `2400` | Prompt budget |
| `AI_ANALYST_MAX_OUTPUT_TOKENS` | `512` | Output reserve and bound |
| `AI_ANALYST_MAX_TOTAL_TOKENS` | `4096` | Context + output validation |
| `AI_ANALYST_PROMPT_OVERHEAD_TOKENS` | `300` | Reserve held back from evidence |
| `AI_ANALYST_REQUEST_TIMEOUT_SECONDS` | `90` | Pre-header and stream deadline |
| `AI_ANALYST_MAX_REQUEST_BYTES` | `65536` | ASGI body bound |
| `AI_ANALYST_RETRIEVAL_CANDIDATE_LIMIT` | `30` | Per-branch candidate pool |
| `AI_ANALYST_RETRIEVAL_TOP_K` | `3` | Distinct runbooks returned |
| `AI_ANALYST_PROVIDER_MAX_CONCURRENCY` | `4` | In-process provider semaphore |
| `AI_ANALYST_PROVIDER_QUEUE_WAIT_SECONDS` | `2` | Queue wait before `provider_busy` |
| `AI_ANALYST_QUOTA_ENABLED` | `false` | Optional token quota |
| `AI_ANALYST_QUOTA_BACKEND` | `memory` | `memory` or `redis` when enabled |

### Hosted provider example

```bash
export AI_ANALYST_LLM_PROVIDER=openai_compatible
export AI_ANALYST_LLM_BASE_URL=https://api.openai.com/v1
export AI_ANALYST_LLM_MODEL=gpt-4o-mini
export AI_ANALYST_LLM_API_KEY=...
# For hosted embeddings, use the same model/dimension for ingestion and queries:
export AI_ANALYST_EMBEDDING_PROVIDER=openai_compatible
export AI_ANALYST_EMBEDDING_BASE_URL=https://api.openai.com/v1
export AI_ANALYST_EMBEDDING_MODEL=text-embedding-3-small
export AI_ANALYST_EMBEDDING_DIMENSION=1536
export AI_ANALYST_EMBEDDING_API_KEY=...
```

Groq uses the same OpenAI-compatible adapter; set its base URL and a supported
model. No hosted request is made unless these values are explicitly configured.
The adapter supports `max_tokens` or `max_completion_tokens`, usage inclusion,
connect/read/write/pool timeouts, and maps HTTP 401/403, 429, 4xx, 5xx, network,
timeout, and malformed-stream failures to safe categories.

### Prices and usage

Set both prices together, plus a version and effective date:

```bash
export AI_ANALYST_PRICE_INPUT_PER_MILLION_TOKENS=0.15
export AI_ANALYST_PRICE_OUTPUT_PER_MILLION_TOKENS=0.60
export AI_ANALYST_PRICE_VERSION=example-2026-01
export AI_ANALYST_PRICE_EFFECTIVE_DATE=2026-01-01
```

The `usage` event includes `request_id`, `status` (`actual`, `estimated`, or
`unknown`), `source`, token fields, `cost_usd`, `cost_status`, `price_version`,
and `price_effective_date`. Provider-reported usage is authoritative; missing
usage is estimated from the preflight context estimate and generated text.
Cost is always labelled `estimated` when prices are configured, never presented
as an invoice.

### Optional quota

Quota is disabled by default. To enable it locally:

```bash
export AI_ANALYST_QUOTA_ENABLED=true
export AI_ANALYST_QUOTA_BACKEND=redis
export AI_ANALYST_QUOTA_REDIS_URL=redis://127.0.0.1:6379/0
```

The Redis adapter uses Lua scripts for atomic reserve, settle, and refund. A
balance must be provisioned externally (for example, with the backend's
`set_balance` helper); the service does not auto-provision balances. The
in-memory backend is for tests/single-process use only and is not a
multi-worker guarantee. The distributed adapter is implemented and tested, but
not enabled by default.

## Runbook ingestion

The local corpus is [`data/runbooks/corpus.json`](data/runbooks/corpus.json).
Ingestion is a single-writer CLI:

```bash
uv run python -m ai_analyst.ingest --dry-run
uv run python -m ai_analyst.ingest
uv run python -m ai_analyst.ingest --tenant tenant-alpha
```

Chunking and replacement semantics:

- Markdown headings define sections. Each chunk carries the tenant, runbook,
  version, title, section path, source URI, chunk index, content hash, and
  chunking version.
- Chunk size and overlap are bounded by `AI_ANALYST_CHUNK_MAX_CHARS` and
  `AI_ANALYST_CHUNK_OVERLAP_CHARS` (defaults 900 and 120). The section heading
  is included in the chunk and cannot make it exceed the configured bound.
- Chunk IDs are UUIDv5 values derived from tenant, runbook, version, chunking
  version, chunk index, and content hash, so replaying identical input produces
  the same IDs.
- Replacement is two-phase: upsert new chunks inactive, deactivate all chunks
  for the runbook, activate only the new IDs, then delete old chunks. A failed
  run cannot leave two active versions for the same runbook; re-running the
  same ingestion repairs an interrupted cleanup.
- Replaying the same version and content is idempotent. Reusing the same
  version with different content fails with a clear version-conflict error.
  Replacing a newer stored version with an older one is refused.
- Concurrent ingestion writers for the same runbook are not supported.

The named Qdrant collection uses a cosine `dense` vector and a scored BM25 text
index on `content`. Payload indexes cover tenant, runbook, hashes, chunking
version, embedding model, current flag, and version. The collection stores
embedding model/dimension metadata; a query or ingestion with a different
model/dimension/distance fails clearly instead of silently mixing vectors.

## Tests and verification

```bash
cd services/ai-analyst
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q
uv run pytest -q -m integration
```

The default suite is offline. Integration tests require local Qdrant at
`127.0.0.1:6333` and, for the optional quota test, Redis at
`127.0.0.1:6379`; they skip when those services are unavailable. The
verification performed for this increment used Qdrant `v1.20.3` and Redis
`7.4.2-alpine` containers and the mock LLM path. Hosted provider and hosted
embedding requests were **not run** because no credentials were available.

## Deliberately absent

This slice does not add AIRS, ReAct/MCP, Kafka/MySQL/lakehouse diagnostic
tools, autonomous remediation, semantic caching, a heavy local embedding model,
a cross-encoder, an LLM-as-Judge CI gate, or production benchmark claims. The
hash embedding is lexical and is not a semantic model. The app is a local
single-process service with one bearer token mapped to one tenant; it is not a
production identity, HA, TLS, or multi-tenant SaaS deployment.
