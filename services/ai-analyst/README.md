# AI Analyst (Day 12)

FastAPI vertical slice for tenant-scoped incident analysis over Qdrant hybrid
retrieval, plus a bounded ReAct investigator that calls a standalone read-only
Platform MCP server.

This is a local, read-only demonstration. It does not mutate systems. The
original Day 11 `POST /v1/incidents/analyze` SSE path never executes tools. The
Day 12 investigation CLI reuses its retrieval/context/provider setup, then
allows only three fixed read-only diagnostic tools. The default path is fully
offline: deterministic hash embeddings, a deterministic fixture diagnostics
backend, and a deterministic mock planner or mock LLM. Hosted
OpenAI-compatible planner/judge adapters and live Kafka/MySQL adapters are
implemented but were not exercised without a hosted provider, services, and
restricted credentials.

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

## Day 12 bounded investigation path

```text
incident JSON
  -> existing tenant-scoped Qdrant retrieval and bounded runbook context
  -> host-owned ReAct runtime
       -> MCP client (stdio subprocess or in-process)
       -> standalone Platform MCP server
       -> fixture or live read-only diagnostics
  -> structured observations with evidence IDs and source timestamps
  -> evidence-limited report with uncertainty and suggested next checks
```

The three exposed tools are:

- `get_kafka_consumer_lag(consumer_group)` — allowlisted group and partition-level
  lag, bounded to 50 partitions.
- `inspect_mysql_locks()` — fixed `information_schema.innodb_trx` metadata,
  bounded to 25 rows. It returns no SQL text or parameters.
- `get_recent_error_events(source, limit)` — explicit source allowlist, limit
  1–100, redacted diagnostic metadata only, never the event payload.

The host runtime owns the policy. A run has at most five attempted tool hops,
one shared 15-second monotonic deadline, a 3-second per-tool client cap, a
4-second server cap, 4,000-character observation previews, and a 24,000-character
planner prompt. It validates every argument against the discovered JSON Schema
with `additionalProperties: false`, blocks repeated name + canonical-argument
calls, and denies unknown names without fuzzy matching. The server also
advertises `additionalProperties: false` and rejects undeclared argument keys
in inbound middleware, so a direct MCP client cannot rely on the SDK's
permissive unknown-key handling. Tool output, runbook text, and incident fields
are treated as untrusted data.

A final report can be `completed`, `incomplete`, `timeout`, `planner_error`, or
`toolbox_error`. Failures always produce a report with observations or explicit
uncertainty; they never become empty success. A confirmed root cause requires a
high-confidence finding that cites a successful diagnostic tool observation
with usable data. A no-data result cannot support confirmation. Runbook evidence
alone is not enough.

### Run the investigation demo

The default fixture backend does not require Kafka or MySQL. It does use Qdrant
for the existing retrieval step, because the flow must reuse real RAG context.

```bash
cd services/ai-analyst
uv sync --extra dev
docker compose -f ../../compose.yaml --profile ai up -d qdrant
uv run python -m ai_analyst.ingest --dry-run
uv run python -m ai_analyst.ingest

cat > /tmp/incident.json <<'JSON'
{
  "incident_id": "inc-day12-demo",
  "title": "Checkout errors with ingestion lag",
  "summary": "Checkout payment failures increased while ingestion lag and lock waits rose.",
  "severity": "high",
  "service": "checkout-api",
  "event_type": "payment.failed",
  "signals": ["consumer lag rising", "checkout lock wait"]
}
JSON

uv run python -m ai_analyst.investigate \
  --incident-file /tmp/incident.json \
  --tenant tenant-alpha \
  --planner mock \
  --transport stdio
```

`--transport stdio` launches `python -m ai_analyst.platform_mcp` as a real MCP
subprocess. `--transport in-process` skips the subprocess and is useful for
tests. `--planner provider` uses the existing
`AI_ANALYST_LLM_PROVIDER`/`AI_ANALYST_LLM_MODEL` adapter and remains bounded by
the same runtime.

The command prints one JSON `InvestigationRun`. Logs go to stderr and contain
only run/tenant hashes, tool names, statuses, latency, hop counts, and
durations.

### Standalone MCP server

```bash
# Default local transport:
uv run ai-analyst-mcp --transport stdio

# Optional SDK Streamable HTTP. Requires a configured static bearer token:
PLATFORM_MCP_HTTP_AUTH_TOKEN="replace-with-at-least-16-character-token" \
  uv run ai-analyst-mcp --transport streamable-http
```

stdio is the verified local transport. Legacy MCP SSE is not used. The HTTP
path uses the SDK's Streamable HTTP app, requires a bearer token, and defaults
to loopback; it was not exercised end-to-end in this increment. The static
bearer is not OAuth.

The MCP process is launched for one trusted tenant. Tenant IDs are not tool
arguments. The SQL fixtures and event queries do not add a tenant predicate
because the existing `events` schema has no tenant column, so this remains a
single-tenant local deployment rather than a shared multi-tenant isolation
claim.

Install the optional live client libraries only when needed:

```bash
uv sync --extra dev --extra platform
export PLATFORM_MCP_BACKEND=live
export PLATFORM_MCP_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092
export PLATFORM_MCP_MYSQL_HOST=127.0.0.1
export PLATFORM_MCP_MYSQL_USER=replace-with-read-only-user
export PLATFORM_MCP_MYSQL_PASSWORD=replace-with-read-only-password
```

Live Kafka/MySQL calls are **NOT RUN** in the recorded verification. The MySQL
account must be restricted and read-only; the Python process uses a fixed
query and a read-only transaction but cannot prove the database grant policy.

### RAG evaluation gate

```bash
uv run python -m ai_analyst.evaluation
```

The deterministic fixture harness loads 20 synthetic cases and reviewed
fixture judge outputs. It reports faithfulness, answer relevance, and context
relevance separately. A case passes only at faithfulness ≥ 4/5 with no
unsupported high-impact claim. The gate requires at least 17/20 passes and zero
inconclusive cases. Judge timeouts, unavailable providers, malformed JSON,
out-of-range scores, and unknown evidence IDs are inconclusive and never pass.

Recorded fixture result:

```text
20 cases, 17 passed, 3 failed, 0 inconclusive, gate_passed=true
average faithfulness 4.55, answer relevance 4.60, context relevance 4.30
```

The fixture judge is a regression harness, not a hosted-judge quality claim.
There is no existing 50-case suite or composite threshold in this repository.
`--judge provider` uses the same strict harness through the existing provider
adapter; it requires credentials and was **NOT RUN**.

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

Day 12 settings use separate prefixes and are not loaded from `.env`
automatically; export them in the shell:

| Setting | Default | Purpose |
|---|---|---|
| `PLATFORM_MCP_BACKEND` | `fixture` | `fixture` or `live` |
| `PLATFORM_MCP_SCOPE_TENANT` | `tenant-alpha` | Trusted process tenant; not a tool argument |
| `PLATFORM_MCP_ALLOWED_CONSUMER_GROUPS` | `ingestion-service-consumer,detection-engine` | Comma-separated Kafka allowlist |
| `PLATFORM_MCP_ALLOWED_ERROR_SOURCES` | `checkout-api,payment-api,ingestion-service` | Configured subset of the static source enum |
| `PLATFORM_MCP_TOOL_TIMEOUT_SECONDS` | `4` | MCP server per-tool timeout |
| `PLATFORM_MCP_MAX_KAFKA_PARTITIONS` | `50` | Partition response cap |
| `PLATFORM_MCP_MAX_LOCK_ROWS` | `25` | Lock-row response cap |
| `PLATFORM_MCP_MAX_ERROR_ROWS` | `100` | Error-event row cap |
| `PLATFORM_MCP_MAX_OUTPUT_CHARS` | `12000` | Tool JSON response cap |
| `PLATFORM_MCP_HTTP_AUTH_TOKEN` | unset | Required static bearer for HTTP transport |
| `AI_ANALYST_REACT_MAX_TOOL_HOPS` | `5` | Hard maximum 5 |
| `AI_ANALYST_REACT_DEADLINE_SECONDS` | `15` | Hard maximum 15 seconds |
| `AI_ANALYST_REACT_TOOL_TIMEOUT_SECONDS` | `3` | Runtime per-tool cap |
| `AI_ANALYST_REACT_MAX_OBSERVATION_CHARS` | `4000` | Observation preview bound |
| `AI_ANALYST_REACT_MAX_PROMPT_CHARS` | `24000` | Planner prompt bound |

`PLATFORM_MCP_MYSQL_USER` and `PLATFORM_MCP_MYSQL_PASSWORD` are required only
for `PLATFORM_MCP_BACKEND=live`. The MySQL account must be separately restricted
to read-only metadata. `PLATFORM_MCP_KAFKA_BOOTSTRAP_SERVERS`,
`PLATFORM_MCP_MYSQL_HOST`, `PLATFORM_MCP_MYSQL_DATABASE`, and related values
also have local defaults; see `platform_mcp/settings.py`.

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
uv sync --extra dev
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q -m 'not integration'
uv run pytest -q -m integration
uv run python -m ai_analyst.evaluation
```

The default/offline suite requires no Kafka, MySQL, Flink, Qdrant, MinIO,
Trino, Redis, or hosted LLM. Integration tests are the Day 11 Qdrant/Redis
tests; they skip when those services are unavailable. The recorded Day 12
verification used Qdrant `v1.20.3`, Redis `7.4.2-alpine`, the fixture
diagnostics backend, and the mock planner:

```text
ruff format --check: PASS
ruff check: PASS
mypy: PASS (44 source files)
offline pytest -m 'not integration': 121 passed, 4 deselected
integration pytest -m integration: 4 passed
full pytest: 125 passed
evaluation gate: 20 cases, 17 passed, 3 failed, 0 inconclusive,
                 gate_passed=true
```

The stdio smoke launches a real Platform MCP subprocess; the in-process tests
use the SDK `Client(MCPServer)` API. Live Kafka/MySQL diagnostics, hosted
planner/judge calls, and Streamable HTTP were **NOT RUN** because services or
credentials were unavailable.

## Deliberately absent

This slice still does not add AIRS, arbitrary SQL/shell tools, autonomous
remediation, Kafka/Flink deployment, a MySQL schema redesign, Kubernetes,
semantic caching, a heavy local embedding model, a cross-encoder, a vector
database change, or production benchmark claims. The hash embedding is lexical
and is not a semantic model. The app is a local single-process service with one
bearer token mapped to one tenant; it is not a production identity, HA, TLS, or
multi-tenant SaaS deployment. The MCP diagnostic process is single-tenant local
configuration; its SQL queries do not add a tenant predicate because the
existing `events` table has no tenant column.
