# Distributed AI Event & Incident Intelligence Platform

A 15-day capstone monorepo with two resume projects:

1. **Distributed AI incident platform**: event ingestion, incident persistence, lakehouse analytics, and an AI-assisted investigation workflow.
2. **Rust infrastructure operations agent**: typed, policy-controlled remote diagnostics starting from a bounded, unprivileged R0 core. The earlier Rust LSM-tree storage-engine idea is deferred and is not part of the remote-operations claims.

The repository is built in small, verifiable increments. The current
post-capstone increments are **R1c–R1h/R2b/R3/R4**, building on the R1b durable
enrollment in the mTLS transport, the R1a durable control-plane store, the
Day 15 mTLS gRPC transport, the Day 14 durable job journal, the Day 13 offline
Rust R0 diagnostics core, the Day 12 bounded ReAct investigation and read-only
Platform MCP slice, the Day 11 tenant-scoped Qdrant retrieval, the Day 8
Iceberg/Trino baseline, the Day 7 Flink job, and the Day 6 bounded Kafka
consumer.

R1c adds exact-match central policy, approvals bound to the exact job,
Ed25519-signed execution grants, a local grant gate, durable authorization, an
authorized-only outbox, and a control-plane facade. R1d adds durable session
registration/resume with rotating hashed tokens and bounded reconnect backoff.
R1e adds persisted signed grants to the `agent.v1` assignment envelope and an
mTLS dispatch adapter that verifies a grant before the job is journaled.
R1f adds a versioned control-plane gRPC API and explicit reconciliation for
uncertain sends. R1g adds tenant-bound API authentication with hashed tokens,
optional mTLS, and a dispatch path that reconciles failed sends instead of
retrying. R1h adds one shared dispatch/reconciliation coordinator used by both
the control API and the transport adapter. R2b adds durable certificate
metadata and revocation enforcement at gRPC Open. R3 adds an allowlisted MCP
stdio gateway over the authenticated control API. R4 adds a bounded redacted
recorder and deterministic synthetic load tests. R2 adds a CA-side certificate
lifecycle library, a typed Unix-domain-socket
helper protocol with a mock backend, and deterministic text/JSON redaction wired
into the execution core. It does not add a production identity provider or token revocation, a
distributed queue or cross-process job ownership, a deployed executor service
(the loop is a library), CA key custody, CRL/OCSP enforcement in the rustls
verifier or by external peers, end-to-end TLS-1.3 pinning, a real root helper, a
deployed MCP service or approval authority, or OpenTelemetry/Langfuse/external
telemetry exporters. The earlier Rust LSM engine work is deferred.

> **202 still means queued only.** A worker may persist accepted events to MySQL and publish them to Kafka after the response, but `202` does not wait for either the database commit or a broker acknowledgement. A crash can still lose an accepted-but-unprocessed event. There is no outbox or exactly-once claim.
>
> **Kafka idempotence is not business exactly-once.** `enable.idempotence=true` deduplicates Kafka's supported producer retries within its producer-session semantics. It does not deduplicate arbitrary repeated business events and cannot atomically include the MySQL insert.
>
> **The Day 6 consumer is at-least-once.** A database success followed by a commit failure replays; `events.event_id` makes the second insert an idempotent duplicate. An acknowledged retry/DLQ handoff followed by a commit failure can duplicate the handoff; `x-handoff-id` is the stable application-level identity. There is no outbox, Kafka transaction, exactly-once claim, retry re-drive consumer, or delay scheduler in this increment.
>
> **429 means the Redis admission quota rejected the request.** It is not a durable database or Kafka rejection. The default quota is 100 validated requests per event `source` per rolling 1-second window, using Redis server time.
>
> **Epoch fencing is not leader election.** `incidents.epoch` stores a monotonic fencing token, but no lease authority, Raft implementation, or distributed lock exists here. The caller must obtain the epoch from an external owner before protected writes.
>
> **Iceberg commits are checkpoint-scoped, not end-to-end exactly-once.** The Day 8 sink commits a snapshot when a Flink checkpoint completes. The smoke verifies that commit path with a fixture source; it does not verify a Kafka-source-to-Iceberg exactly-once pipeline. Kafka transactions still cover the Kafka sink only.
>
> **The Day 8 table is append-only.** There is no primary key, equality field, upsert, merge, or deduplication. Re-running the fixture appends duplicate alert rows and doubles the aggregate sums.
>
> **The local REST catalog is a development fixture.** It is not a production catalog service, and the server is 1.10.1 while the client/runtime is 1.11.0. No snapshot expiration, orphan-file deletion, HA, TLS, or authentication is implemented for this slice.
>
> **The Day 11/12 AI analyst is a local read-only slice.** Tenant identity comes from a single configured bearer token, not a production identity provider. The default path uses deterministic hash embeddings, fixture diagnostics, and a mock LLM/planner; hosted and live adapters were not exercised without credentials or services. The original SSE analysis endpoint does not execute tools. The Day 12 investigation path exposes only three fixed read-only diagnostics and no arbitrary SQL, shell, write, restart, or deployment path. It does not remediate systems or claim production retrieval/model quality. The MCP process is single-tenant local configuration; its SQL diagnostics do not add a tenant predicate because the existing `events` table has no tenant column.
>
> **The Rust agent remains an unprivileged R0 diagnostics core plus local libraries, not a deployed remote agent or control plane.** R1c adds central policy, approvals, Ed25519 grants, a local gate, durable authorization, and an authorized-only outbox. R1d adds durable session resume with rotating hashed tokens. R1e adds a transport adapter that sends persisted grants over mTLS and verifies them at the assignment boundary. R1f adds a versioned control API and explicit reconciliation. R1g adds tenant-bound bearer authentication with hashed tokens, mTLS, and failed-send reconciliation. R1h unifies planning and reconciliation in one shared coordinator. R2/R2b add a CA-side certificate library with durable metadata and revocation checks at gRPC Open, a typed helper protocol with a mock backend, and redaction. R3 adds an allowlisted MCP gateway. R4 adds bounded redacted telemetry. The client certificate is now bound to the enrolled tenant/host/agent identity.
>
> There is still no production identity provider, token rotation/revocation, CA key custody, external CRL/OCSP enforcement, distributed queue or cross-process job ownership, installed root helper, or deployed MCP service. The `node-agent` one-shot CLI opens no network connection; `serve` makes an outbound mTLS connection, consumes assignments through the grant gate, and has no inbound listener. The agent exposes six fixed read-only host diagnostics, accepts no arguments in the one-shot mode, and runs unprivileged. The control store and job journal are single local files with an exclusive lock; they are not distributed stores, replication layers, or cross-system transactions. rustls in the live transport negotiates TLS 1.2/1.3; the R2 TLS-1.3-only config builder is not wired to it.
>
> Measured in debug on the local Intel i3-10110U / 7.7 GiB host: the one-shot CLI peaked at 12.4–12.6 MiB RSS, and an idle `serve` in reconnect backoff used 10.2 MiB RSS and 0.0 % CPU over 8 s with a graceful SIGTERM exit. These are not benchmarks of a loaded agent or a remote VPS; per-process network and sustained load were not measured.

## Current status

### R1c–R1h/R2b–R2c/R3/R4 authorization, session resume, authorized wire grants, control API (current)

Architecture notes are organized by plane (control, data, intelligence,
execution) in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

The current workspace was verified on 2026-12-05 with Rust 1.99.0 and Cargo
1.99.0. It uses local temporary files, loopback TLS, and a local Unix socket; no
external service, root privilege, hosted credential, or benchmark was used.

- `cargo fmt --all -- --check`: **PASS**.
- `cargo clippy --workspace --all-targets -- -D warnings`: **PASS**.
- `cargo test --workspace`: **256 passed, 0 failed**.
- R1c: exact-match policy, bound approvals, Ed25519 grants, local gate, durable
  job authorization, authorized-only outbox, and control-plane facade.
- R1d: durable session registration/resume with rotating hashed tokens,
  revocation, and bounded reconnect backoff; real mTLS loopback tests cover
  rotation and replay rejection.
- R1e: persisted `GrantEnvelope` in `JobAssignment`, an mTLS dispatch adapter,
  and authorization verification before a new assignment is journaled.
- R1f: versioned `control.v1` gRPC API, dispatch plans from persisted grants,
  and durable reconciliation with no requeue path.
- R1g: tenant-bound bearer tokens with hashes only at rest, mTLS, and
  failed-send reconciliation without retry.
- R1h: one `agent-dispatch` coordinator for both adapters and a `Dispatch` RPC
  in the control API.
- R2b: durable certificate metadata and revoked/expired certificate rejection
  at gRPC Open.
- R3: allowlisted MCP tools with fixed tenant/token and redacted results.
- R4: bounded redacted event recorder, counters, and synthetic load tests.
- Service observability: bounded `/proc` discovery grouped by cgroup unit or
  container, stable instance IDs, restart tracking, CPU/RSS/threads/FDs/uptime
  sampling, TCP/HTTP health checks with failure/recovery thresholds, inventory
  reporting over the agent transport into the durable control store, control API
  `ListServices`/`GetService`, MCP `services.list`/`get`/`inspect`, AI
  service-evidence port, and a bounded EWMA + median/MAD Java detector.
- R2: CA-side issue/rotate/revoke/CRL library and TLS-1.3-only config builder,
  typed Unix-socket helper protocol with peer-UID and grant checks plus a mock
  backend, and deterministic text/JSON redaction wired into the execution core.
- R2c: the presented client certificate is bound to the enrolled tenant, host,
  and agent identity.
- Agent runner: `serve` connects over mTLS, sends heartbeats at the advertised
  cadence, executes assignments through the gate, and reports bounded results.
  An end-to-end CLI test runs the real binary against a loopback transport.
- Playbook registry: immutable, Ed25519-signed, content-hashed versions with
  trusted publishers and capability-checked selection; enforced by
  `ControlPlane::submit` when configured.
- Operator console: bounded `pending`, `plan`, `job`, and `reconcile` commands
  over the authenticated API with redacted output.
- Java operations facade: versioned `/api/v1` REST contract, deterministic
  policy, distinct-human approval with exact digests, MySQL repository with a
  transactional outbox, an at-least-once Kafka relay, and a bounded consumer
  with retry and dead-lettering.
- AI investigation workflow: explicit state graph with typed evidence,
  policy/approval/grant/execution ports, untrusted-output filtering, redacted
  trace export, and a fixture-backed FastAPI endpoint.
- Documentation: all 34 architecture notes are merged into
  [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) with per-note anchors.

Explicitly **NOT IMPLEMENTED OR NOT VERIFIED** in the current increment:

- Production identity provider, token rotation/revocation, CRL enforcement,
  operator UI, a delivery receipt, or a distributed queue; R1g/R1h paths are
  loopback-tested only.
- A single shared outbox across adapters, and a host-outcome probe that could
  suggest a reconciliation decision.
- A single distributed owner for job state or sessions.
- CA key custody, CRL/OCSP enforcement in the rustls verifier or by external
  peers, certificate-to-agent identity binding, or end-to-end TLS-1.3-only
  pinning. R2b enforces revocation from the durable record set at gRPC Open.
- A real root/setuid helper or verified privilege separation.
- A deployed MCP service, full MCP framing, operator UI, or approval authority.
- OpenTelemetry, Langfuse, external exporters, benchmarks, or production
  load/failure tests; R4 is a local bounded recorder only.
- Throughput, latency, disk-growth, crash-injection, or long-running
  measurement.

### Java operations facade and AI investigation workflow (current)

- `services/operations-service` is a local JDK `HttpServer` REST facade with a
  versioned `/api/v1` contract, deterministic risk policy, idempotent job
  submission, a human approval boundary with separation of duties, tenant-scoped
  audit, and an inert MySQL V3 migration. It is not connected to the Rust
  transport and does not use MySQL at runtime.
- `ai_analyst.workflow` implements the explicit investigation state graph with
  typed evidence, bounded allowlisted diagnostics, mandatory
  policy/approval/grant/execution boundaries, untrusted tool-output filtering,
  and redacted traces. A successful command is not resolution; separate
  verification evidence is required.
- `mvn -q test`: **221 Java tests, 0 failures, 0 errors** (4 MySQL and 2 Kafka integration tests skipped unless opt-in flags are set).
- `uv run pytest -q -m 'not integration'`: **151 passed, 4 deselected**
  (including 15 new workflow tests).
- These adapters are fixtures: no hosted LLM, Qdrant, Kafka, MySQL, or root
  privilege was used. Playbook registry, Langfuse/OTel exporters, and the full
  Java-to-Rust wiring remain unimplemented.

Full details are in
[docs/ARCHITECTURE.md#r1c-authorization-grants-outbox](docs/ARCHITECTURE.md#r1c-authorization-grants-outbox),
[docs/ARCHITECTURE.md#r1d-session-resume](docs/ARCHITECTURE.md#r1d-session-resume),
[docs/ARCHITECTURE.md#r1e-authorized-assignment-transport](docs/ARCHITECTURE.md#r1e-authorized-assignment-transport),
[docs/ARCHITECTURE.md#r2-certificates-helper-redaction](docs/ARCHITECTURE.md#r2-certificates-helper-redaction),
and [remote-agent/README.md](remote-agent/README.md).

### R1b durable enrollment in the transport (historical, Done)

### R1a durable control-plane state (historical, Done)

R1a was verified on 2026-12-04 with Rust 1.99.0 and Cargo 1.99.0. It added
`agent-control`, a tenant-scoped, append-only, fsynced store for hosts, agents,
enrollment hashes, and jobs. At that point the transport was still using its
in-memory enrollment authority. The full record is in
[docs/ARCHITECTURE.md#r1-control-plane-state](docs/ARCHITECTURE.md#r1-control-plane-state).

### Day 15 (historical)

Day 15 was verified on 2026-12-04 with Rust 1.99.0, Cargo 1.99.0, and
libprotoc 36.1. The transport tests use only loopback and generated
certificates; no external service or hosted credential was used.

- `cargo fmt --all -- --check`: **PASS**.
- `cargo clippy --workspace --all-targets -- -D warnings`: **PASS**.
- `cargo test --workspace`: **85 passed, 0 failed**.
- **38 new tests** cover the versioned contracts, single-use hashed enrollment,
  the session state machine, and the transport:
  - contracts 6,
  - enrollment 10,
  - session 17,
  - transport 5.
- The five transport tests start a real tonic server on `127.0.0.1:0` with a
  generated CA, server certificate, and client certificate. They verify a full
  hello/assignment/heartbeat/result flow with journal state, unknown-token
  denial, rejection of a client with no certificate, and rejection of a reused
  enrollment token.
- Reconnection/resume, certificate issuance/rotation/revocation, TLS-1.3-only
  pinning, a durable control plane, central policy, approvals, signed grants,
  an outbox, the privileged helper, and MCP remote-operation tools were **NOT
  IMPLEMENTED**.
- No transport throughput, latency, connection-churn, long-running, idle-memory,
  CPU, or systemd-sandbox measurement was run.

Full details are in
[docs/ARCHITECTURE.md#day-15-transport-enrollment](docs/ARCHITECTURE.md#day-15-transport-enrollment)
and [remote-agent/README.md](remote-agent/README.md).

### Day 14 (historical)

Day 14 was verified on 2026-12-04 with Rust 1.99.0 and Cargo 1.99.0. The
journal is local and unprivileged; no external service or credential was used.

- `cargo fmt --all -- --check`: **PASS**.
- `cargo clippy --workspace --all-targets -- -D warnings`: **PASS**.
- `cargo test --workspace`: **47 passed, 0 failed**.
- **15 new journal tests** use real temporary files and cover durable reopen,
  idempotent and conflicting assignment, terminal immutability, unknown-outcome
  retry, non-idempotent refusal, crash recovery, operator resolution,
  cancellation, intent validation, error-code bounds, torn tails, corrupt
  complete lines, and the exclusive file lock.
- gRPC/mTLS, enrollment, machine identity, privileged helper, outbox, central
  policy, approvals, signed grants, and MCP remote-operation tools were **NOT
  IMPLEMENTED**.
- No journal disk-growth, throughput, long-running, idle-memory, CPU, network,
  or systemd-sandbox measurement was run.

Full details are in
[docs/ARCHITECTURE.md#day-14-durable-job-journal](docs/ARCHITECTURE.md#day-14-durable-job-journal)
and [remote-agent/README.md](remote-agent/README.md).

### Day 13 (historical)

Day 13 was verified on 2026-12-04 with Rust 1.99.0 and Cargo 1.99.0. The agent
is offline and unprivileged; no external service or credential was used.

- `cargo fmt --all -- --check`: **PASS**.
- `cargo clippy --workspace --all-targets -- -D warnings`: **PASS**.
- `cargo test --workspace`: **32 passed, 0 failed** at that time.
- A local CLI smoke returned `status=ok` with structured memory data and
  `policy.decision=allow`.
- Unknown `query_db` and extra-argument requests returned explicit
  `unsupported` / `invalid_arguments` results and exit code 2.
- gRPC/mTLS, enrollment, machine identity, privileged helper, central policy,
  approvals, signed grants, jobs, and MCP remote-operation tools were **NOT
  IMPLEMENTED**.
- No idle-memory, CPU, network, or systemd-sandbox measurement was run.

Full details are in
[docs/ARCHITECTURE.md#day-13-remote-agent-foundation](docs/ARCHITECTURE.md#day-13-remote-agent-foundation)
and [remote-agent/README.md](remote-agent/README.md).

### Day 12 (historical)

Day 12 was verified on 2026-12-04 with Python 3.14.8, MCP SDK `2.3.0`,
`jsonschema` 4.26.0, Qdrant `v1.20.3`, Redis `7.4.2-alpine` for the optional
Day 11 quota integration, the fixture diagnostics backend, and the mock
planner:

- `uv run ruff format --check .`: **PASS** (68 files).
- `uv run ruff check .`: **PASS**.
- `uv run mypy ai_analyst`: **PASS**, 44 source files.
- `uv run pytest -q -m 'not integration'`: **121 passed, 4 deselected**.
- `uv run pytest -q -m integration`: **4 passed** with live local Qdrant and
  Redis.
- `uv run pytest -q`: **125 passed, 0 failures**.
- `uv run python -m ai_analyst.evaluation`: **20 cases, 17 passed, 3 failed,
  0 inconclusive, gate passed**. Average faithfulness 4.55, answer relevance
  4.60, context relevance 4.30.
- A real stdio MCP subprocess smoke ran incident -> Qdrant retrieval ->
  bounded ReAct -> MCP tools -> report. It completed in 3 hops with three
  observations (`E1`–`E3`), three runbook sources (`S1`–`S3`), and
  `root_cause_status=not_confirmed`.
- Live Kafka/MySQL diagnostics, hosted planner/judge calls, and Streamable
  HTTP were **NOT RUN** because services or credentials were unavailable.

Full details are in
[docs/ARCHITECTURE.md#day-12-mcp-react](docs/ARCHITECTURE.md#day-12-mcp-react)
and [services/ai-analyst/README.md](services/ai-analyst/README.md).

### Day 11 (historical)

Day 11 was verified on 2026-12-03 with Python 3.14.8, FastAPI 0.165.0,
Pydantic 2.14.4, `qdrant-client` 1.20.0, Qdrant `v1.20.3`, and Redis
`7.4.2-alpine` for the optional quota integration:

- `uv run ruff format --check .`: **PASS**.
- `uv run ruff check .`: **PASS**.
- `uv run mypy ai_analyst`: **PASS**, 24 source files.
- `uv run pytest -q`: **80 passed, 0 failures, 0 skipped** while Qdrant and
  Redis were running. The 4 integration tests cover Qdrant idempotent
  ingestion/version replacement, tenant-scoped hybrid retrieval, dimension
  mismatch, and atomic Redis quota reservation/settlement.
- A real `curl -N` mock-provider smoke returned ordered `meta`, 31 `token`,
  `usage`, and `done` SSE events. The retrieval mode was `hybrid` with
  `degraded=false`; the three distinct sources were
  `rb-payment-auth-001` v3, `rb-kafka-lag-001` v2, and
  `rb-checkout-latency-001` v1. The done event cited only `S1`, the source
  actually cited in the generated text. Usage was correctly labelled
  `estimated` because the mock provider did not report provider usage; cost was
  `not_configured`, and `usage.request_id` matched `meta` and `done`.
- Hosted OpenAI-compatible LLM and embedding calls were **NOT RUN** because no
  credentials were available. The adapters and their error mapping are tested
  with `httpx.MockTransport` only.
- Full details, limits, and the acceptance matrix are in
  [docs/ARCHITECTURE.md#day-11-ai-analyst](docs/ARCHITECTURE.md#day-11-ai-analyst)
  and [services/ai-analyst/README.md](services/ai-analyst/README.md).

Day 8 remains verified historically with Java 21.0.12.1, Maven 3.10.0, Flink
2.0.0, Iceberg 1.11.0, the `apache/iceberg-rest-fixture:1.10.1` catalog, MinIO
`RELEASE.2025-10-15T17-29-55Z`, and Trino 476. The recorded `mvn clean verify`
result was ingestion-service 168 tests (17 skipped) and detection-engine 31
tests, with 0 failures/errors. The bounded MiniCluster smoke and Trino
verification remain in
[docs/ARCHITECTURE.md#day-08-iceberg-lakehouse](docs/ARCHITECTURE.md#day-08-iceberg-lakehouse)
and [docs/project-status.md](docs/project-status.md); they were not rerun for
Day 11.

## Quick start

Requirements: JDK 21, Maven 3.10+, Docker Compose (or Podman with a Compose provider), and the local images named in [compose.yaml](compose.yaml). The Day 11 AI analyst additionally needs Python 3.11+ and [`uv`](https://docs.astral.sh/uv/).

### Day 13/14/15 and R1a–R2 remote-agent smoke (offline loopback)

The agent is a local CLI; the journal, session, control store, authorization,
gate, outbox, facade, certificate, helper, redaction, and transport pieces are
local libraries. The transport test starts a loopback mTLS server itself. None
requires Docker, Kafka, MySQL, Qdrant, or external network access.

```bash
cd remote-agent
cargo test --workspace
cargo test -p agent-journal
cargo test -p agent-enrollment -p agent-session -p agent-control -p agent-transport
cargo test -p agent-authorization -p agent-gate -p agent-outbox -p agent-control-plane
cargo test -p agent-pki -p agent-helper -p agent-redaction
cargo run -q -p node-agent -- \
  --operation host.memory.inspect \
  --request-id local-smoke-1 \
  --pretty
```

The result is one JSON `OperationResult`. The policy decision is
`local-r0-v1`. The CLI rejects unknown operations and any non-empty arguments:

```bash
cargo run -q -p node-agent -- \
  --operation query_db \
  --arguments '{"sql":"SELECT 1"}'
# exit 2, status=unsupported, error.code=unknown_operation
```

This is not a remote-agent deployment. gRPC/mTLS and enrollment are exercised on
loopback, and central policy, approvals, signed grants, the gate, the outbox,
session resume, certificate lifecycle, the helper protocol, and redaction exist
as local libraries. A control-plane API, live outbox-to-transport dispatch, a
real root helper, remote MCP operation tools, and observability/load testing are
not implemented. The journal persists local job state only; it does not dispatch
or deliver results. See
[remote-agent/README.md](remote-agent/README.md) for the operation registry,
journal state machine, and limits.

### Day 11 AI analyst smoke (Qdrant + mock LLM)

The `ai` profile starts only Qdrant. The FastAPI app is host-run to keep the
local memory footprint small; Kafka, Flink, MySQL, MinIO, and Trino are not
required for this smoke.

```bash
test -f .env || cp .env.example .env
docker compose --profile ai up -d qdrant
curl -fsS http://127.0.0.1:6333/readyz

cd services/ai-analyst
uv sync --extra dev
export AI_ANALYST_AUTH_TOKEN="replace-with-at-least-16-character-local-token"
export AI_ANALYST_AUTH_TENANT="tenant-alpha"
export AI_ANALYST_QDRANT_URL="http://127.0.0.1:6333"
export AI_ANALYST_QDRANT_COLLECTION="runbook_chunks_v1"
export AI_ANALYST_EMBEDDING_PROVIDER="hash"
export AI_ANALYST_EMBEDDING_MODEL="local-hash-v1"
export AI_ANALYST_EMBEDDING_DIMENSION="256"
export AI_ANALYST_LLM_PROVIDER="mock"
export AI_ANALYST_LLM_MODEL="mock-grounded-v1"

uv run python -m ai_analyst.ingest --dry-run
uv run python -m ai_analyst.ingest
uv run uvicorn ai_analyst.main:app --host 127.0.0.1 --port 8080
```

In a second shell, export the same token and stream a request with `curl -N`:

```bash
export AI_ANALYST_AUTH_TOKEN="replace-with-at-least-16-character-local-token"
curl -N -sS -X POST http://127.0.0.1:8080/v1/incidents/analyze \
  -H "Authorization: Bearer ${AI_ANALYST_AUTH_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"incident_id":"inc-local-001","title":"Payment authorization failures","summary":"Checkout requests are failing with payment authorization errors and provider timeouts.","severity":"high","service":"checkout","event_type":"payment_authorization_failed","signals":["provider_timeout","checkout_error_rate"]}'
```

The response is SSE: `meta`, zero or more `token` events, `usage`, then `done`,
or a safe `error` after headers. The default path is offline and deterministic.
Hosted OpenAI-compatible adapters are configured through environment variables
and were not run without credentials. Full configuration, ingestion semantics,
limits, and test commands are in
[services/ai-analyst/README.md](services/ai-analyst/README.md).

### Day 12 bounded investigation smoke (fixture diagnostics + mock planner)

This reuses Qdrant and the local runbook corpus, then launches the standalone
Platform MCP server as a real stdio subprocess. Kafka and MySQL are not needed
with the fixture backend.

```bash
# Keep the Qdrant container from the Day 11 smoke running.
cd services/ai-analyst
uv sync --extra dev
uv run python -m ai_analyst.ingest --dry-run
uv run python -m ai_analyst.ingest

cat > /tmp/incident.json <<'JSON'
{"incident_id":"inc-day12-demo","title":"Checkout errors with ingestion lag","summary":"Checkout payment failures increased while ingestion lag and lock waits rose.","severity":"high","service":"checkout-api","event_type":"payment.failed","signals":["consumer lag rising","checkout lock wait"]}
JSON

uv run python -m ai_analyst.investigate \
  --incident-file /tmp/incident.json \
  --tenant tenant-alpha \
  --planner mock \
  --transport stdio
```

The output is one JSON `InvestigationRun` with observations, evidence IDs and
timestamps, a report, uncertainty, next checks, and run metadata. The runtime
caps the run at five attempted tool hops and one shared 15-second deadline.
Only `get_kafka_consumer_lag`, `inspect_mysql_locks`, and
`get_recent_error_events` are callable. No SQL, shell, write, restart, or
deployment tool exists. The server rejects undeclared argument keys before
dispatch, so a direct client cannot smuggle an extra `sql` field.

Evaluate the deterministic RAG regression gate:

```bash
uv run python -m ai_analyst.evaluation
```

It uses 20 synthetic cases and reviewed fixture judge outputs. The gate requires
at least 17/20 passes, faithfulness >= 4/5, no unsupported high-impact claim,
and zero inconclusive results. The fixture judge is not a hosted-model quality
claim. See
[docs/ARCHITECTURE.md#day-12-mcp-react](docs/ARCHITECTURE.md#day-12-mcp-react)
for tool contracts, limits, security boundaries, and unverified items.

### Day 8 Iceberg + Trino smoke

The Day 8 smoke uses the local Flink MiniCluster rather than the Compose Flink
cluster. It starts MinIO and the REST catalog, creates or verifies the Iceberg
table, runs the real Day 7 aggregation against a deterministic fixture, and
waits for a checkpoint-committed snapshot. The Trino verification starts Trino
and reads the table without mutating it.

```bash
cp .env.example .env
# Replace the local MinIO credentials; do not commit .env.

scripts/day8-lakehouse-smoke.sh
scripts/day8-trino-verify.sh
```

The default table is `lakehouse.events_summary`. A clean table produces two
alerts and 520/520 aggregate totals. Repeated smoke runs append duplicate rows;
pass `DAY8_EXPECTED_ROWS`, `DAY8_EXPECTED_DISTINCT`, `DAY8_EXPECTED_TOTAL`,
`DAY8_EXPECTED_ERRORS`, and `DAY8_EXPECTED_RULE_ROWS` to match the current table.
`DAY8_TABLE` selects another table.

The smoke uses a temporary checkpoint directory under `/tmp`, a `-Xmx1536m`
JVM, and the configured MinIO/REST endpoints. The Compose `flink` profile
contains the production wiring but was not run as an end-to-end
Kafka -> Flink -> Iceberg -> Trino smoke for this increment.

Stop the lake services while keeping the named volumes:

```bash
docker compose --profile lake down
```

Do not use `docker compose down -v`, `docker volume prune`, or snapshot
expiration unless the data is intentionally being discarded.

### Day 5 Kafka-only smoke (no MySQL or Redis)

The `kafka` profile is a single-node KRaft broker. It is not HA, and its topic
replication factor is 1.

```bash
cp .env.example .env
# .env is required by Compose interpolation even when only Kafka starts.
docker compose --profile kafka up -d --wait kafka

docker exec capstone-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic events.raw.v1 \
  --partitions 3 --replication-factor 1

mvn -DskipTests package
INGESTION_PERSISTENCE_ENABLED=false \
INGESTION_RATE_LIMIT_ENABLED=false \
java -jar services/ingestion-service/target/ingestion-service.jar
```

This starts only Kafka. Kafka publishing is enabled by default with bootstrap
servers `127.0.0.1:9092`; the two disabled flags keep MySQL and Redis out of the
smoke. The JAR runs on the host and binds to loopback by default. HTTP `202`
still means bounded-queue admission, not a Kafka acknowledgement.

Submit a valid event:

```bash
curl -i -X POST http://127.0.0.1:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "eventId": "evt-101",
    "eventType": "payment.failed",
    "timestamp": "2026-11-16T12:00:00Z",
    "source": "checkout-api",
    "payload": {"amount": 42, "currency": "USD"}
  }'
```

Expected:

```http
HTTP/1.1 202 Accepted
Content-Type: application/json; charset=utf-8

{"eventId":"evt-101","status":"QUEUED"}
```

Read process/queue metrics:

```bash
curl -s http://127.0.0.1:8080/healthz
```

Consume the record from the broker (the key should be `checkout-api`):

```bash
docker exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic events.raw.v1 --from-beginning --max-messages 1 \
  --property print.key=true --property print.partition=true --property print.offset=true
```

Stop only the Kafka profile (keeps the named Kafka volume):

```bash
docker compose --profile kafka down
```

Use `docker compose --profile kafka down -v` only when intentionally discarding
the local Kafka log volume.

### Day 6 consumer smoke with MySQL

The consumer starts only when persistence and Kafka are both enabled. The
Kafka-only Day 5 smoke above intentionally disables persistence, so it does not
start the consumer. For a bounded consumer check:

```bash
cp .env.example .env
# Edit local passwords; INGESTION_DB_PASSWORD must match MYSQL_PASSWORD.
set -a
. ./.env
set +a

docker compose --profile db up -d mysql
docker compose --profile kafka up -d --wait kafka

for topic in events.raw.v1 events.retry.v1 events.dlq.v1; do
  docker exec capstone-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server 127.0.0.1:9092 \
    --create --if-not-exists --topic "$topic" \
    --partitions 3 --replication-factor 1
done

mvn -DskipTests package
INGESTION_RATE_LIMIT_ENABLED=false \
  java -jar services/ingestion-service/target/ingestion-service.jar
```

Post a valid event, then inspect the consumer counters:

```bash
curl -s http://127.0.0.1:8080/healthz | python3 -m json.tool
```

`consumerMetrics.recordsProcessed` should increase after the HTTP worker's MySQL
insert and the consumer's idempotent duplicate both complete. The same event may
appear once in the queue metrics and once in the consumer metrics; that is two
different processing paths, not two database rows.

Produce a malformed raw record and read the DLQ:

```bash
printf 'checkout-api:not-json\n' |
  docker exec -i capstone-kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server 127.0.0.1:9092 \
    --topic events.raw.v1 \
    --property parse.key=true --property key.separator=:

docker exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic events.dlq.v1 --from-beginning --max-messages 1 \
  --property print.key=true --property print.partition=true \
  --property print.offset=true --property print.headers=true
```

Expected: a DLQ envelope with `x-handoff-kind=dlq`, a stable handoff id, a
bounded error reason, and Base64 original key/value bytes. A transient database
failure routes the original bytes to `events.retry.v1`; it is a durable handoff,
not an automatic re-drive in this increment. See
[docs/ARCHITECTURE.md#day-06-kafka-consumer](docs/ARCHITECTURE.md#day-06-kafka-consumer)
for the full contract.

Stop the profiles without deleting the named volumes:

```bash
docker compose --profile kafka down
docker compose --profile db down
```

### Full stack with MySQL and Redis

```bash
set -a
. ./.env
set +a

docker compose --profile db up -d mysql redis
docker compose --profile kafka up -d --wait kafka
mvn -Dday3.it=true clean verify
java -jar services/ingestion-service/target/ingestion-service.jar
```

With defaults, the JAR needs MySQL, Redis, and Kafka. Flyway creates/updates the
schema at startup. The Day 4 MySQL-only fencing/concurrency tests need only
MySQL; start Redis separately when running the Day 3 limiter regression.

Query a durable event row after persistence is enabled:

```bash
docker exec -it capstone-mysql \
  mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" \
  -e "SELECT event_id, event_type, event_timestamp, source, JSON_EXTRACT(payload, '$.amount') AS amount, ingested_at FROM events;"
```

Stop only the database profile (keeps the named MySQL volume):

```bash
docker compose --profile db down
```

Delete containers and the named MySQL volume (destructive):

```bash
docker compose --profile db down -v
```

Redis has no volume and is intentionally disposable; losing it loses current limiter entries. MySQL and Kafka data remain until their named volumes are removed.

## Configuration

All runtime configuration is environment-driven; `IngestionConfig`, `Day3Config`, `KafkaConfig`, and `KafkaConsumerConfig` are the readers. The Day 4 breaker and the Kafka durability settings below are fixed production values with no environment override.

| Environment variable | Default | Meaning |
|---|---:|---|
| `INGESTION_PORT` | `8080` | HTTP port; `0` selects an ephemeral port |
| `INGESTION_BIND_ADDRESS` | `127.0.0.1` | Bind address; no auth/TLS, so loopback by default |
| `INGESTION_BACKLOG` | `1024` | TCP accept backlog |
| `INGESTION_QUEUE_CAPACITY` | `1000` | Bounded in-memory event queue capacity |
| `INGESTION_WORKER_COUNT` | `4` | Fixed platform-thread processing workers |
| `INGESTION_MAX_BODY_BYTES` | `65536` | Hard HTTP body ceiling, enforced while reading |
| `INGESTION_MAX_PAYLOAD_BYTES` | `32768` | Maximum serialized `payload` size |
| `INGESTION_MAX_PAYLOAD_DEPTH` | `32` | Maximum nesting depth of `payload` |
| `INGESTION_POLL_TIMEOUT_MS` | `250` | Worker queue poll timeout |
| `INGESTION_PROCESSING_DELAY_MS` | `0` | Placeholder delay when persistence is disabled |
| `INGESTION_HTTP_GRACE_SECONDS` | `10` | `HttpServer.stop` grace for in-flight HTTP |
| `INGESTION_DRAIN_TIMEOUT_MS` | `8000` | Worker drain deadline before forced interrupt |
| `INGESTION_DEBUG_HEADERS` | `false` | Adds `X-Request-Thread-Virtual` for verification |
| `INGESTION_PERSISTENCE_ENABLED` | `true` | Worker writes events to MySQL |
| `INGESTION_DB_URL` | local `incidents` URL | JDBC URL; defaults to loopback, no TLS, UTC |
| `INGESTION_DB_USER` | `incident` | Application DB user |
| `INGESTION_DB_PASSWORD` | required when persistence is enabled | Application DB password; never committed |
| `INGESTION_DB_POOL_SIZE` | `4` | HikariCP maximum pool size |
| `INGESTION_DB_CONNECTION_TIMEOUT_MS` | `2000` | HikariCP connection acquisition timeout |
| `INGESTION_PERSISTENCE_MAX_ATTEMPTS` | `3` | Bounded transient-SQL retry attempts per event |
| `INGESTION_RATE_LIMIT_ENABLED` | `true` | Enables the Redis limiter on `POST /events` |
| `INGESTION_REDIS_HOST` | `127.0.0.1` | Redis host |
| `INGESTION_REDIS_PORT` | `6379` | Redis port |
| `INGESTION_REDIS_PASSWORD` | empty | Optional Redis password |
| `INGESTION_REDIS_DATABASE` | `0` | Redis database index |
| `INGESTION_REDIS_TIMEOUT_MS` | `250` | Jedis connect/socket timeout |
| `INGESTION_RATE_LIMIT_WINDOW_MS` | `1000` | Rolling window |
| `INGESTION_RATE_LIMIT_QUOTA` | `100` | Distinct request IDs allowed per source per window |
| `INGESTION_RATE_LIMIT_FAIL_OPEN` | `false` | If true, dependency failure allows with a degraded metric; default fails closed |
| `INGESTION_KAFKA_ENABLED` | `true` | Publish validated events through the shared Kafka producer |
| `INGESTION_KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Host-resolvable Kafka bootstrap servers |
| `INGESTION_KAFKA_TOPIC` | `events.raw.v1` | Destination topic |
| `INGESTION_KAFKA_CLIENT_ID` | `ingestion-service` | Producer client id |
| `INGESTION_KAFKA_PUBLISH_TIMEOUT_MS` | `5000` | Delivery timeout and worker acknowledgement wait |
| `INGESTION_KAFKA_REQUEST_TIMEOUT_MS` | `3000` | Per-request timeout; must fit inside the delivery timeout |
| `INGESTION_KAFKA_CLOSE_TIMEOUT_MS` | `5000` | Bounded producer close/flush on shutdown |
| `INGESTION_CONSUMER_ENABLED` | `true` | Enable the Day 6 consumer; also requires persistence and Kafka |
| `INGESTION_CONSUMER_GROUP_ID` | `ingestion-service-consumer` | Consumer group id |
| `INGESTION_CONSUMER_CLIENT_ID` | `ingestion-consumer` | Consumer client id |
| `INGESTION_CONSUMER_RAW_TOPIC` | `INGESTION_KAFKA_TOPIC` | Raw source topic; defaults to `events.raw.v1` |
| `INGESTION_CONSUMER_RETRY_TOPIC` | `events.retry.v1` | Durable transient-failure handoff topic |
| `INGESTION_CONSUMER_DLQ_TOPIC` | `events.dlq.v1` | Permanent-failure envelope topic |
| `INGESTION_CONSUMER_MAX_POLL_RECORDS` | `25` | Records per poll; 1–100 |
| `INGESTION_CONSUMER_MAX_POLL_INTERVAL_MS` | `120000` | Max poll interval; 1,000–600,000 ms |
| `INGESTION_CONSUMER_WORKER_COUNT` | `4` | Fixed consumer workers; 1–32 |
| `INGESTION_CONSUMER_DISPATCH_QUEUE_CAPACITY` | `8` | Bounded worker dispatch queue |
| `INGESTION_CONSUMER_PENDING_PER_PARTITION` | `50` | Bounded per-partition pending queue |
| `INGESTION_CONSUMER_POLL_TIMEOUT_MS` | `500` | Poll timeout; 10–5,000 ms |
| `INGESTION_CONSUMER_COMMIT_TIMEOUT_MS` | `5000` | Explicit commit timeout |
| `INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS` | `5000` | Revoke drain deadline |
| `INGESTION_CONSUMER_SHUTDOWN_TIMEOUT_MS` | `10000` | Owner drain and dispatcher shutdown deadline |
| `INGESTION_CONSUMER_MAX_RECORD_BYTES` | `65536` | Raw value ceiling before DLQ |
| `INGESTION_CONSUMER_RETRY_MAX_ATTEMPTS` | `3` | Attempts before retry exhaustion routes to DLQ |

### Day 8 lakehouse configuration

`LakehouseConfig` reads the following environment values. The S3 credentials
are required and are redacted from `toString()`; catalog properties are never
logged.

| Environment variable | Default | Meaning |
|---|---|---|
| `MINIO_ROOT_USER` | required | Local MinIO root identity, also used as the S3 access key |
| `MINIO_ROOT_PASSWORD` | required | Local MinIO root password, also used as the S3 secret |
| `MINIO_REGION` | `us-east-1` | Local S3 region |
| `DETECTION_LAKEHOUSE_CATALOG_NAME` | `lakehouse` | REST catalog name |
| `DETECTION_LAKEHOUSE_CATALOG_URI` | `http://127.0.0.1:8181` | REST catalog endpoint |
| `DETECTION_LAKEHOUSE_WAREHOUSE` | `s3://lakehouse/warehouse` | Iceberg warehouse |
| `DETECTION_LAKEHOUSE_NAMESPACE` | `lakehouse` | Iceberg namespace |
| `DETECTION_LAKEHOUSE_TABLE` | `events_summary` | Iceberg table |
| `DETECTION_LAKEHOUSE_S3_ENDPOINT` | `http://127.0.0.1:9000` | S3 endpoint |
| `DETECTION_LAKEHOUSE_S3_ACCESS_KEY` | required | S3 access key; use the MinIO root user locally |
| `DETECTION_LAKEHOUSE_S3_SECRET_KEY` | required | S3 secret; use the MinIO root password locally |
| `DETECTION_LAKEHOUSE_S3_REGION` | `us-east-1` | S3 client region |
| `DETECTION_LAKEHOUSE_S3_PATH_STYLE_ACCESS` | `true` | Path-style S3 addressing |
| `DETECTION_LAKEHOUSE_WRITE_PARALLELISM` | `1` | Iceberg sink write parallelism, 1–8 |
| `DAY8_TABLE` | `events_summary` | Smoke/verification table override |
| `DAY8_CHECKPOINT_DIR` | temporary `/tmp` directory | Smoke checkpoint storage |
| `DAY8_SMOKE_LOG` | `/tmp/day8-iceberg-smoke.log` | Smoke output log |
| `DAY8_EXPECTED_*` | clean-fixture values | Verification expectations for repeat runs |

### Day 11 AI analyst configuration

The AI analyst reads `AI_ANALYST_*` environment variables. It does not
auto-load the repository `.env`; export the values explicitly or source your
own environment. The default hash embedding and mock LLM run offline. See
[services/ai-analyst/README.md](services/ai-analyst/README.md) and
[.env.example](.env.example) for the full template.

| Environment variable | Default | Meaning |
|---|---:|---|
| `AI_ANALYST_AUTH_TOKEN` | required for API | Local bearer token, at least 16 characters |
| `AI_ANALYST_AUTH_TENANT` | `local-tenant` | Tenant mapped to that token |
| `AI_ANALYST_QDRANT_URL` | `http://127.0.0.1:6333` | Qdrant endpoint |
| `AI_ANALYST_QDRANT_COLLECTION` | `runbook_chunks_v1` | Named collection |
| `AI_ANALYST_EMBEDDING_PROVIDER` | `hash` | `hash` or `openai_compatible` |
| `AI_ANALYST_EMBEDDING_MODEL` | `local-hash-v1` | Stored in collection metadata |
| `AI_ANALYST_EMBEDDING_DIMENSION` | `256` | Must match vectors and metadata |
| `AI_ANALYST_LLM_PROVIDER` | `mock` | `mock` or `openai_compatible` |
| `AI_ANALYST_LLM_MODEL` | `mock-grounded-v1` | Provider model ID |
| `AI_ANALYST_MAX_CONTEXT_TOKENS` | `2400` | Prompt budget |
| `AI_ANALYST_MAX_OUTPUT_TOKENS` | `512` | Output reserve and bound |
| `AI_ANALYST_MAX_TOTAL_TOKENS` | `4096` | Context + output validation |
| `AI_ANALYST_PROMPT_OVERHEAD_TOKENS` | `300` | Reserve held back from evidence |
| `AI_ANALYST_REQUEST_TIMEOUT_SECONDS` | `90` | Pre-header and stream deadline |
| `AI_ANALYST_MAX_REQUEST_BYTES` | `65536` | Request body bound |
| `AI_ANALYST_RETRIEVAL_CANDIDATE_LIMIT` | `30` | Per-branch candidate pool |
| `AI_ANALYST_RETRIEVAL_TOP_K` | `3` | Distinct runbooks returned |
| `AI_ANALYST_PROVIDER_MAX_CONCURRENCY` | `4` | In-process provider semaphore |
| `AI_ANALYST_PROVIDER_QUEUE_WAIT_SECONDS` | `2` | Queue wait before `provider_busy` |
| `AI_ANALYST_QUOTA_ENABLED` | `false` | Optional token quota |
| `AI_ANALYST_QUOTA_BACKEND` | `memory` | `memory` or `redis` when enabled |

### Day 12 diagnostic and ReAct configuration

The Platform MCP server and ReAct runtime use separate prefixes. They are not
auto-loaded from `.env`; export them in the shell. Defaults use the deterministic
fixture and keep the hard caps at five attempted hops and fifteen seconds.

| Environment variable | Default | Meaning |
|---|---:|---|
| `PLATFORM_MCP_BACKEND` | `fixture` | `fixture` or `live` |
| `PLATFORM_MCP_SCOPE_TENANT` | `tenant-alpha` | Trusted process tenant; never a tool argument |
| `PLATFORM_MCP_ALLOWED_CONSUMER_GROUPS` | `ingestion-service-consumer,detection-engine` | Kafka allowlist |
| `PLATFORM_MCP_ALLOWED_ERROR_SOURCES` | `checkout-api,payment-api,ingestion-service` | Configured error-source subset |
| `PLATFORM_MCP_TOOL_TIMEOUT_SECONDS` | `4` | MCP server per-tool timeout |
| `PLATFORM_MCP_MAX_KAFKA_PARTITIONS` | `50` | Kafka partition cap |
| `PLATFORM_MCP_MAX_LOCK_ROWS` | `25` | MySQL lock-row cap |
| `PLATFORM_MCP_MAX_ERROR_ROWS` | `100` | Error-event row cap |
| `PLATFORM_MCP_MAX_OUTPUT_CHARS` | `12000` | Tool response cap |
| `PLATFORM_MCP_HTTP_AUTH_TOKEN` | unset | Required static bearer for HTTP |
| `AI_ANALYST_REACT_MAX_TOOL_HOPS` | `5` | Hard maximum 5 |
| `AI_ANALYST_REACT_DEADLINE_SECONDS` | `15` | Hard maximum 15 seconds |
| `AI_ANALYST_REACT_TOOL_TIMEOUT_SECONDS` | `3` | Runtime per-tool cap |
| `AI_ANALYST_REACT_MAX_OBSERVATION_CHARS` | `4000` | Observation preview cap |
| `AI_ANALYST_REACT_MAX_PROMPT_CHARS` | `24000` | Planner prompt cap |

`PLATFORM_MCP_MYSQL_USER` and `PLATFORM_MCP_MYSQL_PASSWORD` are required only
for live diagnostics. Install optional client libraries with
`uv sync --extra dev --extra platform`; the MySQL account must be restricted to
read-only metadata. Live Kafka/MySQL and Streamable HTTP were not run.

The local MySQL, Redis, Kafka, MinIO, REST catalog, Trino, Flink, and Qdrant
services have resource bounds in `compose.yaml`: MySQL 512 MiB / 1 CPU with a
128 MiB InnoDB buffer pool, Redis 128 MiB / 0.5 CPU with no disk persistence,
Kafka 768 MiB / 1 CPU with a 512 MiB heap and 24-hour / 512 MiB log retention,
MinIO 384 MiB / 0.5 CPU, REST catalog 512 MiB / 0.75 CPU, Trino 1536 MiB / 1.5
CPU, and Qdrant 512 MiB / 0.5 CPU. The Compose Flink profile adds a 1024 MiB
JobManager and 1536 MiB TaskManager. These are local-development bounds, not
production sizing.

### Kafka producer boundary

`KafkaProducerWrapper` owns exactly one `KafkaProducer<String, String>` for the
service lifecycle. The worker calls `KafkaEventProcessor`, which waits for the
returned future; the HTTP request thread never waits for Kafka. The key is the
validated event `source`, and the value is the JSON form of `EventPayload` using
the service's existing `ObjectMapper`.

| Producer setting | Value |
|---|---:|
| `acks` | `all` |
| `enable.idempotence` | `true` |
| `max.in.flight.requests.per.connection` | `5` |
| `batch.size` | `32768` |
| `linger.ms` | `20` |
| `compression.type` | `lz4` |
| key/value serializers | `StringSerializer` |

When persistence and Kafka are both enabled, the worker writes MySQL first and
then publishes Kafka; these are two separate operations, not one transaction. A
database success followed by a Kafka failure is counted as a failed worker
operation even though the MySQL row exists. A database failure prevents the
Kafka publish. The producer path itself has no outbox or exactly-once DB+Kafka
claim. Day 6 adds a separate consumer-side retry/DLQ handoff, but it is not a
replacement for an outbox and does not make `202` durable.

Kafka's producer retries and idempotence deduplicate supported producer retries;
they do not deduplicate repeated business events. Records for one `source`
normally share a partition, so ordering is preserved for that key as far as the
producer and single broker provide; there is no global topic ordering claim.
The local broker is a single KRaft node with replication factor 1, so it does not
provide HA or broker-failure durability.

If Kafka is disabled, the worker falls back to MySQL-only or logging behavior.
If persistence is disabled, Kafka can be exercised without MySQL or Redis. A
failed or timed-out publish throws out of the worker processor, increments the
queue `failedCount`, and is logged with event id/source but not the payload.

### Kafka consumer boundary

`KafkaConsumerLoop` owns exactly one `KafkaConsumer<byte[], byte[]>`. Only its
owner thread calls `subscribe`, `poll`, `pause`, `resume`, `seek`, `commit`, or
`close`. A fixed worker pool processes records and returns an immutable outcome;
workers never call the consumer. Auto-commit is disabled, and the owner commits
an explicit next-offset map only after the database write or retry/DLQ handoff
has been acknowledged.

The consumer group uses `group.protocol=classic` with
`CooperativeStickyAssignor`, `auto.offset.reset=earliest`, and
`ByteArrayDeserializer`. JSON decoding and validation happen in application code
so malformed bytes remain available for the DLQ.

Each partition has a bounded pending queue and at most one in-flight record. A
contiguous `PartitionOffsetFrontier` tracks the next safe offset. A higher
completion cannot move the commit point past an unfinished lower offset. The
per-partition serial lane preserves ordering; different partitions can proceed
in parallel within the bounded worker queue. If the dispatcher or pending queue
is full, the owner pauses partitions and keeps polling for heartbeats and
completions.

| Failure | Route |
|---|---|
| Empty/oversized/malformed JSON, invalid UTF-8, schema/field validation | `events.dlq.v1` |
| Transient database/dependency failure after bounded JDBC retries | `events.retry.v1` |
| Retry attempt exceeds the configured maximum | `events.dlq.v1` |
| Retry/DLQ publish failure or acknowledgement timeout | No source commit; partition blocked |
| Unexpected worker failure or interruption | No source commit |

Retry records preserve the original key/value bytes. DLQ records use a JSON
envelope with Base64 original key/value plus bounded metadata. Both carry
`x-handoff-id` = `originTopic:partition:offset:attempt`; this is the stable
application-level identity if a commit failure duplicates the handoff. Headers
are bounded and contain no stack traces, SQL statements, secrets, or payload
contents. See [the Day 6 architecture note](docs/ARCHITECTURE.md#day-06-kafka-consumer)
for the full schema.

Replay safety is at-least-once, not exactly-once:

- DB success then commit failure -> replay; `events.event_id` primary key
  returns `DUPLICATE` and keeps one row.
- Handoff acknowledgement then commit failure -> handoff may duplicate; the
  stable `x-handoff-id` lets a future re-drive deduplicate.
- Handoff publish failure -> the partition is paused/blocked; the owner never
  commits past the unfinished record.

On cooperative revoke, the consumer pauses the revoked partitions, drains
in-flight work within `INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS`, commits
safe offsets while still owned, and removes the state. On lost partitions it
commits nothing; late completions are fenced by the assignment epoch. Shutdown
uses `wakeup()`, drains within `INGESTION_CONSUMER_SHUTDOWN_TIMEOUT_MS`, commits
safe offsets, closes the dispatcher, and closes the consumer. There is no
`Thread.sleep()` in the poll thread and no unbounded flush.

The retry topic is a **durable handoff only** in this increment. There is no
retry re-drive consumer, delay scheduler, tiered backoff family, or outbox. A
future re-drive must republish the original bytes to the raw topic and increment
`x-retry-count`. The consumer is disabled when persistence or Kafka is disabled,
because its durable replay path requires MySQL.

### Iceberg lakehouse boundary

`LakehouseSink` appends the existing alert stream to
`lakehouse.events_summary`. The table is Iceberg format v2, partitioned by
`day(window_start)`, and uses Avro data files. The sink is configured with
`DistributionMode.NONE`, no equality fields, and no upsert semantics.

The Iceberg committer writes a snapshot when a Flink checkpoint completes. The
snapshot summary carries `flink.max-committed-checkpoint-id`; a real checkpoint
ID is the checkpoint evidence, while `9223372036854775807` is the end-of-input
sentinel. The Day 8 smoke keeps its fixture source open and waits for a newer
snapshot with a real checkpoint ID before cancelling, so the sink commit is
checkpoint-scoped rather than end-of-input.

This is not an end-to-end exactly-once claim. The smoke source is a fixture, not
Kafka, and Kafka transactions still cover only the Kafka sink. The table is
append-only: repeated runs duplicate rows, and no snapshot expiration or
orphan-file cleanup is implemented. Trino 476 reads the table through the
generated REST/S3 catalog for row-count, aggregate, `$snapshots`, `$files`, and
historical-snapshot checks.

### Incident write circuit breaker

The breaker lives at `ResilientIncidentWriter`, around every incident `create`,
`registerEpoch`, and `updateProtected` call. The Day 4 production values are
fixed in `IncidentResilienceConfig`; tests use short durations instead of
changing production behavior.

| Setting | Value |
|---|---:|
| Failure rate threshold | 50% |
| Slow call duration | 200 ms |
| Slow call rate threshold | 50% |
| Sliding window | 10 calls (count-based) |
| Minimum calls | 5 |
| Wait in OPEN | 5 seconds |
| Permitted HALF_OPEN trials | 3 |

Only `IncidentPersistenceException`/`SQLException` count as infrastructure
failures. Stale epoch, optimistic conflict, not found, and invalid input are
ignored. OPEN rejects with `IncidentCircuitOpenException` and never invokes
JDBC; there is no fallback or retry.

The bounded shutdown path is: stop HTTP, stop the HTTP executor, drain workers within the deadline, then close the Kafka consumer, Redis pool, Kafka handoff producer, raw producer, and Hikari pool. The consumer owner is woken with `wakeup()`, drains in-flight records, commits safe offsets, and closes within its configured bounds. Kafka close uses `INGESTION_KAFKA_CLOSE_TIMEOUT_MS`; there is no unbounded `flush()`. A worker that ignores interruption can still outlive the deadline; Java cannot safely kill it.

## HTTP contract

| Status | When | Body |
|---|---|---|
| `202` | Validated event was offered to the bounded queue; MySQL persistence and Kafka publishing are asynchronous | `{"eventId":"...","status":"QUEUED"}` |
| `400` | Malformed JSON, empty body, invalid `Content-Length`, or invalid timestamp syntax | RFC 7807 `problem+json` |
| `404` | Unknown path | RFC 7807 `problem+json` |
| `405` | Wrong method for a known path | RFC 7807 `problem+json` with `Allow` |
| `413` | Body exceeded `INGESTION_MAX_BODY_BYTES`, including chunked requests | RFC 7807 `problem+json` |
| `415` | Unsupported `Content-Type` or non-identity `Content-Encoding` | RFC 7807 `problem+json` |
| `422` | Field-level validation failure | RFC 7807 `problem+json` with `errors[]` |
| `429` | Redis quota exceeded for the validated event `source`; `Retry-After` is seconds | RFC 7807 `problem+json` |
| `500` | Unexpected internal failure | RFC 7807 `problem+json` |
| `503` | Queue full (`Retry-After: 1`), limiter unavailable under fail-closed (`Retry-After: 1`), or stopping (`Retry-After: 5`) | RFC 7807 `problem+json` |

`GET /healthz` returns `200` while `RUNNING` and `503` while `STOPPING`, with queue counters and `requestMetrics`. When persistence is enabled it also includes the process-local `incidentCircuitBreaker` snapshot (`CLOSED`/`OPEN`/`HALF_OPEN`, rates, buffered/failed/slow/not-permitted counts). When the consumer is enabled it includes `consumerMetrics`: records consumed/processed, permanent and transient failures, retry/DLQ handoffs, handoff failures, no-commit and stale outcomes, commits, poll gaps, assigned/revoked/lost partitions, pause behavior, worker depth, and per-partition lag. The health request only reads cached counters; it never calls Kafka. `/healthz` reports process state only; it is not a MySQL, Redis, or Kafka readiness probe. A Kafka failure increments `failedCount` but does not change the health status.

The event `source` is used as the limiter tenant key because the existing event schema has no authenticated tenant field. A client controls `source`; this is not a security boundary and can be evaded by changing it. Authentication/authorization remain future work.

### Request metrics

`requestMetrics` covers `/events` handlers. `/healthz`, unknown paths, and the health request itself are excluded.

| Field | Definition |
|---|---|
| `requestsReceived` | `/events` requests entering the handler, including rejected and failed requests |
| `requestsAdmitted` | subset accepted by the bounded queue after limiter/validation checks |
| `requestsRejected` | subset that did not reach queue admission, broken down in `rejectionsByReason` |
| `bytesRead` | request-body bytes actually read; headers are excluded |
| `inFlightRequests` | event handlers currently executing; `AtomicInteger` gauge |
| `rateLimiterDegraded` | admitted only because explicit fail-open policy overrode a Redis outage |
| `requestLatency` | one observation per completed `/events` handler, in microseconds |

Rejection reasons are `malformed_request`, `field_validation`, `payload_too_large`, `unsupported_media_type`, `method_not_allowed`, `rate_limited`, `limiter_unavailable`, `queue_full`, `stopping`, `io_error`, and `internal_error`.

Latency is recorded in **microseconds** with inclusive fixed bounds: `100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 2_500_000, 5_000_000, 10_000_000` µs, then an overflow bucket. Quantiles are bucket-resolution estimates; `-1` means the estimate is in overflow. `LongAdder` counters are not an atomic ledger; concurrent snapshots can be briefly inconsistent. The queue's `offeredCount` is still `accepted + rejected`, while `requestsAdmitted` is the HTTP-level subset.

## Durable schema

When persistence is enabled, Flyway applies [V1__create_events_and_incidents.sql](services/ingestion-service/src/main/resources/db/migration/V1__create_events_and_incidents.sql) and [V2__add_incident_epoch_and_audit.sql](services/ingestion-service/src/main/resources/db/migration/V2__add_incident_epoch_and_audit.sql) before the listener starts. Kafka has no database schema in this increment; `events.raw.v1`, `events.retry.v1`, and `events.dlq.v1` are created by the runbook or by broker auto-creation. The retry/DLQ topics are transport contracts, not database tables.

### `events`

| Column | Type | Notes |
|---|---|---|
| `event_id` | `VARCHAR(128)` PK | Durable idempotency key |
| `event_type` | `VARCHAR(128)` | Validated event type |
| `event_timestamp` | `DATETIME(6)` | Event time, stored as UTC |
| `source` | `VARCHAR(128)` | Source/tenant-like key |
| `payload` | `JSON` | Event payload; not logged |
| `ingested_at` | `DATETIME(6)` | MySQL `UTC_TIMESTAMP(6)` commit-adjacent time |

No extra event index was added because this increment has no source/time event query. Duplicate IDs keep the first row; the second insert returns `DUPLICATE` and is idempotent. That is the durable guard. No Redis `SET NX PX` marker is used, so there is no cross-system claim.

### `incidents`

| Column | Type | Notes |
|---|---|---|
| `incident_id` | `VARCHAR(128)` PK | Incident identity |
| `service_name` | `VARCHAR(128)` | Matches the roadmap service query |
| `status` | `VARCHAR(32)` | Current state; no public incident API yet |
| `title` | `VARCHAR(255) NOT NULL DEFAULT ''` | Short human-readable summary; new writes require non-blank |
| `version` | `BIGINT NOT NULL DEFAULT 0` | Optimistic revision token |
| `epoch` | `BIGINT NOT NULL DEFAULT 0` | Ownership fencing token; forward-only |
| `created_at` | `DATETIME(6)` | UTC |
| `updated_at` | `DATETIME(6)` | UTC |

`idx_incidents_service_created (service_name, created_at)` supports the only incident list query in the repository: `findRecentByService`.

Incident transitions are internal repository operations, not a new public API. Epoch registration is `UPDATE ... WHERE epoch < ?`; a lower epoch is rejected and the same epoch is an explicit idempotent result. A protected transition is one conditional update requiring both `epoch` and `version`. Zero rows throws `StaleEpochException` or `OptimisticConcurrencyException` (or `IncidentNotFoundException`), never success.

`incident_audit_logs` records each successful fenced transition. The audit row and the incident update commit or roll back together. The table is justified by the Day 4 transactional-rollback contract; a stale update adds no audit row, and a forced audit failure rolls the incident update back. A test also holds `SELECT ... FOR UPDATE` and proves `FOR UPDATE NOWAIT` observes the lock on a second connection.

The version increment and the epoch are deliberately separate. A new version does not prove ownership, and a new epoch does not revise the row. No distributed lease authority, Raft implementation, or lock service exists in this project. The trusted seam is the `TrustedIncidentEpochProvider` interface; it must resolve the epoch from real ownership infrastructure, never from request data, and no concrete lease-backed implementation is shipped.

## Repository layout

```text
.
├── compose.yaml                    # db, kafka, flink, lake, trino, and ai profiles
├── deploy/
│   ├── iceberg-rest/               # Writable local REST fixture image
│   └── trino/                      # Catalog entrypoint and verification SQL
├── scripts/                        # Day 8 smoke and Trino verification
├── services/ingestion-service/     # Java 21 service
│   └── src/main/resources/db/migration/
├── services/detection-engine/      # Flink 2.0 detection and Iceberg sink
├── services/operations-service/    # Java 21 versioned ops REST facade and approval boundary
├── services/ai-analyst/            # Day 11/12 FastAPI AI analyst and investigation slice
│   ├── ai_analyst/                 # API, retrieval, providers, quota, MCP, ReAct, evaluation
│   ├── data/runbooks/              # Tenant-scoped local corpus
│   ├── data/diagnostics/           # Deterministic fixture diagnostics
│   ├── data/eval/                  # 20 RAG cases and fixture judge outputs
│   └── tests/                      # Offline, MCP transport, and live integration tests
├── remote-agent/                   # Day 13/14/15 and R1a–R4 Rust diagnostics, journal, control, auth, dispatch, transport, PKI, helper, MCP, telemetry
│   ├── crates/                     # protocol, contracts, enrollment, policy, diagnostics, journal, session, control, transport, core
│   ├── apps/node-agent/            # Offline CLI
│   └── README.md
├── tools/virtual-thread-benchmark/ # Standalone thread microbenchmark
├── tools/http-ingestion-benchmark/ # Bounded host-only Day 2 HTTP check
├── docs/
│   ├── ARCHITECTURE.md             # All Day/R-phase architecture notes in one file
│   ├── learning/                   # Walkthroughs and measurements
│   ├── day-01-readiness.md
│   └── project-status.md
└── PROJECT_MODEL.md
```

## Why minimal Java instead of Spring Boot?

The original Day 2 brief mentioned Spring Boot/MVC/Tomcat. The project deliberately uses Java 21 + Maven + the JDK's `com.sun.net.httpserver.HttpServer` instead:

- It keeps the ingestion hot path small and inspectable.
- It avoids bringing a framework lifecycle into a project whose main learning goal is admission control, backpressure, and shutdown ordering.
- It still uses virtual threads for HTTP request handling and platform threads for bounded processing.

The Day 3 additions are deliberately explicit libraries (HikariCP, Flyway, MySQL Connector/J, Jedis), not a framework. Day 4 adds only the Resilience4j circuit-breaker module, Day 5 adds only `kafka-clients`, and Day 6 adds no new runtime dependency. Day 7/8 add Flink and Iceberg runtime dependencies for the detection/lakehouse jobs; the ingestion service still has no Spring or application container.

## Testing

```bash
# Unit/default suite; MySQL/Redis integration classes report as skipped.
mvn clean verify

# Focused Day 8 detection/lakehouse unit tests; no live dependencies.
mvn -pl services/detection-engine test

# Operations REST facade tests; loopback HTTP only, no MySQL required.
mvn -pl services/operations-service test

# Day 8 bounded Iceberg smoke and Trino verification; starts local containers.
scripts/day8-lakehouse-smoke.sh
scripts/day8-trino-verify.sh

# Focused Day 6 consumer tests; no live broker or MySQL is required.
mvn -pl services/ingestion-service \
  -Dtest='com.platform.ingestion.consumer.*Test' test

# Focused Day 5 producer/worker tests; no live broker is required.
mvn -pl services/ingestion-service \
  -Dtest=KafkaProducerWrapperTest,KafkaEventProcessorTest,KafkaConfigTest,CompositeEventProcessorTest \
  test

# Historical Day 4 MySQL-backed fencing, concurrency, rollback, and breaker tests.
# Start only mysql first; Redis-dependent Day 3 tests report as skipped.
docker compose --profile db up -d mysql
mvn -Dday3.it=true verify

# Historical full regression including the existing Redis limiter tests.
docker compose --profile db up -d redis
mvn -Dday3.it=true verify

# Historical Day 2 bounded HTTP check; it disables Day 3 dependencies.
./tools/http-ingestion-benchmark/run.sh

# Historical thread microbenchmark.
./tools/virtual-thread-benchmark/run.sh

# Day 13/14/15 and R1a–R1h/R2b/R3/R4 Rust remote-agent, journal, control, authorization,
# gate, outbox, shared dispatch, authorized transport dispatch, control API,
# authentication, reconciliation, durable certificates, MCP gateway, telemetry,
# helper, redaction, and transport checks
# (offline; loopback and Unix socket only; no service, root, or hosted credential).
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test -p agent-journal
cargo test -p agent-enrollment -p agent-session -p agent-control -p agent-transport
cargo test -p agent-authorization -p agent-gate -p agent-outbox -p agent-control-plane
cargo test -p agent-pki -p agent-helper -p agent-redaction

# Day 11/12 AI analyst checks (offline by default; no external services).
cd ../..
cd services/ai-analyst
uv sync --extra dev
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q -m 'not integration'

# Day 11/12 optional live integration tests; start only Qdrant, plus Redis
# for the quota test.
cd ../..
docker compose --profile ai up -d qdrant
docker compose --profile db up -d redis
cd services/ai-analyst
uv run pytest -q -m integration
uv run pytest -q

# Deterministic RAG gate; no hosted judge required.
uv run python -m ai_analyst.evaluation
```

The Rust workspace suite is **256 passed, 0 failed**; `cargo fmt` and
`cargo clippy --workspace --all-targets -- -D warnings` passed. The tests cover
the Protobuf contracts, single-use hashed enrollment, session resume and token
rotation, a real loopback mTLS tonic stream, the durable control-plane store,
policy/approval/grant verification, the local gate, the outbox, the shared dispatch coordinator, the
control-plane facade, authorized grants over the mTLS stream, the versioned
control API, API authentication and mTLS, reconciliation, durable certificate records and
revocation checks, certificate issuance/rotation/CRL, the MCP gateway, bounded
redacted telemetry, the helper protocol with a mock backend, and redaction. No external network, root privilege, hosted
credential, or performance measurement was used.

The Day 12 offline suite was **121 passed, 4 deselected**; the optional
integration subset was **4 passed** with Qdrant `v1.20.3` and Redis
`7.4.2-alpine`; the full suite was **125 passed**. The current offline suite,
including the new workflow and tracing tests, is **151 passed, 4 deselected**. A real stdio MCP subprocess
smoke completed in 3 hops with three diagnostic observations and three runbook
sources, and the deterministic evaluation gate passed **17/20** with zero
inconclusive cases. Hosted provider/planner/judge calls, live Kafka/MySQL, and
Streamable HTTP were **NOT RUN** without credentials or services.

The Day 11 suite was historically **80 passed, 0 failures, 0 skipped** while
Qdrant `v1.20.3` and Redis `7.4.2-alpine` were running. Four tests were live
integration tests; the rest were offline. A host-run mock-provider `curl -N`
smoke returned ordered `meta`, 31 `token`, `usage`, and `done` events with
`retrieval_mode=hybrid`, `degraded=false`, three distinct runbook sources, and
`usage.status=estimated`. Hosted provider/embedding calls were **NOT RUN**
without credentials.

The Day 8 default suite was **199 tests, 0 failures, 0 errors, 17 skipped**
(168 ingestion-service + 31 detection-engine). The historical Day 6 default
suite was **168 tests, 0 failures, 0 errors, 17 skipped**; Day 5 was **124
tests**, and Day 4 was **108 tests**. The Day 3/4 MySQL/Redis regression was not
rerun for Day 8. Those results remain historical, not Day 8 evidence.

Integration tests create uniquely named disposable MySQL databases and drop them afterward. Redis tests use database 15 and unique key prefixes; they do not flush the server. The 150/100 Day 3 test measured **186 ms** on the earlier host run, so it stayed inside the configured 1-second window. Concurrent distinct requests still admitted exactly 100 of 150.

The Day 2 benchmark is not a Day 4/5/6 DB, Redis, or Kafka benchmark. The earlier run sent 300 measured HTTP requests at concurrency 16, all `202`, with 50 warmup requests; client p50 `8.854 ms`, p95 `17.644 ms`, p99 `21.841 ms`; service histogram p50 `5,000 µs`, p95 `10,000 µs`, p99 `50,000 µs`. The reported 297.5 req/s was curl process-startup dominated. Those are historical in-memory measurements, not MySQL/Redis/Kafka capacity claims.

The Day 6 live smoke was bounded to three valid HTTP events, one malformed raw
record, and one transient-database-failure raw record. It did not measure
throughput, p99 latency, retry re-drive, broker failover, or multi-node behavior.
No service load test, sustained test, crash/recovery test, network-partition
test, or HA test was run for Day 6. The Day 5 live smoke was separately bounded
to 3 records.

The Day 8 smoke was bounded to one deterministic fixture per run. It verified
the Iceberg sink's checkpoint commit and Trino reads of snapshots, files, current
aggregates, and a historical snapshot. It did not run the Compose Flink cluster
against Kafka, measure throughput or query latency, test snapshot expiration or
orphan cleanup, or claim end-to-end exactly-once. The current table contains
duplicate rows from two runs because the sink is append-only.

## Documentation

- [Architecture: R2 certificates, helper boundary, and redaction](docs/ARCHITECTURE.md#r2-certificates-helper-redaction)
- [Architecture: AI investigation workflow](docs/ARCHITECTURE.md#ai-investigation-workflow)
- [Architecture: Java operations REST facade](docs/ARCHITECTURE.md#java-operations-rest-facade)
- [Architecture: Playbook registry](docs/ARCHITECTURE.md#playbook-registry)
- [Architecture: Agent foundation (Phase 1)](docs/ARCHITECTURE.md#agent-foundation)
- [Architecture: Kafka topics and event schemas](docs/ARCHITECTURE.md#kafka-event-schemas)
- [Architecture: Database ERD](docs/ARCHITECTURE.md#database-erd)
- [Architecture: Threat model](docs/ARCHITECTURE.md#threat-model)
- [Architecture: Remote agent deployment artifacts](docs/ARCHITECTURE.md#deployment-artifacts)
- [Architecture: R4 bounded redacted telemetry](docs/ARCHITECTURE.md#r4-observability)
- [Architecture: R3 MCP remote operations](docs/ARCHITECTURE.md#r3-mcp-remote-operations)
- [Architecture: R2b durable certificate records and CRL enforcement](docs/ARCHITECTURE.md#r2b-durable-certificates-crl)
- [Architecture: R1h shared dispatch coordinator](docs/ARCHITECTURE.md#r1h-shared-dispatch)
- [Architecture: R1g API authentication and reconciled dispatch](docs/ARCHITECTURE.md#r1g-api-auth-mtls-reconciled-dispatch)
- [Architecture: R1f control API and reconciliation](docs/ARCHITECTURE.md#r1f-control-api-reconciliation)
- [Architecture: R1e authorized assignments over the transport](docs/ARCHITECTURE.md#r1e-authorized-assignment-transport)
- [Architecture: R1d durable session resume](docs/ARCHITECTURE.md#r1d-session-resume)
- [Architecture: R1c authorization, grants, and outbox](docs/ARCHITECTURE.md#r1c-authorization-grants-outbox)
- [Architecture: R1b durable enrollment in the transport](docs/ARCHITECTURE.md#r1b-durable-enrollment-transport)
- [Architecture: R1a durable control-plane state](docs/ARCHITECTURE.md#r1-control-plane-state)
- [Architecture: Day 15 agent transport and enrollment](docs/ARCHITECTURE.md#day-15-transport-enrollment)
- [Architecture: Day 14 durable job journal](docs/ARCHITECTURE.md#day-14-durable-job-journal)
- [Architecture: Day 13 Rust remote-agent foundation](docs/ARCHITECTURE.md#day-13-remote-agent-foundation)
- [Remote agent README](remote-agent/README.md)
- [Architecture: Day 12 bounded ReAct and Platform MCP](docs/ARCHITECTURE.md#day-12-mcp-react)
- [Architecture: Day 11 AI analyst vertical slice](docs/ARCHITECTURE.md#day-11-ai-analyst)
- [AI analyst service README](services/ai-analyst/README.md)
- [Architecture: Day 8 Iceberg lakehouse and Trino verification](docs/ARCHITECTURE.md#day-08-iceberg-lakehouse)
- [Architecture: Day 7 Flink anomaly detection](docs/ARCHITECTURE.md#day-07-flink-anomaly-detection)
- [Architecture: Day 6 bounded Kafka consumer](docs/ARCHITECTURE.md#day-06-kafka-consumer)
- [Architecture: Day 5 Kafka producer boundary](docs/ARCHITECTURE.md#day-05-kafka-producer)
- [Architecture: Day 4 epoch fencing and circuit breaker](docs/ARCHITECTURE.md#day-04-resilience-epoch-fencing)
- [Learning: Day 4](docs/learning/day-04.md)
- [Architecture: Day 3 persistence and limiting](docs/ARCHITECTURE.md#day-03-persistence-rate-limit)
- [Learning: Day 3](docs/learning/day-03.md)
- [Architecture: Day 2 ingestion](docs/ARCHITECTURE.md#day-02-ingestion)
- [Learning: Day 2](docs/learning/day-02.md)
- [Project status](docs/project-status.md)
- [Day 1 readiness audit](docs/day-01-readiness.md)
- [Project model](PROJECT_MODEL.md)

## What is intentionally absent

The Day 6 consumer group exists, but the following remain future work: a retry **re-drive consumer**, delay scheduler, tiered retry families, outbox, and cross-system exactly-once claim. Day 7's Flink job uses Kafka transactions for `incidents.v1` only; it does not make MySQL or Redis exactly-once. Day 8's Iceberg sink is append-only and checkpoint-committed; it does not make Kafka or MySQL exactly-once. Day 11 adds tenant-scoped Qdrant runbook retrieval and a mock/hosted LLM adapter. Day 12 adds three fixed read-only MCP diagnostics, a five-hop shared-deadline ReAct runtime, and a synthetic 20-case RAG gate, but not arbitrary SQL/shell tools, autonomous remediation, incident correlation, AIRS, a live Kafka/MySQL verification, a 50-case evaluation suite, or production semantic/model-quality claims. The default hash embedding is lexical; no retrieval-quality or benchmark claim is made. The hosted OpenAI-compatible adapters were not exercised without credentials. The MCP process is single-tenant local configuration; SQL diagnostics do not add a tenant predicate because the existing `events` table has no tenant column. Live Kafka/MySQL and Streamable HTTP were not exercised. The Iceberg/Trino baseline exists, but snapshot expiration, orphan-file cleanup, Parquet/Hadoop runtime support, and an end-to-end Kafka -> Flink -> Iceberg exactly-once test do not. No production app container, multi-instance deployment, replication, failover, HA, TLS, production identity provider, per-tenant authorization beyond the single configured token, or Prometheus/tracing is implemented. MySQL, Redis, Kafka, MinIO, the REST catalog, Trino, and Qdrant are single local containers on loopback. Event persistence and Kafka publishing are asynchronous behind the bounded queue; `202` is still only queue admission. Kafka idempotence covers producer retries, not repeated business events. Epoch fencing is database-enforced, but no distributed epoch issuer, leader election, or lease service exists. The incident write circuit breaker, Kafka producer, consumer, Flink job, Iceberg sink, and AI analyst are process-local or single-node. Day 13/14/15 and R1a add an unprivileged Rust R0 diagnostics core, a local append-only job journal, a loopback-tested mTLS gRPC transport library, and a local durable control-plane store for hosts, agents, enrollment hashes, and jobs. The transport is not started by the CLI and is not wired to the control store. There is no durable session store, certificate authority, reconnection/resume, certificate rotation or revocation, TLS-1.3-only enforcement, privileged helper, central policy, approval, signed grant, outbox dispatcher, audit, MCP remote-operation tool, OpenTelemetry, Langfuse, or systemd sandboxing. The journal is a single local file with one exclusive lock and is not tamper-proof against a local privileged attacker. rustls negotiates TLS 1.2/1.3 and the tests do not assert the version. No agent idle-memory, CPU, transport-throughput, or journal-throughput benchmark was run.
