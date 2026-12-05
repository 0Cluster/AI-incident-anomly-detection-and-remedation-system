# 15-Day Capstone Roadmap

This is a scope-control plan, not a promise that every stretch item will fit. Completed work is marked **Done**; future work is marked **Planned**. Nothing future is described as implemented.

## Guiding constraints

- One host for the early days; infrastructure is added only when the previous boundary is verified.
- Each day must leave a runnable, documented increment.
- Real results only: no invented test counts, latencies, startup numbers, or benchmark claims.
- The AI incident platform and the Rust remote operations agent are the two resume projects; the earlier Rust LSM engine is deferred. Do not blur their claims.
- Prefer correctness and observable failure behavior over feature count.

## Day-by-day plan

| Day | Focus | Deliverable / exit criterion | Status |
|---:|---|---|---|
| 1 | Foundation and decisions | Repository shape, project model, stack decisions, scope boundaries | Partially folded into Day 2; no separate committed code |
| 2 | Bounded ingestion | Java 21 HTTP service, validated events, bounded queue, workers, metrics, overload behavior, graceful shutdown, benchmark | **Done** |
| 3 | Durable state and admission limits | MySQL event/incident persistence, Flyway schema, optimistic incident versions, Redis sliding-window limiter | **Done** |
| 4 | Downstream resilience and fencing | Database-enforced epoch fencing, fenced optimistic incident updates, transactional audit rollback, Resilience4j circuit breaker, real-MySQL concurrency tests | **Done** |
| 5 | Durable transport boundary | Idempotent Kafka producer, bounded worker acknowledgement handling, local KRaft smoke verification; `202` remains queue admission | **Done** |
| 6 | Resilient transport consumer | Bounded Kafka consumer, manual next-offset commits, idempotent MySQL replay, retry/DLQ handoff, cooperative rebalance, bounded shutdown | **Done** |
| 7 | Stream anomaly detection | Flink 2.0 stateful job, event-time windows, RocksDB checkpoints, structured alerts | **Done** |
| 8 | Lakehouse baseline and query | Append-only Iceberg sink through the local REST catalog and MinIO; Trino snapshot/files/count/historical verification | **Done** |
| 9 | Incident correlation and AI investigation | Correlate events into incident candidates with explainable rules and timestamps; hosted investigation plus offline mock fallback | Correlation **planned**; AI analyst slice delivered under Day 11 |
| 10 | Retrieval | Qdrant-backed evidence retrieval; grounding and citation of retrieved artifacts | **Done** (Day 11) — dense + BM25/RRF runbook evidence retrieval |
| 11 | AI analyst vertical slice | Tenant-scoped retrieval, grounded SSE analysis, mock/hosted provider, tests | **Done** |
| 12 | Bounded ReAct and Platform MCP | Read-only diagnostics, bounded investigation runtime, deterministic RAG evaluation | **Done** |
| 13 | Rust remote-agent foundation | Typed R0 host diagnostics, local allowlist, bounded execution, tests | **Done** — offline R0 diagnostics only |
| 14 | Durable job journal | Persist intent before dispatch, idempotent assignment, explicit `unknown_outcome`, crash recovery, tests | **Done** — local file only; no transport |
| 15 | Agent transport and enrollment | Versioned Protobuf contracts, gRPC bidirectional streaming, mTLS, single-use hashed enrollment tokens, sessions, heartbeats, journal-wired assignment | **Done** — mTLS stream verified on loopback; reconnection, certificate issuance/rotation, and TLS-1.3-only pinning not implemented |

## Post-capstone remote operations phases

The master specification is larger than the original 15-day capstone. The
remaining boundaries are tracked honestly as planned phases, not as completed
days:

| Phase | Scope | Status |
|---|---|---|
| R1 | Control plane, host/agent registry, durable jobs, central policy, approval binding, signed execution grants | **Implemented as libraries (R1a–R1h)**: durable host/agent/enrollment/job/session state, durable transport enrollment, central policy, bound approvals, Ed25519 grants, local gate, durable authorization, outbox, control-plane facade, session resume, authorized-grant dispatch over mTLS, a tenant-authenticated versioned control API with mTLS, and one shared dispatch/reconciliation coordinator used by both adapters. No production identity provider, distributed queue, or reconciliation UI |
| R2 | Separate privileged helper, Unix-domain socket, local grant validation, post-execution verification | **Partially implemented**: CA-side certificate lifecycle with durable metadata records and gRPC revocation enforcement, typed Unix-socket helper protocol with grant validation and a mock backend, and redaction. No installed root helper, privilege separation, CA key custody, external CRL/OCSP enforcement, or TLS-1.3 pinning in the live transport |
| R3 | MCP gateway remote-diagnostic tools and proposal/approval/remediation flow | **Partially implemented**: allowlisted `agent-mcp` stdio JSON-RPC tools over the authenticated control API with fixed tenant/token, redacted results, and explicit reconciliation. No deployed MCP service, approval minting, or hosted-model integration |
| R4 | OpenTelemetry, Langfuse, production redaction, load/failure tests, end-to-end review | **Partially implemented**: redaction in the core and MCP results, plus a bounded redacted recorder with deterministic synthetic load tests. No OpenTelemetry, Langfuse, external exporters, benchmarks, or production load/failure tests |

## Remote operations track

The master product specification expands the original 15-day capstone from an
ingestion/AI investigation platform into a unified infrastructure operations
platform. The repository now treats the Rust remote agent as the primary Rust
track; the earlier Rust LSM-tree idea is deferred and is not part of the remote
operations claims.

Current state by boundary:

| Boundary | Status |
|---|---|
| Java ingestion, MySQL/Redis, Kafka, Flink, Iceberg/Trino | Implemented in earlier increments |
| Incident correlation and public incident API | Not implemented |
| Python RAG/ReAct investigation and read-only Platform MCP | Implemented Day 11/12; hosted paths unverified |
| Rust node agent R0 diagnostics and local policy | Implemented Day 13 |
| Durable job journal and `UNKNOWN_OUTCOME` handling | Implemented Day 14 |
| Versioned agent Protobuf, gRPC bidi stream, mTLS, single-use enrollment | Implemented Day 15 as a library and loopback test; no deployed control plane |
| Durable control-plane state: hosts, agents, enrollment hashes, jobs | Implemented R1a as a local append-only library |
| Durable enrollment consumed by the mTLS transport | Implemented R1b on loopback |
| Session registration, rotating resume token, revocation, bounded backoff | Implemented R1d on loopback; no distributed session ownership |
| Central policy, bound approvals, Ed25519 grants, local gate | Implemented R1c as libraries and tests; not exposed through an API |
| Durable authorization, authorized-only outbox, control-plane facade | Implemented R1c; outbox transport is mock/synchronous, not live gRPC |
| Authorized grants on the mTLS assignment path | Implemented R1e/R1h: `GrantEnvelope` in `JobAssignment`, transport adapter, verification before job journaling, and a runner/serve execution loop |
| Versioned control-plane API | Implemented R1f/R1g/R1h: `control.v1` gRPC with tenant-bound bearer tokens, hashed token storage, optional mTLS, per-RPC tenant checks, and a `Dispatch` RPC using the shared coordinator |
| Reconciliation of an uncertain send | Implemented R1f/R1g as explicit terminal resolutions plus optional `MarkUnknownOutcome` on dispatch failure; no requeue, host probe, or UI |
| Certificate issuance/rotation/revocation/CRL | Implemented R2/R2b: durable metadata store and gRPC Open-time revocation/expiry enforcement; no CA key custody or rustls/peer CRL enforcement |
| Privileged helper and signed-grant validation | Typed Unix-socket protocol and local grant check implemented R2 with a mock backend; real root helper not installed |
| Production redaction | Implemented as a library and wired into the execution core; not wired to trace/log exporters |
| MCP gateway for remote operations | Implemented R3 as an allowlisted Rust stdio JSON-RPC gateway; no full MCP framing, operator UI, or approval authority |
| Bounded redacted telemetry and synthetic load tests | Implemented R4 locally; no exporters or benchmarks |
| OpenTelemetry, Langfuse, production load/failure tests | Not implemented |

## Current post-capstone increments: R1c–R1h, R2/R2b, R3 gateway, and R4 telemetry (Done)

R1c adds the authorization boundary and outbox:

- exact-match, versioned central policy; zero matches deny and duplicate rules
  fail;
- approvals bound to tenant, host, environment, agent, job, operation, version,
  parameter hash, policy version, playbook version, expiry, and nonce;
- Ed25519-signed execution grants with bounded TTL, clock skew, and nonce
  replay protection;
- `agent-gate` verifies the grant and canonical parameter hash before the
  bounded runtime, without widening local policy;
- `agent-control` persists authorization and refuses dispatch without it;
- `agent-outbox` dispatches only authorized, never-dispatched jobs, records
  dispatch before the send, and never retries an uncertain send;
- `agent-control-plane` composes store, authorizer, and outbox and resolves the
  environment from the registered host.

R1d adds durable session resume:

- `ResumeHello` and `ServerHello.session_resume_token`/`resumed` in `agent.v1`;
- `SessionRecord` with only the hash of a rotating `sres_` token;
- session registration requires a consumed enrollment for the same binding;
- resume rotates the token and rejects unknown, replayed, malformed, expired,
  revoked, and mismatched requests;
- bounded `ReconnectBackoff`;
- real mTLS loopback tests prove resume, rotation, replay rejection, and
  memory-mode unavailability.

R1e carries persisted grants over the wire:

- `agent.v1` `JobAssignment` adds `playbook_version` and bounded
  `authorization_json` (`GrantEnvelope` with the signed grant and optional
  bound approval);
- `TransportService::dispatch_pending_authorized` reads authorized jobs from
  the durable control store, checks the destination binding, records dispatch
  before the send, and sends over mTLS;
- `require_authorization` verifies the envelope, canonical parameter hash,
  signature, binding, expiry, approval, and nonce before the session journals a
  new assignment; unauthorized assignments are not delivered;
- `agent-gate::verify_assignment` exposes the same check to an agent-side
  caller; the CLI does not yet execute assignments through it.

R1f adds a versioned API and explicit reconciliation:

- `control.v1.ControlApi` with `api_version = 1` on every request; the service
  exposes evaluate, submit, get, pending, prepare-dispatch, reconcile, result,
  and cancel over the existing `ControlPlane` facade;
- `JobIdentity` omits environment so the registered host is authoritative;
- `PrepareDispatch` returns plans with persisted `GrantEnvelope` JSON and
  `assignment_from_plan` validates them into `agent.v1` assignments;
- `agent-control` records `ReconciliationRecord` events with confirm, unknown
  outcome, and cancel; terminal state is final, repeats are idempotent, and
  requeue is deliberately absent;
- the API has no TLS, caller authentication, Dispatch RPC, or operator UI.

R1g adds API authentication and reconciled dispatch:

- `ApiAuth` requires `Authorization: Bearer <token>`, stores only SHA-256
  token hashes, binds each token to one tenant, and rejects cross-tenant
  requests;
- `server_tls_config` requires a CA-signed client certificate;
- the transport adapter records dispatch before destination checks and the
  send, and `MarkUnknownOutcome` terminates failed sends with a machine
  reason code instead of retrying.

R1h adds one shared dispatch coordinator:

- `agent-dispatch` owns plan preparation, plan-to-assignment conversion,
  dispatch-state ordering, failure policy, and reconciliation;
- both `agent-transport` and `agent-control-api` call it, and the API now has a
  `Dispatch` RPC that requires an attached transport;
- neither adapter retries or requeues an uncertain operation.

R2c binds the verified client certificate to the enrolled tenant, host, and
agent identity before a session is registered.

`agent-runner` now closes the agent-side loop: it consumes assignments over
mTLS through the grant gate, executes bounded diagnostics, reports results, and
the transport mirrors accepted results into the durable control store.

The AI investigation workflow now implements the explicit state graph with
typed evidence, bounded diagnostics, mandatory policy/approval/grant/execution
boundaries, untrusted-output filtering, and redacted traces
(`services/ai-analyst/ai_analyst/workflow.py`, 15 tests).

Systemd unit templates for the agent and helper were added and syntax-verified
but are not installed or runtime-tested.

`agent-playbook` adds an immutable, signed, versioned playbook registry that
`ControlPlane::submit` consults when configured.

`services/operations-service` pins the versioned Java control-plane REST
contract with deterministic risk policy, idempotent job intent, a distinct-human
approval boundary with exact request digests, tenant-scoped audit, and an inert
MySQL V3 migration. It is a local facade, not wired to the Rust transport.

R4 adds bounded, redacted telemetry:

- `agent-observability::Recorder` with a bounded ring, redacted fields,
  counters, and JSON Lines export;
- MCP method-level telemetry that never records tool arguments or results;
- deterministic 200-event synthetic load and oversized-input tests.

R3 adds an MCP-style remote-operation gateway:

- allowlisted tools for policy evaluation, submission, dispatch planning,
  dispatch, status, result, cancellation, and reconciliation;
- tenant and bearer token fixed at construction, tenant overrides rejected,
  approvals accepted only as externally signed JSON;
- redaction applied to every tool result; no shell/SQL/path tools.

R2b adds durable certificate metadata and revocation enforcement:

- `CertificateStore` persists issued/revoked metadata in a locked, fsynced
  append-only log;
- `verify_der` rejects unknown, revoked, expired, and fingerprint-mismatched
  certificates;
- `TransportService::with_certificate_authority` enforces that check at gRPC
  `Open` before a stream is created.

R2 adds library slices:

- CA-side certificate issuance, rotation, revocation, CRL, and a TLS-1.3-only
  server-config builder;
- a typed Unix-domain-socket helper protocol with `SO_PEERCRED`, server-side
  grant and canonical-parameter verification, a verification hook, and a
  secret-free audit summary;
- deterministic text/JSON redaction wired into the execution core before the
  output bound.

Evidence:

- `cargo fmt --all -- --check`: PASS.
- `cargo clippy --workspace --all-targets -- -D warnings`: PASS.
- `cargo test --workspace`: **239 passed, 0 failed**.
- Groups: authorization 17, config 7, contracts 7, control 27, control-api 8,
  control-plane 7, core 10, diagnostics 8, dispatch 2, enrollment 10, gate 14,
  helper 10, journal 15, mcp 4, observability 7, outbox 4, pki 7, policy 6,
  protocol 4, redaction 10, session 20, transport 16, CLI 10, ops-console 3,
  playbook 5, runner 1.

Not implemented: a production identity provider, token rotation/revocation,
CRL enforcement, a distributed queue or cross-process job ownership, a
deployed executor service, a host-outcome probe or reconciliation UI,
signing-key custody/rotation, a MySQL certificate table, CA key custody,
CRL/OCSP enforcement in the rustls verifier, end-to-end TLS-1.3-only pinning, a
real root helper and privilege separation, a deployed MCP service or approval
authority, OpenTelemetry/Langfuse, external exporters, benchmarks, and
production load/failure tests.
[docs/ARCHITECTURE.md#r1c-authorization-grants-outbox](docs/ARCHITECTURE.md#r1c-authorization-grants-outbox),
[docs/ARCHITECTURE.md#r1d-session-resume](docs/ARCHITECTURE.md#r1d-session-resume),
[docs/ARCHITECTURE.md#r1e-authorized-assignment-transport](docs/ARCHITECTURE.md#r1e-authorized-assignment-transport),
[docs/ARCHITECTURE.md#r1f-control-api-reconciliation](docs/ARCHITECTURE.md#r1f-control-api-reconciliation),
[docs/ARCHITECTURE.md#r1g-api-auth-mtls-reconciled-dispatch](docs/ARCHITECTURE.md#r1g-api-auth-mtls-reconciled-dispatch),
[docs/ARCHITECTURE.md#r1h-shared-dispatch](docs/ARCHITECTURE.md#r1h-shared-dispatch),
[docs/ARCHITECTURE.md#r2b-durable-certificates-crl](docs/ARCHITECTURE.md#r2b-durable-certificates-crl),
[docs/ARCHITECTURE.md#r3-mcp-remote-operations](docs/ARCHITECTURE.md#r3-mcp-remote-operations),
[docs/ARCHITECTURE.md#r4-observability](docs/ARCHITECTURE.md#r4-observability),
and
[docs/ARCHITECTURE.md#r2-certificates-helper-redaction](docs/ARCHITECTURE.md#r2-certificates-helper-redaction).

## R1b durable enrollment in the transport (historical, Done)

> Historical snapshot. Later increments added session resume, policy,
> approvals, grants, an outbox, authorized grants on the wire, a versioned
> control API, reconciliation, certificate libraries, a helper protocol, and
> redaction. The "not implemented" list below describes R1b only.

R1b connects the R1a control store to the mTLS transport. Enrollment is now
authority-agnostic: `AgentSession` consumes through an `EnrollmentConsumer`
trait, and `TransportService::with_control_store` selects the durable store.

Implemented:

- An `EnrollmentConsumer` trait in `agent-enrollment`, implemented by both the
  in-memory authority and `ControlStore`.
- `EnrollmentSource::{Memory,Durable}` in `agent-transport`, with
  `TransportService::new` for the Day 15 path and `with_control_store` for the
  durable path.
- Durable issuance requires a registered host and agent and returns the secret
  once plus the persisted hash.
- Durable consumption records the session ID on the grant and survives a
  transport restart.
- Three transport tests cover hash-only storage, single use over the wire, the
  persisted consumed session ID, rejection of an unregistered agent, and secret
  redaction in `Debug`.

Evidence:

- `cargo fmt --all -- --check`: PASS.
- `cargo clippy --workspace --all-targets -- -D warnings`: PASS.
- `cargo test --workspace`: **104 passed, 0 failed**.
- Transport tests: 8. Control tests: 16.

Not implemented: session persistence/resume, control-store job state in the
transport, certificate issuance/rotation/revocation, central policy, approval
binding, signed execution grants, an outbox dispatcher, a control-plane
HTTP/gRPC API, audit export, the privileged helper, remediation, MCP
remote-operation tools, OpenTelemetry, and Langfuse. Details are in
[docs/ARCHITECTURE.md#r1b-durable-enrollment-transport](docs/ARCHITECTURE.md#r1b-durable-enrollment-transport).

## R1a durable control-plane state (historical, Done)

R1a added `remote-agent/crates/agent-control`, a tenant-scoped, append-only
control-plane store. At that point the transport still used its in-memory
enrollment authority.

Implemented:

- Host registration with a tenant, host, and environment binding.
- Agent registration on a registered host, with a shape-validated Ed25519
  public key. The key is stored but not yet used for certificates or grants.
- Single-use enrollment grants bound to tenant, host, environment, agent, and a
  capability subset. Only SHA-256 token hashes are persisted; the plaintext
  token is returned once.
- Durable job intent before dispatch, a dispatch record tied to a session ID,
  and explicit terminal states (`succeeded`, `failed`, `cancelled`,
  `unknown_outcome`).
- `pending_jobs(tenant)` returns never-dispatched jobs in creation order; this
  is the restart retry set, not an outbox dispatcher.
- Tenant-scoped lookups and conflicts. A binding or capability mismatch does
  not consume an enrollment token.
- One append-only JSON Lines file with one exclusive advisory lock. Every
  mutation is appended, flushed, and `sync_data`d before the in-memory
  projection changes.
- Replay truncates only a trailing partial record, rejects a corrupt complete
  record, checks monotonic sequence numbers, and fails closed on an unsupported
  schema version.
- Idempotent registration, duplicate job intent, duplicate dispatch, and
  duplicate terminal results. Conflicting intents and illegal transitions are
  rejected.

Evidence:

- `cargo fmt --all -- --check`: PASS.
- `cargo clippy --workspace --all-targets -- -D warnings`: PASS.
- `cargo test --workspace`: **101 passed, 0 failed**.
- The 16 `agent-control` tests use temporary files and cover persistence,
  tenant scoping, hashed single-use enrollment across reopen, non-consuming
  mismatch paths, durable job intent, idempotency and conflicts, result
  mapping, cancellation, ordering, torn-tail truncation, corrupt-line and
  schema-version failure, lock exclusion, and idempotent replay.
- No external service, root privilege, hosted credential, or performance
  measurement was used.

Not implemented: transport integration with the store, durable session records,
session resume/reconnection, certificate issuance/rotation/revocation, central
policy, approval binding, signed execution grants, an outbox dispatcher, a
control-plane HTTP/gRPC API, audit export, the privileged helper, remediation,
MCP remote-operation tools, OpenTelemetry, and Langfuse. Details are in
[docs/ARCHITECTURE.md#r1-control-plane-state](docs/ARCHITECTURE.md#r1-control-plane-state)
and [remote-agent/README.md](remote-agent/README.md).

## Day 15 (historical, Done)

Day 15 adds the agent transport, enrollment, and session boundary in
`remote-agent/crates/agent-contracts`, `agent-enrollment`, `agent-session`, and
`agent-transport`. It is a tested loopback slice, not a deployed control plane.

Implemented:

- Versioned `agent.v1` Protobuf envelopes and a bidirectional `AgentTransport`
  gRPC service.
- Bounded encode/decode helpers with a 1 MiB envelope cap and an explicit,
  closed protocol version.
- Single-use enrollment tokens: 256 bits from the OS RNG, an `enr_` prefix,
  stored only as a SHA-256 hash, with a 60-second to 1-hour TTL bound.
- Enrollment binding to tenant, host, environment, agent, and the granted
  capability subset. A binding or capability mismatch does not consume the
  token.
- A transport-agnostic `AgentSession`: protocol/version checks, enrollment
  redemption, heartbeat sequencing, assignment expiry and nonce replay checks,
  in-flight limits, and per-session job ownership.
- Journal-wired assignment: `accept_assignment` persists the intent before the
  transport sends the `JobAssignment`; a duplicate delivery returns `Duplicate`
  and is not dispatched twice.
- Result mapping: `OK` to `succeeded`, `FAILED`/`DENIED` to `failed`, and
  `TIMEOUT`/`UNKNOWN_OUTCOME` to `unknown_outcome`.
- mTLS with rustls: the server requires a client certificate signed by the
  configured CA, and the client pins the CA and presents its own certificate.
- Bounded tonic send/receive message sizes.

Evidence:

- `cargo fmt --all -- --check`: PASS.
- `cargo clippy --workspace --all-targets -- -D warnings`: PASS.
- `cargo test --workspace`: **85 passed, 0 failed**.
- The five transport tests run a real tonic server and client on
  `127.0.0.1` with generated certificates. They cover a full mTLS session with
  hello, assignment, heartbeat, result, and journal state; an unknown-token
  denial; a client with no certificate; and token reuse.
- No external service, root privilege, or hosted credential was used.

Not implemented: reconnection/resume, session persistence, certificate
issuance, rotation or revocation, TLS-1.3-only pinning, a deployed control
plane, central policy, approvals, signed grants, an outbox, the privileged
helper, remediation, MCP remote-operation tools, OpenTelemetry, and Langfuse.
The gRPC service is not wired into the `node-agent` CLI and is not installed as
a service. Details are in
[docs/ARCHITECTURE.md#day-15-transport-enrollment](docs/ARCHITECTURE.md#day-15-transport-enrollment)
and [remote-agent/README.md](remote-agent/README.md).

## Day 14 (historical, Done)

Day 14 adds a durable, append-only job journal in
`remote-agent/crates/agent-journal/`. It is the persistence and state-safety
boundary that a future transport must call before dispatching an operation. It
is not a control plane, network service, or outbox.

Implemented:

- A versioned JSON Lines journal with one record per append and `sync_data`
  before a successful return.
- Immutable job intent: job ID, registered operation ID, operation version, and
  a lowercase SHA-256 parameter-hash digest supplied by the caller.
- Idempotent assignment: the same intent returns `AlreadyAssigned`; a different
  intent for the same job ID returns `Conflict`.
- An explicit lifecycle: `assigned`, `running`, `succeeded`, `failed`,
  `cancelled`, and `unknown_outcome`.
- `recover_running` reconciling a crash as `unknown_outcome`.
- `begin_retry` refusing non-idempotent jobs; only an explicit
  `resolve_unknown` operator decision can settle them.
- An exclusive advisory file lock, bounded line size, bounded attempts, and
  machine-only error codes.
- Replay validation of sequence order, immutable fields, timestamps, attempts,
  transitions, and the non-idempotent retry prohibition.
- Fault tests for torn tails, corrupt complete lines, and a second opener.

Evidence:

- `cargo fmt --all -- --check`: PASS.
- `cargo clippy --workspace --all-targets -- -D warnings`: PASS.
- `cargo test --workspace`: **47 passed, 0 failed**.
- The 15 new journal tests use real temporary files and reopen the journal. No
  network, root privilege, credential, or performance measurement was used.

Not implemented: gRPC/Tonic, Protobuf, TLS/mTLS, enrollment, machine identity,
heartbeats, reconnection, outbox, privileged helper, signed grants, central
policy, approvals, control-plane APIs, MCP gateway, OpenTelemetry, and Langfuse.
Details are in
[docs/ARCHITECTURE.md#day-14-durable-job-journal](docs/ARCHITECTURE.md#day-14-durable-job-journal)
and [remote-agent/README.md](remote-agent/README.md).

## Day 13 (historical, Done)

Day 13 adds the first Rust remote-agent increment in `remote-agent/`. It is an
offline, unprivileged R0 diagnostics core, not a deployable remote agent.

Implemented:

- A versioned typed protocol with six closed operation IDs:
  `host.cpu.inspect`, `host.memory.inspect`, `host.disk.inspect`,
  `host.filesystem.inspect`, `host.network.inspect`, and
  `host.uptime.inspect`.
- A deterministic `local-r0-v1` allowlist that denies unknown, version-
  mismatched, non-R0, approval-required, and argument-bearing requests.
- Bounded `/proc` and `statvfs` collectors with fixed paths, 64 KiB file reads,
  32-entry list caps, and a 64 KiB final result bound.
- A shared execution core with request validation, a 2-second operation
  timeout, explicit failure statuses, and no empty-success path.
- A `node-agent` CLI with structured JSON output and distinct exit codes.
- Unit and CLI integration tests.

Evidence:

- `cargo fmt --all -- --check`: PASS.
- `cargo clippy --workspace --all-targets -- -D warnings`: PASS.
- `cargo test --workspace`: **32 passed, 0 failed**.
- A local CLI smoke returned `status=ok` with structured memory data and
  `policy.decision=allow`. An unknown `query_db` request returned
  `status=unsupported`, `error.code=unknown_operation`, and exit code 2.

Not implemented in Day 13: gRPC/Tonic, Protobuf, TLS/mTLS, enrollment, machine
identity, heartbeats, reconnection, privileged helper, signed grants, central
policy, approvals, remote job transport, MCP gateway, OpenTelemetry, and
Langfuse. Day 14 later added the local journal; remote transport is still
absent. No network, root privilege, credential, or performance measurement was
used or claimed. Details are in
[docs/ARCHITECTURE.md#day-13-remote-agent-foundation](docs/ARCHITECTURE.md#day-13-remote-agent-foundation)
and [remote-agent/README.md](remote-agent/README.md).

## Day 12 (historical, Done)

Day 12 added the bounded ReAct incident investigator, the read-only Platform MCP
diagnostics server, and the deterministic 20-case RAG evaluation gate. The
recorded offline suite was **121 passed, 4 deselected**, the optional integration
subset was **4 passed**, the full suite was **125 passed**, and the evaluation
gate passed **17/20** with zero inconclusive cases. Hosted planner/judge calls,
live Kafka/MySQL diagnostics, and Streamable HTTP were **NOT RUN**. Details are
in [docs/ARCHITECTURE.md#day-12-mcp-react](docs/ARCHITECTURE.md#day-12-mcp-react).

## Day 11 (historical, Done)

Day 11 implements the Project A AI analyst vertical slice in
`services/ai-analyst/`. It authenticates a request, derives the tenant from the
trusted bearer token, retrieves up to three distinct runbooks from Qdrant using
dense + BM25 prefetch with RRF and tenant filters, assembles a bounded
source-attributed prompt, and streams a grounded answer over SSE through a
configurable provider.

Evidence:

- `uv run ruff format --check .`, `uv run ruff check .`, and
  `uv run mypy ai_analyst`: PASS (24 source files).
- `uv run pytest -q`: 80 passed, 0 failures, 0 skipped while Qdrant
  `v1.20.3` and Redis `7.4.2-alpine` were running. Four tests are live
  integration tests; the rest are offline.
- A host-run `curl -N` smoke with the deterministic mock provider returned
  `meta`, 31 `token`, `usage`, and `done` events. Retrieval was
  `hybrid`/`degraded=false`, the three sources were distinct runbooks, usage
  was labelled `estimated` with cost `not_configured`, and `done.citations`
  contained only `S1`, the source actually cited.
- Hosted OpenAI-compatible LLM/embedding calls were **NOT RUN** without
  credentials. They are implemented and tested with `httpx.MockTransport`.
- The optional Redis quota adapter is atomic and tested but disabled by
  default. The Compose `ai` profile starts only Qdrant; the FastAPI app is
  host-run for this low-memory increment.

The hash embedding is lexical, not a semantic model. No retrieval-quality,
load, or production claim is made. Details and limitations are in
[docs/ARCHITECTURE.md#day-11-ai-analyst](docs/ARCHITECTURE.md#day-11-ai-analyst)
and [services/ai-analyst/README.md](services/ai-analyst/README.md).

## Day 8 (historical, Done)

Day 8 adds an append-only Apache Iceberg sink for the existing Day 7 alert
stream. The job appends `IncidentAlert` rows to
`lakehouse.events_summary` through the local Iceberg REST catalog and MinIO. The
table is Iceberg format v2, partitioned by `day(window_start)`, and uses Avro
data files because the stock Flink image has no Hadoop classes. Trino 476 reads
the table for snapshot, file, count, aggregate, and historical verification.

Evidence:

- Flink 2.0.0 and Iceberg 1.11.0 client/runtime; the local REST fixture server
  is 1.10.1. The used catalog operations worked across that pair; this is not a
  supported production version matrix.
- The sink uses `DistributionMode.NONE`, no equality fields, no upsert, and no
  deduplication. Every committed checkpoint appends new files and a snapshot.
- The smoke source stays open after the deterministic fixture so the job cannot
  finish before a checkpoint. The main thread waits for a newer snapshot with a
  real `flink.max-committed-checkpoint-id`; `9223372036854775807` is treated as
  the end-of-input sentinel, not checkpoint evidence.
- `mvn clean verify`: ingestion-service 168 tests (17 skipped), detection-engine
  31 tests; 0 failures/errors, `BUILD SUCCESS`.
- A bounded live smoke wrote snapshot `4327753570220745749` on Flink checkpoint
  `1` with parent `4773087280978265476`: 2 added rows, 4 total rows, 2 Avro
  files. The parent was an earlier end-of-input commit (2 rows, 1 file) and is
  retained to show append-only history.
- Trino passed: 2 append snapshots, latest checkpoint ID 1, current rows=4
  distinct_alerts=2 total=1040 errors=1040, per-rule 2 rows each with
  260/260/1.0/52.0, and historical snapshot `4773087280978265476` returned
  2 rows / 520 / 520.
- The table is append-only, so the two runs duplicate alert rows. No snapshot
  expiration, orphan-file deletion, Parquet/Hadoop runtime, or end-to-end
  Kafka-to-Iceberg exactly-once claim is implemented.

Day 7 remains done: Flink 2.0 migration, event-time windows, RocksDB
checkpointing, Kafka alerts, late-event handling, and the tested restore path.
Day 6 remains verified historically: bounded consumer, manual offsets,
idempotent MySQL replay, retry/DLQ handoff, cooperative rebalance, and bounded
shutdown. See
[docs/ARCHITECTURE.md#day-08-iceberg-lakehouse](docs/ARCHITECTURE.md#day-08-iceberg-lakehouse),
[docs/ARCHITECTURE.md#day-07-flink-anomaly-detection](docs/ARCHITECTURE.md#day-07-flink-anomaly-detection),
[docs/ARCHITECTURE.md#day-06-kafka-consumer](docs/ARCHITECTURE.md#day-06-kafka-consumer),
and [docs/project-status.md](docs/project-status.md).

## Planned platform decisions

- **Lakehouse baseline:** Iceberg + Trino, implemented in Day 8 with a local REST catalog and MinIO. Paimon remains a stretch comparison, not a dependency the core demo relies on.
- **AI provider:** one OpenAI-compatible hosted adapter when configured (usable with OpenAI or Groq); an offline deterministic mock is always available. The default demo does not require network access. Hosted calls remain unverified until credentials are supplied.
- **Retrieval:** Qdrant dense + BM25 with RRF and tenant filters is implemented for runbook evidence. It is not a semantic-quality claim; the default hash embedding is lexical.
- **Report modes:** guarded mode and fast mode are measured and reported separately; do not collapse them into one headline number. No such measurement was run in Day 11.
- **Transport:** The Kafka producer and bounded consumer boundaries now exist, but retry re-drive, delay scheduling, an outbox, and queue-survival semantics do not. Day 3 MySQL persistence, Day 5 Kafka publishing, and Day 6 consumer replay are worker-side and do not make `202` durable; 202 remains explicitly non-durable.
- **Rust remote agent:** the master specification makes the remote Linux agent the primary Rust track. Day 13 added an offline R0 diagnostics core; Day 14 added a local durable job journal with explicit `unknown_outcome` handling; Day 15 added versioned Protobuf contracts, single-use enrollment, sessions, mTLS gRPC streaming, and journal-wired assignment. Reconnection, certificate lifecycle, the privileged helper, central policy, approvals, and grants remain planned. The earlier LSM-tree idea is deferred and is not part of the remote-operations claims.

## Exit criteria for the capstone

The final repository should make these statements true and verifiable:

1. A reviewer can build and run the project from a clean checkout.
2. The ingestion service rejects malformed/oversized/overloaded input with the documented statuses and does not silently grow memory without bound.
3. At least one end-to-end incident investigation path is demonstrable, with evidence and a mock fallback.
4. The Rust remote agent has typed operations, local policy, bounded execution, transport/identity tests, and honest security/performance evidence.
5. Documentation separates implemented, verified, and planned work.
6. All performance claims include methodology and caveats.

## Explicit non-goals for the 15 days

- A production multi-tenant SaaS platform.
- Exactly-once delivery claims without the mechanism to support them.
- Kubernetes-scale deployment or a full security certification.
- Training a foundation model.
- A complete query optimizer or storage engine beyond the documented scope.

## Next action after R1b

Continue the control-plane boundary:

1. Persist and restore session identity and connection metadata without reusing
   the enrollment token.
2. Decide a single owner for job state, then integrate the control store with
   the journal before claiming a consistent job lifecycle.
3. Add central policy evaluation and a versioned policy record before job
   creation or dispatch.
4. Add approval binding and Ed25519-signed execution grants over tenant, host,
   agent, operation, version, parameter hash, policy version, playbook version,
   expiry, and nonce.
5. Add an outbox dispatcher that only sends a job after its durable grant is
   recorded, and reconcile uncertain sends as `unknown_outcome`.
6. Add certificate issuance, rotation, revocation, and a TLS-version decision.
7. Add the separate privileged helper only after local grant validation is
   designed and tested.
8. Add OpenTelemetry and Langfuse only after redaction is tested end to end.

The incident-correlation contract is still open: the event schema has only
`source` and `eventType`, and no public incident API or correlation worker
exists. Hosted provider/embedding verification still requires credentials and an
explicit cost decision. Earlier reliability gaps remain: retry re-drive, an
outbox, and a real epoch issuer/lease authority. Keep the current `202` wording
until the admission queue can survive a process restart.
