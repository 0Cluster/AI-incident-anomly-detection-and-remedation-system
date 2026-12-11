# Platform Completion Plan

**Purpose:** single tracking document for the master specification and the
follow-on "complete all remaining work" mission. Update status marks after each
increment instead of asking for a status report.

**Repository:** `<repo-root>`
**HEAD at audit:** `6cf2a57 feat(services): bounded service discovery, monitoring, and MCP evidence`
**HEAD at this update:** `3feb8b7 feat(operations): hand approved Java jobs to the Rust execution plane`
**Last updated:** 2026-12-11
**Mode note:** this file lives in `<plan-dir>` because Plan
mode only permits plan files there. A build agent should mirror it to
`docs/plan.md` when implementation starts.

## Status legend

```text
[x] implemented and tested locally
[~] partially implemented, or implemented without the full specified scope
[ ] not implemented
[!] blocked: needs external services, credentials, root, or multi-process infra
[d] designed/documented only
```

## Verified baseline (2026-12-11, this build)

```text
Rust    cargo fmt --check + clippy -D warnings PASS   419 tests, 0 failed, 3 ignored
Java    mvn test                                      313 tests, 0 failures, 0 errors (26 opt-in skipped)
Python  ruff check + mypy PASS                        192 passed, 5 skipped (no Qdrant/Redis/live provider)
MySQL   V4 JDBC integration (real 8.0.40 container)   2 tests passed
Sandbox unprivileged ops-helper sandbox-check         Landlock ABI 10, seccomp, caps dropped
VPS     single KVM guest, split topology              job dispatched and recorded Succeeded
KVM     root helper as socket-activated service      restart verified, allowlist denial, read-only op, audit chain (Landlock ABI 11)
KVM     full loop op→agent→helper→systemctl          job Succeeded, MainPID changed, audit completed/verified
KVM×2   control plane on VM1, agent on VM2            job dispatched and verified Succeeded
KVM×2   network partition (domif-setlink)             healed: one result, Succeeded; persistent + server restart: Dispatched → no retry → UnknownOutcome
Host    Arch Linux, Intel i3-10110U, 7.7 GiB RAM, Rust 1.99.0, Java 21, Python 3.14.8
Deps    crates.io index reachable; PyPI and Maven Central reachable
```

MySQL 8.0.40 / Kafka 3.9.0 / Qdrant 1.20.3 / Redis 7.4.2 are available through
`compose.yaml` but are not required for the default suites. Flink 2.0, Iceberg,
and Trino were last verified in earlier increments, not in the service increment.

## Implementation progress (this build)

| Batch | State | Evidence |
|-------|-------|----------|
| 1 Key custody | [x] local | `agent-keycustody` (file/memory/mock-PKCS#11), custody-backed `GrantIssuer` |
| 2 Certificate lifecycle | [~] local | client CRL cache, renewal scheduler, ACME and EST clients, OCSP client with local responder fixture, `GetRevocationList` RPC, HTTPS CRL fetcher, CRL-enforcing rustls verifier, and a bounded CRL distribution endpoint; a live CA/EST server and live certificate installation remain |
| 3 Service data plane | [~] local | full Rust data plane, bounded Prometheus exposition, MySQL V4 metadata, metadata REST routes and retention, Rust MCP stdio bridge, Python AI bridge, and a live two-service acceptance fixture (container + user unit: discovery, metrics, health transitions, restart detection); a process-level fixture now covers incident → AI investigation → authorized job, while remote diagnostics and incident resolution remain |
| 4 Flink job | [~] local | `ServiceAnomalyJob` + Kafka source/sink schemas + keyed state/cooldown + detector-state refactor + Java anomaly-to-incident consumer with DLQ + durable detector rule loading + Rust metric producer to `services.metrics.v1`; correlation and trend/seasonality remain |
| 5 OTel/Langfuse | [~] local | Python OTLP/HTTP + Langfuse adapters; Java OTLP exporter + traceparent; Rust OTLP exporter + W3C context; bounded Prometheus/OTel/Grafana Compose profiles (YAML-validated, not run here) |
| 6 OIDC/JWT | [~] local | Rust `agent-authn` + `OidcAuth`; Java `OidcAuthenticator`; browser login with PKCE, bounded sessions, and CSRF; loopback JWKS issuer fixture exercised by both verifiers for real HTTP fetch, rotation, and fail-closed revocation, plus exact role checks; a production IdP and refresh/revocation remain |
| 7 Real helper | [x] local | `ops-helper` binary with peer UID check, grant verification, bounded `/proc` backend, hash-chained audit, and a real Landlock+seccomp+capability-drop sandbox verified unprivileged (ABI 10); one narrow mutating `service.restart` with an exact unit allowlist, direct `systemctl` execution, bounded timeout, unknown-outcome handling, post-execution active-state verification, and node-agent-to-helper forwarding over the Unix socket; installed as a socket-activated root systemd service on a KVM guest (Landlock ABI 11) and verified there: allowlisted restart changed the unit's `MainPID`, non-allowlisted denial, read-only diagnostics, `verified` result, audit chain; cross-UID rejection and install scripts remain |
| 8 Fleet harness | [~] local | `agent-fleet-tests`: 3 in-process agents with separate identities/enrollments/channels, denied-enrollment isolation, aborted-agent unknown-outcome reconciliation, no blind retry, and a deterministic frame-level fault proxy (drop/duplicate/reorder assignments and results); two-VM KVM split, real network partition, control-plane restart, and a bounded 60-job in-process soak exercised; sustained high-rate load remains |
| 9 Frontend | [~] local | allowlisted console with jobs/approvals/audit/operations, tenant-scoped service detail (health, instances, recent anomalies), investigation findings, incidents with timeline/evidence, and a bounded per-job lifecycle timeline, plus OIDC login, bounded sessions, and CSRF-aware mutations; host/agent and agent-side attempt/result views remain |
| 10 Acceptance/docs | [~] local | `docs/ACCEPTANCE.md` records executed suites and the external split; multi-VPS, hosted providers, HSM, and host-root helper proof remain external |

## Hard constraints (unchanged)

- Java 21 `HttpServer` backend; Flink 2.0; MySQL + transactional outbox; Kafka;
  Rust/Tokio agent and control store; Python FastAPI analyst; Qdrant; MCP.
- No arbitrary shell/SQL/path operation. No root node agent. No raw credentials
  or private keys in ordinary tables. Intelligence plane cannot authorize or
  execute privileged work.
- Versioned APIs, migrations, event schemas, and Protobuf. Bounded collection,
  cardinality, queues, and output everywhere.
- Tests must run offline/mocked by default. Commit only after validation. Never
  push. Never claim unverified work.

---

# Part 1 — Status audit of the existing plan

Audit performed by reading the working tree at `6cf2a57`; marks reflect code and
tests that exist now, not documentation claims.

## A. Event ingestion (Java)

- [x] Bounded HTTP `/events`, validation, 400/413/415/422/429/503 contract
- [x] Bounded admission queue, backpressure, bounded shutdown
- [x] MySQL event persistence with idempotent `event_id`
- [x] Redis sliding-window admission limit
- [x] Idempotent Kafka producer to `events.raw.v1`
- [x] Bounded Kafka consumer, explicit offsets, retry/DLQ handoff
- [x] Health endpoint with queue/metric/consumer snapshots
- [~] Source identity: tenant bearer only; no OIDC/provider identity
- [ ] gRPC ingestion
- [x] `jobs.completed.v1`: bounded versioned terminal-job contract with a
      stable job-id key, evidence reference and no grant/raw-output fields,
      published at the explicit verification boundary when configured.
      `incidents.updated.v1` is published by the anomaly consumer.
- [x] `events.normalized.v1`: bounded versioned contract published by the
      Flink detection job from each validated event, with a stable event-id key
      and no copied business payload
- [x] HTTP 202 durability decision: 202 means queue admission only unless a
      durable event store is configured. With persistence enabled the event is
      written to MySQL (idempotent by event id) before 202; a failed durable
      write returns 503 `urn:problem:ingestion:durability-unavailable` with
      `Retry-After: 1` and the client retries safely. Queue-full and stopping
      responses never claim durability

## B. Detection and anomaly detection (Flink 2.0)

- [x] Flink 2.0 DataStream job, event time, watermarks, late events, RocksDB
- [x] Deterministic window rules (error rate/ratio and thresholds)
- [x] Versioned rule IDs and alert identity
- [x] Kafka alert sink to `incidents.v1`
- [x] Iceberg append-only sink, checkpoint commits, Trino verification
- [~] Service anomaly detector logic: EWMA + median/MAD, bounded window and LRU
      series state, evidence-carrying `ServiceAnomaly` in `detection-engine`
- [x] Service anomaly job: bounded Kafka metrics source, keyed detector state
      with TTL and cooldown, `services.anomalies.v1` sink, local Flink test and
      a recorded-metrics deterministic replay fixture
- [x] Anomaly-to-incident consumer in Java: bounded parsing/identity checks,
      deterministic incident identity, idempotent MySQL creation, lifecycle
      events, bounded retry, DLQ, and explicit commits
- [x] Service metric producer: the Rust control plane receives bounded metric
      reports from agents, stores them authoritatively, and optionally projects
      flat, bounded samples to `services.metrics.v1` for Flink (`rdkafka` with
      an async publisher seam; broker failures are non-fatal). Correlation and
      trend/seasonality remain
 - [x] Durable metric-history query: the append-only control journal retains
       metric batches beyond the 32-sample in-memory projection, and
       `control.v1 QueryServiceMetrics` plus the `services.metrics` MCP tool
       return a bounded, tenant-scoped time-range query with an explicit
       `truncated` flag and scan cap. Downsampling/retention and a dedicated
       time-series store remain
- [x] Runtime-configurable detector rules from a durable rule table: the V4
      `service_detector_configs` row is resolved to the highest valid version,
      every numeric field is validated against the detector's own bounds, an
      invalid newer version never blocks a valid older one, and the snapshot is
      loaded once at job start with fail-safe fallback to environment defaults
- [x] Dedup scope documented (`docs/detection-dedup.md`) with a labelled
      evaluation dataset and a regression test reporting precision/recall
- [x] High-cardinality label policy: the Prometheus sink accepts only an
      explicit bounded label-name allowlist (tenant/host/agent/service/
      instance/operation/risk/state/outcome/status/reason/verification/tool);
      job, grant, incident, trace, request, session and pid labels are rejected.
      Retention remains the V4 metadata policy

## C. Incident management (Java)

- [x] Durable incident rows, optimistic version, epoch fencing, audit
- [x] Resilience4j breaker around incident writes
- [x] Typed incident lifecycle enums and validated transitions
      OPEN/ACKNOWLEDGED/INVESTIGATING/MITIGATING/ESCALATED/RESOLVED/REOPENED
- [x] Tenant-scoped public incident API with idempotent creation, optimistic
      concurrency, bounded pagination/filtering, evidence references, and a
      bounded timeline; V3 migration and JDBC store tested against MySQL
- [~] Associations with hosts, services, deployments, and events remain; the
      incident API currently carries a service name and evidence reference

## D. AI investigation and RAG (Python)

- [x] FastAPI analyst, tenant bearer auth, SSE streaming
- [x] Qdrant retrieval abstraction, dense + BM25/RRF, tenant scope, attribution
- [x] Provider-independent LLM gateway: OpenAI-compatible adapter over
      configurable providers (OpenAI, OpenRouter, Groq, Together, Fireworks,
      DeepInfra, DeepSeek presets), runtime routes and fallback, bounded retries
      with backoff+jitter, circuit breakers, provider health, request/tenant
      token budgets, per-tenant usage and cost accounting, structured-output
      validation, tool-call parsing (never execution), and a local
      OpenAI-compatible stub test server. All existing LLM call sites go
      through it; no LangGraph dependency exists (hand-written state machine)
- [x] Bounded ReAct runtime with read-only Platform MCP diagnostics
- [x] Explicit investigation workflow state machine with typed evidence
- [x] Hypotheses with supporting/contradicting evidence, confidence, missing info
- [x] Untrusted tool-output marking and prompt-injection filtering
- [x] Policy/approval/grant/execution/verification ports with separation
- [x] `POST /v1/operations/investigate` fixture-backed endpoint
- [x] Not required — existing deterministic workflow retained by design. The bounded, typed state machine already models incident → evidence → hypotheses → policy → approval → execution → verification; no LangGraph dependency is added.
- [x] Persistent investigation state: bounded hash-chained JSONL store with
      idempotent replay by request fingerprint, tenant isolation, and read
      endpoints under /v1/operations/investigations
- [x] Java-to-AI investigation boundary and record: a bounded injectable HTTP
      client forwards incident evidence (validated evidence array) to the AI
      service with timeouts, redaction, and normalized errors; results and
      failures are stored per tenant/incident (V6) and exposed through
      POST/GET /api/v1/investigations; `OpsApp` passes the configured client
      into the HTTP boundary when `OPS_AI_INVESTIGATION_URL` is set
- [x] Live Java-to-AI trace and tenant binding: the facade forwards a valid W3C
      `traceparent`, the Python workflow continues that trace and returns its
      `trace_id`, and the response tenant must equal the caller's tenant or the
      call fails closed with `ai_tenant_mismatch` before anything is stored
- [ ] Live hosted LLM/embedding verification (gateway implemented; an opt-in
      live smoke test exists but no credentials are available here, so live
      inference is unverified)
- [~] Real semantic embedding provider adapter with retries, timeouts,
      batching, and model/dimension/semantic metadata checks; the deterministic
      hash adapter remains the tested default and no semantic model is live
- [x] Live Qdrant verification: the three Qdrant ingestion integration tests
      and the Redis quota test pass against local Qdrant 1.20.3 / Redis 7.4.2
      containers
- [ ] Corpora beyond runbooks; model-driven hypothesis ranking

## E. AI observability

- [x] Local bounded span/trace exporter, W3C trace context, redaction
- [x] Workflow spans per state transition
- [x] Langfuse batch-ingestion adapter and OTLP/HTTP JSON exporter from Python
      (opt-in, bounded, redacted, retried, failure-isolated)
- [~] Java OTLP/HTTP JSON export with W3C `traceparent` extraction and
      propagation in the operations facade, forwarded into the Python
      investigation workflow so both sides share one trace; OpenTelemetry SDK
      auto-instrumentation (Java/Rust/Python) remains
- [ ] Cross-service trace correlation (Java, Rust, Python)

## F. Remote agent and operations (Rust)

- [x] Unprivileged node agent, six bounded R0 host diagnostics
- [x] Typed operation registry and versioned result envelope
- [x] Durable job journal with `unknown_outcome`, no blind retry
- [x] mTLS bidirectional gRPC, versioned Protobuf, 1 MiB bound
- [x] Single-use hashed enrollment; durable enrollment
- [x] Session registration, rotating resume token, revocation, bounded backoff
- [x] Runner/serve: heartbeats, gate verification, bounded results, shutdown
- [x] End-to-end serve test with real binary/config/TLS/token files
- [x] Strict versioned config, env overrides, redacted token loading
- [x] Structured JSON logging with redaction
- [x] Resource measurement: one-shot 12.4–12.6 MiB; idle 10.2 MiB, 0.0% CPU/8 s
- [~] Runner is sequential; concurrency bound in config only
- [~] Protocol message set is a subset of the specification
- [x] Service discovery: `/proc` + cgroup grouping + restart tracking,
      bounded systemd unit enumeration, Docker/Podman Unix-socket containers,
      listening-port attribution, and manual logical registration
- [x] Monitoring: CPU/RSS/VSZ/threads/FDs/uptime, disk I/O, cgroup v2
      limits/throttling, PSI, listening ports; `ServiceMonitor` loop with
      configurable interval + jitter and periodic agent reporting. Network
      byte counters remain future work
- [ ] Logs, configuration, database, Kafka operations
- [~] OTel-shaped telemetry: OTLP exporters in Rust, Java, and Python exist,
      but no OpenTelemetry SDK/instrumentation is integrated
- [x] Health checks: TCP, plain HTTP, verified HTTPS, DNS, MySQL handshake, and
      Redis PING with thresholds and periodic reporting into the control plane.
      Application-specific probes remain the generic HTTP/HTTPS check
- [x] Privileged helper binary (`ops-helper`) with peer-UID check, grant
      verification, bounded read-only `/proc` backend, hash-chained audit, and
      Landlock/seccomp/capability-drop sandbox (verified unprivileged), plus one
      allowlisted mutating `service.restart` with direct fixed-binary
      execution, a bounded timeout, and post-execution verification; installed
      as a socket-activated root service and verified on a KVM guest, while a
      production host deployment remains external
- [x] Node agent forwards `service.restart` assignments to the helper over its
      Unix socket (`helper_socket` config); it never executes them itself
- [~] systemd unit templates exist and were syntax-checked; no install package

## G. Identity, enrollment, and PKI

- [x] Single-use `enr_` tokens, SHA-256 hashes, full identity binding
- [x] CA generate/load, leaf issue, rotation, revocation, signed CRL
- [x] Durable certificate metadata store, DER revocation/expiry verification
- [x] Client certificate bound to tenant/host/agent identity
- [x] mTLS with required client certificates
- [x] Server-side revocation at gRPC Open (store-backed), `GetRevocationList`
      RPC, client-side CRL fetch/cache/verification, CRL enforcement in a
      rustls client-certificate verifier after WebPKI validation, and a
      bounded HTTP CRL distribution endpoint; see the OCSP item below
- [x] OCSP client: bounded request/response, signature verification against
      the pinned issuer, CertID binding, freshness checks, stale-cache policy,
      and a local responder fixture; public OCSP responders remain external
- [ ] SPIFFE/SPIRE identity documents
- [~] Renewal scheduling (`agent-certlifecycle`): expiry-aware due time
      with deterministic jitter, bounded exponential backoff, and validation
      that a renewal extends expiry with a new serial; ACME/EST clients and
      live certificate installation remain
- [~] CA private-key custody: file/memory providers and a mock PKCS#11 token;
      real HSM and CA-key migration remain external
- [~] ACME client (`agent-certlifecycle::acme`) and EST client
      (`agent-certlifecycle::est`) with a bounded PKCS#7 certificates-only
      parser, tested against local stubs; a live CA/EST server and production
      CA remain
- [x] OIDC/JWT bearer verification in the Rust control API (`agent-authn`) and
      Java operations facade: RS256/ES256, bounded JWKS cache with
      TTL/rotation/stale-while-error, issuer/audience/exp/nbf validation;
      browser sessions with PKCE and CSRF; a loopback JWKS issuer fixture
      exercises real HTTP fetch and rotation, and principals expose exact
      fail-closed role checks. A production identity provider and
      refresh/revocation remain external
- [ ] Production identity provider and token rotation/revocation

## H. Policy, approval, and execution authorization

- [x] Rust exact-match versioned policy; zero match denies; duplicates rejected
- [x] Approval bound to tenant/host/environment/agent/job/operation/version/
      parameter hash/policy/playbook/expiry/nonce
- [x] Ed25519 grants, trusted issuer, TTL, clock skew, nonce replay cache
- [x] Local gate verifies grant and canonical parameter hash
- [x] Java deterministic risk policy (R0 allow, R4 deny, R1–R3 approval)
- [x] Distinct-human approval, exact digest, self-approval rejection
- [x] Immutable signed playbook registry, capability/hash selection
- [x] Helper independently re-verifies grant, binding, parameters, nonce
- [x] Structured decision contract in the Rust grant: deterministic decision
      ID, bounded restrictions, and an exact validity window signed with the
      grant
- [x] `REQUIRE_ADDITIONAL_EVIDENCE` in the Rust policy/authorization API: a
      distinct typed error, no grant, and an approval does not satisfy it
- [x] Multi-party approval: configurable per-risk thresholds
      (`OPS_APPROVALS_R1..R3`, default 1), distinct approvers, rejection as a
      veto, and each decision durable in MySQL; approval history is the
      immutable audit trail
- [~] Approval revocation before execution is implemented in the operations
      facade (job cancelled, grant cleared, immutable audit); OPA integration
      remains
- [x] Grants carry a `grant_id`, an exact (non-wildcard) `resource_scope`, and
      a deterministic playbook binding hash; widening any field fails closed
- [ ] KMS/HSM signing-key custody and rotation

## I. MCP gateway

- [x] Allowlisted JSON-RPC gateway over the authenticated control API
- [x] Fixed tenant/token at construction; tenant override rejected
- [x] No shell/SQL/path/root/approval tools
- [x] Redacted results; bounded arguments
- [x] Service tools: `services.list`, `services.get`, `services.inspect`,
      `services.metrics`, `services.health`, `services.anomalies`,
      `services.logs`; `services.metrics` reads the bounded newest samples by
      default and a tenant-scoped durable time range when
      `from_unix_ms`/`to_unix_ms`/`limit` are supplied
- [x] `services.check_health`: bounded freshness-aware read of stored health
      evidence (never a network probe); `services.logs` returns only the
      bounded, redacted window the agent already reported from an
      operator-configured file; `services.traces` remains unimplemented because
      the control plane has no span store
- [x] Host inspection tools (`hosts.list`, `hosts.get`) backed by
      `control.v1 ListHosts`/`GetHost`; deeper host inspection remains
- [x] MCP resources and prompts: two static bounded resources and two fixed
      prompt templates with validated arguments; no file, shell, or
      configuration channel
- [ ] A deployed MCP service (the gateway runs as a local stdio app)
- [ ] Calling-service authentication beyond the tenant bearer token
- [x] Audit sink for tool invocation metadata: hash-chained JSONL with
      bounded records (tool, tenant, duration, outcome, result code only);
      a sink failure fails the tool call

## J. Job lifecycle and reliability

- [x] Durable intent, authorization, dispatch, terminal result, reconciliation
- [x] `UNKNOWN_OUTCOME`, no automatic retry of uncertain sends
- [x] Idempotent intent digest and tenant-scoped ordering
- [x] Transactional MySQL outbox + Kafka relay + bounded consumer/DLQ
- [x] Approved Java job handoff: bounded canonical arguments, enriched
      `job.authorized` payload, opt-in outbox relay, and an idempotent Rust
      `jobs.requested.v1` consumer that re-validates, re-hashes, applies local
      policy and signs its own grant before dispatch
- [~] State set is CREATED/DISPATCHED/SUCCEEDED/FAILED/CANCELLED/UNKNOWN_OUTCOME
- [ ] Full state machine (POLICY_EVALUATION … EXPIRED)
- [x] Job attempts, result hashes, explicit agent acknowledgements: bounded
      per-job attempt history with the exact result hash and an idempotent
      acknowledgement record, written at the transport result boundary and
      surviving reopen
- [x] Best-effort cancellation: an explicit CLI sends one bounded cancellation
      frame to the connected agent during execution, the agent acknowledges and
      reports a cancelled result, and the store keeps the operator decision
- [x] Post-execution verification is a first-class `verifying` state: a
      successful agent result enters it, and a bounded `Verify` RPC/CLI
      records evidence and resolves success, failure, or unknown outcome
- [x] Distributed ownership leases: bounded, fenced, replay-safe leases on
      non-terminal jobs with acquire/renew/release, expiry, a tenant-scoped
      `GetJobLease` RPC, and an `ops-control lease` read command

## K. Database and APIs

- [x] Flyway V1–V5: events, incidents, incident audit, operations, service
      observability, approval revocation
- [x] JDBC repository, one transaction per mutation, unique intent key
- [~] REST facade: `/api/v1/operations`, `/jobs`, `/approvals`, `/policies`,
      `/playbooks`, `/audit` (in-memory + JDBC variants)
- [~] Host and agent inventory read RPCs (`ListHosts`/`GetHost`) exist;
      the `infrastructure`, enrollment, and results namespaces remain
- [ ] Full entity set in MySQL (tenants, hosts, agents, certificates,
      capabilities, token records, playbooks, job attempts, policy decisions,
      approvals, grants, audit)
- [x] Service inventory/anomaly tables (V4) with JDBC adapter, tenant-scoped
      REST routes, and bounded retention (integration-tested against MySQL)
- [~] Object storage for large outputs and full retention policy remain;
      bounded offset pagination, per-tenant rate limiting with 429/Retry-After,
      and a Prometheus endpoint are implemented in the operations facade
- [ ] Rust control store migrated to MySQL (JSONL today)

## L. Security and deployment

- [x] No arbitrary shell/SQL/path in the agent or MCP gateway
- [x] AI cannot approve or execute; no signing key in AI/MCP
- [x] Agent runs unprivileged; `NoNewPrivileges`
- [x] Replay/tamper/expiry/tenant-mismatch/revoked-certificate tests
- [x] Redaction in execution core, MCP, workflow traces, telemetry, helper audit
- [x] Threat model document
- [x] systemd unit templates for agent/helper/socket (syntax-checked)
- [x] Real helper implemented, installed as a socket-activated root systemd
      service on a KVM guest, and verified there: the agent user reaches the
      root-owned socket, a signed grant restarts an allowlisted unit
      (`MainPID` changes), a non-allowlisted unit is denied, read-only
      diagnostics still work, post-execution verification reports `verified`,
      and the hash-chained audit records each outcome. The service ran with the
      full unit hardening (no capabilities, `no_new_privs`, `PrivateNetwork`,
      `ProtectSystem=strict`, systemd syscall filter) plus the helper's own
      seccomp/Landlock profile (Landlock ABI 11 in the guest)
- [!] Runtime verification of every systemd sandbox setting
- [x] seccomp/Landlock profile for the helper (applied and tested
      unprivileged; host-root verification remains external)
- [ ] Production deployment (containers, TLS provisioning, operator auth)
- [~] Hash-chained helper audit and hash-chained control-store records are
      tamper-evident on reopen; neither chain is anchored outside the host

## M. Platform observability

- [x] Bounded redacted Rust event recorder, counters, JSONL export
- [x] JSON logger; Python span exporter with trace context
- [x] Prometheus exposition from the control store (`agent-metrics` sink and
      endpoint), hosted by `ops-control --metrics-bind`; AI `/metrics` and
      ingestion `/healthz` remain their own in-process views
- [~] OTLP/HTTP export and Langfuse ingestion from the Python AI service
      (adapters tested against local stubs; no collector deployed)
- [x] Local `observability`/`observability-metrics` Compose profiles (OTel
      collector, Prometheus, Grafana) with bounded resources; runtime not
      exercised in this environment and no hosted backend is configured
- [~] Trace correlation in the operations facade (trace id in spans and the
      response `traceparent`); cross-plane incident/job/agent correlation remains
- [x] Prometheus/Grafana Compose profile with provisioned datasource and
      bounded retention (YAML-validated; images not run here)
- [x] Agent connectivity, heartbeat latency, pending jobs, assignments,
      accepted/rejected results, dispatch failures, grant-verification
      failures, sessions, and approval latency are exported at the Prometheus
      endpoints

## N. Testing and performance

- [x] Unit/integration tests (Rust 419 with 3 ignored, Java 313 with 26 opt-in
      skipped, Python 192 passed with 5 opt-in skipped)
- [x] Loopback mTLS, Unix socket, MySQL, Kafka integration tests
- [x] Replay/tamper/tenant/revocation/approval/prompt-injection cases
- [x] Idle and one-shot resource measurements
- [x] In-process fleet/fault harness (3 agents, denied enrollment, aborted
      agent, unknown-outcome reconciliation, no blind retry) with a
      deterministic frame-level fault proxy: duplicate assignment (executed
      once), dropped assignment (stays dispatched, no blind retry, explicit
      reconciliation), duplicate result (lifecycle unchanged), and reordered
      heartbeat/assignment. A real two-VM network partition and a control-plane
      restart were exercised on KVM (see below). Soak and load remain
- [x] Split agent/control-plane topology verified on a single KVM/VPS guest
      (agent on the guest, control plane on the host; job dispatched and
      recorded `Succeeded`) and then across two KVM guests: control plane on
      `<vm-1>` (`<vm-ip4>`), agent on the clone `<vm-2>`
      (`<vm-ip4>`); job dispatched and verified `Succeeded`.
- [x] Real network partition across the two KVM guests (`virsh domif-setlink`):
      with a helper-backed restart in flight, the link was cut. In the healed
      case the result was delivered exactly once after TCP recovery and the job
      reached `Succeeded`. In the persistent case the control plane was killed
      during the partition: the job stayed `Dispatched`, a reconnected agent
      received no re-dispatch, the operator reconciled it `UnknownOutcome`, and
      the unit had been restarted exactly once. Per-process network measurement
      remains open
- [x] Property-based tests for the journal and control-plane state machines and
      leases using a deterministic xorshift generator (no new dependency):
      random operation sequences never escape the transition rules, rejected
      operations do not mutate state, state survives reopen, and leases keep a
      single active owner with a monotonically advancing epoch
- [ ] RAG quality beyond the deterministic gate

## O. Additional requirement: service observability and anomaly detection

- [x] **A. Discovery:** `/proc` processes, cgroup unit/container grouping,
      kernel-thread exclusion, stable IDs, restart counts, systemd unit
      enumeration, container API, ports, and manual registration; systemd
      D-Bus properties remain
- [x] **B. Monitoring:** CPU delta, RSS, VSZ, threads, FDs, uptime, disk I/O,
      cgroup v2 limits/throttling, PSI, continuous bounded loop, configurable
      intervals; network byte counters remain
- [ ] **C. App observability:** OTel metrics/traces/logs and resource attributes
- [x] **D. Health:** TCP, HTTP, HTTPS, DNS, MySQL greeting, Redis PING,
      timeout/interval, failure/recovery thresholds, and periodic reporting
- [~] **E. Flink engine:** EWMA + median/MAD detector plus a keyed Flink job
      and Kafka anomaly sink; durable incident wiring and loaded rules are in
      place; baseline/trend/seasonality/correlation remain
- [ ] **F. Time-series storage:** only a bounded in-memory Prometheus exposition view; no replaceable backend or external backend integration
- [~] **G. AI:** untrusted `ServiceEvidencePort`, a live Java-to-AI boundary
      with tenant/trace binding, a durable investigation store, and live
      AI→MCP evidence for services, hosts, metrics, health and bounded log
      excerpts exist; trace evidence and model/embedding evaluation remain
- [x] **H. MCP:** list/get/inspect/metrics/health/anomalies/logs
- [x] **I. Inventory model (metadata):** V4 MySQL `managed_services`,
      `service_instances`, `service_discovery_events`, `service_health_checks`,
      `service_anomaly_events`, `detection_rules`, and `service_detector_configs`
      with a JDBC adapter, tenant-scoped reads, and bounded retention;
      integration-tested against MySQL 8.0.40.
- [ ] **I. Inventory model (remaining):** host and agent inventory persistence,
      enrollment and certificate record persistence, full job attempt/grant/
      decision/result persistence, and the Rust control-store JSONL → MySQL
      migration are still open (see §K).
- [~] **J. Acceptance:** `scripts/incident-ai-acceptance.py` runs six real
      local processes (ingestion, AI, operations facade, Rust control plane,
      node agent, helper) through incident create/transition, facade reads,
      tenant isolation, AI investigation with trace binding, persisted
      findings, an operator-approved `service.restart`, real agent/helper
      execution, explicit `Verifying` → `Succeeded` verification, and incident
      `RESOLVED` with the hash-verified helper audit as evidence. The approved
      job can also reach the execution plane through the opt-in
      `jobs.requested.v1` consumer with independent validation, hashing,
      policy and grant signing. Remaining: discovery → anomaly → remote
      diagnostics → evidence-backed root cause in the same scenario.

---

# Part 2 — Remaining work, in dependency order

Each batch is independently committable after its own validation. Batches can be
reordered only where the dependency column allows it.

| Batch | Capability | Depends on |
|-------|------------|------------|
| 1 | KeyCustody (`§3`) | — |
| 2 | Certificate lifecycle + revocation (`§4`) | 1 |
| 3 | Service observability data plane + MySQL + MCP reads (`§1`, `§O`) | — |
| 4 | Flink anomaly job + incident integration (`§1 E`, `§O E`) | 3 |
| 5 | OTel + Langfuse exporters, trace correlation (`§6`) | 3 (resource attrs) |
| 6 | OIDC/JWT authenticator (`§8`) | 1 (if key material reused) |
| 7 | Real privileged helper + sandbox (`§2`) | 1, 2 |
| 8 | Fleet/fault-injection harness (`§7`) | 3, 4 |
| 9 | Operator frontend + Java read APIs (`§9`) | 3, 6 |
| 10 | Acceptance demo, docs, full validation (`§12`) | all |

---

## Batch 1 — Key custody (§3)

**State:** [x] implemented. Do not recreate `agent-keycustody`.

- Implemented: `KeyCustody` trait with file and in-memory providers (`0700`
  directory, `0600` files, atomic write, `flock` rotation, versioned metadata,
  revocation), a mock PKCS#11 token, and custody-backed `GrantIssuer`.
- Remaining: real HSM/PKCS#11 module validation and CA-key migration into
  custody (external); optional real `cryptoki` backend feature is not yet wired.

## Batch 2 — Certificate lifecycle and revocation (§4)

**State:** [~] implemented. Reuse existing ACME, EST, CRL and OCSP code.

- Implemented: local CA generate/load, leaf issue/rotate/revoke, signed CRL,
  `GetRevocationList` RPC, bounded HTTP CRL distribution endpoint, client CRL
  cache with pinned-CA signature verification and stale policy, TLS verifier
  CRL enforcement, ACME (RFC 8555) and EST (RFC 7030) clients with local stubs,
  a renewal scheduler with jitter and bounded backoff, and an OCSP client with
  a local responder fixture.
- Remaining: live certificate installation on reconnect without dropping
  sessions; public CA/ACME/EST/OCSP validation (external); host-level trust
  store integration.

## Batch 3 — Service observability data plane (§1, §O)

**State:** [~] implemented. Reuse the existing discovery/monitoring data plane.

- Implemented (3a): `/proc` discovery, cgroup grouping, bounded systemd unit
  enumeration, Docker/Podman socket discovery, listening ports, manual
  registration, `ServiceMonitor` loop with interval/jitter, health probes
  (TCP/HTTP/HTTPS/DNS), and stable identity tracking.
- Implemented (3b/3c): bounded `agent.v1` metrics/health reports, durable
  control-store ring buffers, V4 MySQL metadata tables + JDBC repository with
  bounded retention (integration-tested).
- Implemented (3d/3e): bounded Prometheus sink and endpoint, Rust MCP stdio
  gateway, Python service-evidence bridge (inventory, hosts, health, metrics,
  anomalies, bounded log excerpts) with a live control-plane/MCP acceptance
  fixture, `services.check_health` freshness tool, and a live two-service
  acceptance fixture.
- Remaining: network byte counters, DB/app health probes, downsampling/retention
  and a dedicated time-series store (a bounded durable journal range query is
  implemented), configurable log retention/indexing and `services.traces` (no
  span store yet), systemd D-Bus properties, remote diagnostics in the live
  fixture, and the full anomaly → incident → resolution path.

## Batch 4 — Flink anomaly job and incident integration (§1 E, §O E)

**State:** [~] implemented. Do not rewrite `ServiceAnomalyJob`.

- Implemented: bounded Kafka `services.metrics.v1` source, keyed EWMA +
  median/MAD detector with 24 h TTL and cooldown, `services.anomalies.v1`
  sink, deterministic recorded-metrics replay test, dedup documentation, and a
  labelled evaluation dataset.
- Implemented since: Java `services.anomalies.v1` consumer with bounded
  validation, deterministic anomaly/incident identity, idempotent MySQL
  incident creation, at-least-once `incidents.updated.v1` lifecycle events,
  bounded retry, DLQ handoff, and explicit offset commits.
- Remaining: cross-metric correlation, trend/seasonality, and Flink
  restart-from-checkpoint tests. The Rust control plane now projects received
  metrics to `services.metrics.v1`.

## Batch 5 — OTel and Langfuse exporters (§6)

**State:** [~] implemented. Reuse existing OTLP and Langfuse adapters.

- Implemented: bounded OTLP/HTTP JSON exporters in Python, Java and Rust,
  Langfuse batch ingestion with redaction/retry/bounded queues, W3C
  `traceparent` propagation in the Java facade, and bounded
  `observability`/`observability-metrics` Compose profiles (YAML-validated).
- Remaining: real OTel SDK instrumentation in Java/Rust/Python, unified
  incident/job/tool/trace correlation, runtime validation of the Compose
  profiles, and a deployed collector/Langfuse (external).

## Batch 6 — OIDC/JWT authenticator (§8)

**State:** [~] implemented. Reuse `agent-authn`, the Java verifier, browser
sessions and CSRF.

- Implemented: RS256/ES256 verification with bounded JWKS cache, TTL/rotation,
  stale-while-error and fail-closed policies, issuer/audience/exp/nbf checks,
  Java browser login with PKCE, bounded sessions, and CSRF; a loopback JWKS
  issuer fixture drives real HTTP fetch, key rotation, and fail-closed
  revocation in both Rust and Java; exact role checks fail closed.
- Remaining: production IdP, token rotation/revocation, and calling-service
  identity/tenant delegation for MCP.

## Batch 7 — Real privileged helper and sandbox (§2)

**State:** [~] implemented. Extend the existing `ops-helper`; do not create a
duplicate binary.

- Implemented: socket-activated/explicit-bind helper with `SO_PEERCRED` peer
  UID check, independent grant verification, hash-chained audit, and an
  unprivileged-verified Landlock + seccomp + capability-drop sandbox. The
  narrow mutating `service.restart` accepts exactly one bounded unit argument,
  enforces an exact allowlist fixed at start (absent/empty denies all), runs
  the configured `systemctl` binary directly without a shell under a separate
  sandbox profile, reports a timeout as unknown outcome, and verifies the unit
  is active afterwards.
- Implemented forwarding: the node agent routes `service.restart` assignments
  to the helper socket (`helper_socket` config, `OPS_AGENT_HELPER_SOCKET`); the
  helper independently re-verifies the grant and enforces its unit allowlist.
  The service-control sandbox profile keeps seccomp (spawn/socket syscalls
  only), drops capabilities, sets `no_new_privs`, restricts writes with
  Landlock, denies TCP bind/connect, and grants execute only to the configured
  binary and its ELF interpreter. It is verified in a subprocess: the fixed
  binary runs, another binary cannot, writes and TCP are denied.
- Verified on the KVM guest: root installation as `ops-helper.socket` +
  `ops-helper.service`, socket `root:ops-helper 0660`, the agent user in
  `ops-helper`, grant verification, allowlisted restart with a changed
  `MainPID`, non-allowlisted denial, read-only diagnostics, `verified`
  post-execution check, and the audit chain. The deployment template was
  corrected from this run: `StandardInput=socket` prevented fd-3 activation,
  and the one-process-per-connection service needs `StartLimitIntervalSec=0`.
- Verified end-to-end on the KVM guest: the control plane on the host queued
  `service.restart` with `{"unit":"capstone-demo.service"}`, the unprivileged
  agent on the guest opened a session advertising the helper-backed
  capability, received the assignment, verified the grant, and forwarded it
  over the helper socket. The root helper independently re-verified the grant,
  restarted the unit, confirmed it active, and the control plane recorded the
  job `Succeeded` after explicit verification. `MainPID` changed on each run
  (5032 → 5192 in the final run) and the audit chain recorded
  `completed`/`verified`. This required bounded argument persistence in the
  control store and dispatch, and canonical parameter hashing shared by the
  control plane, session, and gate.
- Implemented since: cross-UID rejection (a peer whose UID differs from
  `allowed-uid` is refused before any request is read) and
  `deploy/install-helper.sh` with install/upgrade/uninstall actions, a staging
  `--root` mode used in tests, and upgrade that never overwrites `helper.env`.
  A tmpfiles snippet gives the socket directory group traversal.
- Remaining: nothing locally implementable for this batch beyond a real
  rollback of a broken binary (uninstall then install covers it).

## Batch 8 — Fleet and fault-injection harness (§7)

**State:** [~] implemented. Reuse `agent-fleet-tests` and the three-agent
foundation.

- Implemented: multiple distinct agent identities, enrollment isolation,
  aborted-agent unknown-outcome reconciliation, no blind retry, a verified
  single-KVM split topology via `ops-control`, and two-VM validation:
  control plane on one KVM guest and agent on a cloned second guest, plus a
  real `virsh domif-setlink` network partition. The healed partition delivered
  one result after TCP recovery; the persistent partition with a control-plane
  restart left the job `Dispatched`, got no blind re-dispatch on reconnect, and
  was reconciled `UnknownOutcome` while the unit had restarted exactly once.
- Implemented since: a deterministic frame-level fault proxy in the runner test
  seam (`FrameFaults`) exercised by `agent-fleet-tests`: a duplicated
  assignment executes once (runner-side seen-job guard), a dropped assignment
  leaves the job `Dispatched` with no blind re-dispatch and is reconciled
  `UnknownOutcome`, a duplicated result leaves the lifecycle in `Verifying`,
  a heartbeat ack reordered before an assignment is still processed, and a
  lost result acknowledgement does not duplicate execution, the attempt record,
  or the accepted result on reconnect. Revoking a client certificate during an
  open session rejects new connections but preserves the already-accepted
  result.
- Remaining: sustained high-rate load on production hardware; a bounded 60-job
  in-process soak over three agents is implemented. Property-based
  journal/control-plane state-machine tests are implemented.

## Batch 9 — Operator frontend and Java read APIs (§9)

**State:** [~] implemented.

- Implemented: allowlisted single-page console with jobs, approvals, audit,
  operations, service detail (health checks, instances, recent anomalies),
  investigation findings, incidents with timeline/evidence, and a bounded
  per-job lifecycle timeline, OIDC login, bounded sessions, and CSRF-aware
  mutations; tenant-scoped incident and investigation APIs; bounded service
  metadata reads. The facade proxies bounded read-only incident reads through
  `OPS_INCIDENT_URL` (optional `OPS_INCIDENT_TOKEN`) and now actually passes
  the configured AI investigation client into the HTTP boundary.
- Remaining: host/agent views, agent-side attempt/result views, and deployment
  of the console beyond loopback.

## Batch 10 — Acceptance, docs, validation (§12)

**State:** [~] implemented.

- Implemented: `docs/ACCEPTANCE.md` records executed suites, live dependency
  runs, the single-VPS split, and two process-level fixtures (incident → AI →
  authorized job, and live AI → MCP control-plane evidence); service acceptance
  fixture; staged validation;
  `docs/COMPLETION.md` reports this build's increments, tests, resource
  measurement, and remaining gaps; `README.md` is a verified architecture guide
  (the previous long-form README is preserved as `docs/legacy-readme.md`).
- Remaining: the discovery → anomaly → remote diagnostics portion of the
  combined acceptance scenario, combined memory/CPU measurement of the minimal
  stack, and external validation listed in Part 3.

---

# Part 3 — External-only or explicitly unverifiable here

```text
[!] Genuine host-root privilege separation on a production host (verified on a
    KVM guest; production installation remains)
[!] Production HSM/TPM key custody (no SoftHSM/token; PKCS#11 provider tested with mock)
[!] Public CA / real ACME or EST endpoint and OCSP responder
[!] Hosted LLM/embedding quality (stub + mock only; no credentials)
[!] Real Langfuse/OTel collector deployment (local stubs + optional Compose profile)
[!] Production multi-host deployment (two KVM guests and a real network
    partition were validated; per-process network attribution remains)
[!] Production identity provider (local issuer/JWKS only)
[!] Individual runtime verification of every systemd sandbox setting (the full
    hardened unit ran successfully on the KVM guest, but settings were not
    tested one by one)
```

Everything else above is locally implementable and must be implemented, not left
as a TODO.

# Part 4 — Completion standard

For each batch the build report must state:

1. what existed before;
2. what was implemented or improved;
3. files/modules changed;
4. tests executed with actual counts/results;
5. security and failure-mode tests;
6. runtime/resource measurements where relevant;
7. what works locally;
8. what still needs external infrastructure;
9. what remains unimplemented and why.

Never call a mock production-ready. Never call a sandbox test host-root
isolation. Never call file-backed keys HSM-backed. Never call the local fleet
harness multi-VPS validation. Never claim hosted model quality from stubs.
