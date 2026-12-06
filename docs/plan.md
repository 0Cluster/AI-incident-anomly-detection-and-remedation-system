# Platform Completion Plan

**Purpose:** single tracking document for the master specification and the
follow-on "complete all remaining work" mission. Update status marks after each
increment instead of asking for a status report.

**Repository:** `/home/cluster/Documents/project/capstone`
**HEAD at audit:** `6cf2a57 feat(services): bounded service discovery, monitoring, and MCP evidence`
**HEAD at this update:** `725077e feat(observability): approval latency and grant-verification failure metrics`
**Last updated:** 2026-12-07
**Mode note:** this file lives in `/home/cluster/.opencode/plan` because Plan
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

## Verified baseline (2026-12-06, this build)

```text
Rust    cargo fmt --check + clippy -D warnings PASS   346 tests, 0 failed
Java    mvn test                                      271 tests, 0 failures, 0 errors (25 opt-in skipped)
Python  ruff check + mypy PASS                        179 passed, 5 skipped (no Qdrant/Redis/live provider)
MySQL   V4 JDBC integration (real 8.0.40 container)   2 tests passed
Sandbox unprivileged ops-helper sandbox-check         Landlock ABI 10, seccomp, caps dropped
VPS     single KVM guest, split topology              job dispatched and recorded Succeeded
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
| 2 Certificate lifecycle | [~] local | client CRL cache, renewal scheduler, ACME and EST clients, `GetRevocationList` RPC, HTTPS CRL fetcher, CRL-enforcing rustls verifier, and a bounded CRL distribution endpoint; a live CA/EST server, OCSP, and live certificate installation remain |
| 3 Service data plane | [~] local | full Rust data plane, bounded Prometheus exposition, MySQL V4 metadata, metadata REST routes and retention, Rust MCP stdio bridge, Python AI bridge, and a live two-service acceptance fixture (container + user unit: discovery, metrics, health transitions, restart detection); incident/AI/diagnostic steps remain fixture-backed |
| 4 Flink job | [x] local | `ServiceAnomalyJob` + Kafka source/sink schemas + keyed state/cooldown + detector-state refactor; incident consumer and runtime rule table remain |
| 5 OTel/Langfuse | [x] local | Python OTLP/HTTP + Langfuse adapters; Java OTLP exporter + traceparent; Rust OTLP exporter + W3C context; bounded Prometheus/OTel/Grafana Compose profiles (YAML-validated, not run here) |
| 6 OIDC/JWT | [~] local | Rust `agent-authn` + `OidcAuth`; Java `OidcAuthenticator`; browser login with PKCE, bounded sessions, and CSRF; a production IdP and refresh/revocation remain |
| 7 Real helper | [~] local | `ops-helper` binary with peer UID check, grant verification, bounded `/proc` backend, hash-chained audit, and a real Landlock+seccomp+capability-drop sandbox verified unprivileged (ABI 10); host-root installation and root-level verification remain |
| 8 Fleet harness | [x] local | `agent-fleet-tests`: 3 in-process agents with separate identities/enrollments/channels, denied-enrollment isolation, aborted-agent unknown-outcome reconciliation, no blind retry; frame-level fault proxy and control-plane restart remain |
| 9 Frontend | [~] local | allowlisted console with jobs/approvals/audit/operations plus OIDC login, bounded sessions, and CSRF-aware mutations; richer read APIs remain |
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
- [ ] `events.normalized.v1`, `incidents.updated.v1`, `jobs.completed.v1`
- [ ] HTTP 202 durability guarantee beyond queue admission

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
      a recorded-metrics deterministic replay fixture; incident creation,
      correlation/trend/seasonality, and a runtime rule table remain
- [ ] Runtime-configurable rules with a durable rule table
- [x] Dedup scope documented (`docs/detection-dedup.md`) with a labelled
      evaluation dataset and a regression test reporting precision/recall
- [ ] High-cardinality label policy and retention (dedup scope is documented;
      tenant/host are absent from the identity by contract)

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
- [ ] LangGraph orchestration (hand-written state machine today)
- [x] Persistent investigation state: bounded hash-chained JSONL store with
      idempotent replay by request fingerprint, tenant isolation, and read
      endpoints under /v1/operations/investigations
- [x] Java-to-AI investigation boundary: a bounded injectable HTTP client
      forwards incident evidence to the AI service with timeouts, redaction,
      and normalized errors; the operations facade exposes
      POST /api/v1/investigations when OPS_AI_INVESTIGATION_URL is configured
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
      propagation in the operations facade; OpenTelemetry SDK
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
- [x] Health checks: TCP, plain HTTP, verified HTTPS, DNS with thresholds and
      periodic reporting into the control plane. Database/app probes remain
- [x] Privileged helper binary (`ops-helper`) with peer-UID check, grant
      verification, bounded read-only `/proc` backend, hash-chained audit, and
      Landlock/seccomp/capability-drop sandbox (verified unprivileged); host-root
      installation remains external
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
      bounded HTTP CRL distribution endpoint; OCSP remains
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
- [~] OIDC/JWT bearer verification in the Rust control API (`agent-authn`) and
      Java operations facade: RS256/ES256, bounded JWKS cache with
      TTL/rotation/stale-while-error, issuer/audience/exp/nbf validation;
      browser sessions with PKCE and CSRF are implemented, while a reusable
      local issuer fixture and a production identity provider remain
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
      `services.metrics`, `services.health`, `services.anomalies`
- [x] `services.check_health`: bounded freshness-aware read of stored health
      evidence (never a network probe); `services.logs` and `services.traces`
      remain unimplemented because the control plane has no log/trace store
- [x] Host inspection tools (`hosts.list`, `hosts.get`) backed by
      `control.v1 ListHosts`/`GetHost`; deeper host inspection remains
- [ ] Full MCP framing/resources/prompts; deployed MCP service
- [ ] Calling-service authentication beyond the tenant bearer token
- [x] Audit sink for tool invocation metadata: hash-chained JSONL with
      bounded records (tool, tenant, duration, outcome, result code only);
      a sink failure fails the tool call

## J. Job lifecycle and reliability

- [x] Durable intent, authorization, dispatch, terminal result, reconciliation
- [x] `UNKNOWN_OUTCOME`, no automatic retry of uncertain sends
- [x] Idempotent intent digest and tenant-scoped ordering
- [x] Transactional MySQL outbox + Kafka relay + bounded consumer/DLQ
- [~] State set is CREATED/DISPATCHED/SUCCEEDED/FAILED/CANCELLED/UNKNOWN_OUTCOME
- [ ] Full state machine (POLICY_EVALUATION … EXPIRED)
- [ ] Job attempts, result hashes, explicit agent acknowledgements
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
- [~] Real helper implemented and sandbox-tested unprivileged; host-root
      privilege separation is not verified in this environment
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

- [x] Unit/integration tests (Rust 346, Java 271, Python 179)
- [x] Loopback mTLS, Unix socket, MySQL, Kafka integration tests
- [x] Replay/tamper/tenant/revocation/approval/prompt-injection cases
- [x] Idle and one-shot resource measurements
- [~] In-process fleet/fault harness (3 agents, denied enrollment, aborted
      agent, unknown-outcome reconciliation, no blind retry); frame-level fault
      proxy, network partition, control-plane restart, soak, and load remain
- [~] Split agent/control-plane topology verified on a single KVM/VPS guest
      (agent on the guest, control plane on the host; job dispatched and
      recorded `Succeeded`). Multi-VPS/network-partition validation is not
      possible in this environment, and per-process network measurement remains
- [ ] Property-based tests for protocol/journal state machines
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
- [x] **D. Health:** TCP, HTTP, HTTPS, DNS, timeout/interval, failure/recovery
      thresholds, and periodic reporting; DB/app probes remain
- [~] **E. Flink engine:** EWMA + median/MAD detector plus a keyed Flink job
      and Kafka anomaly sink; baseline/trend/seasonality/correlation, durable
      incident wiring, and runtime rules remain
- [ ] **F. Time-series storage:** no backend or abstraction
- [~] **G. AI:** untrusted `ServiceEvidencePort` + fixture endpoint; no live
      MCP/control-API client, no logs/traces/deployments/dependencies
- [x] **H. MCP:** list/get/inspect/metrics/health/anomalies
- [~] **I. Inventory model:** Rust control-store records plus bounded
      metrics/health/metadata; no MySQL tables yet
- [ ] **J. Acceptance:** two services discovered → anomaly → incident → AI →
      remote diagnostics → evidence-backed root cause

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

**New crate:** `remote-agent/crates/agent-keycustody`

- `KeyCustody` trait: `generate`, `load`, `public_key`, `sign`, `verify`,
  `rotate`, `revoke`, `versions`, `key_id`.
- `FileKeyCustody`:
  - directory `0700`, files `0600`, `O_NOFOLLOW` where available;
  - atomic generation: temp file + `fsync` + `rename` + directory `fsync`;
  - advisory lock (`flock`) around rotation and concurrent writes;
  - JSON metadata with key id, algorithm, version, created/rotated timestamps,
    revocation, public key; private key never serialized into logs/errors;
  - corruption, truncation, wrong permissions, interrupted write, and replaced
    key-file handling with typed errors.
- `Pkcs11KeyCustody` behind an optional feature using an established crate
  (`cryptoki`/`pkcs11`); include an in-memory mock token for tests. Config can
  select a real module/PIN without redesigning signing. Never describe the file
  provider as HSM-backed.
- Wire `agent-pki` CA key loading and `agent-authorization` grant signing through
  `KeyCustody`, preserving existing PEM inputs.
- Tests: atomicity, permissions, corruption, rotation/revocation, concurrent
  sign, redaction, mock PKCS#11 sign/verify, provider selection errors.
- Docs: provider config, threat model note, HSM caveat.

## Batch 2 — Certificate lifecycle and revocation (§4)

- ACME client (RFC 8555): directory, nonce, account (ES256 JWS), order,
  authorization (HTTP-01 as primary), finalize, certificate download, retry and
  rate-limit handling. Test against a local stub ACME server.
- EST client (RFC 7030): `/cacerts`, `/simpleenroll`, `/simplereenroll` over
  TLS with a local stub CA.
- Renewal scheduler in the agent: configurable threshold + jitter; renew before
  expiry; reload certificate without dropping healthy sessions (next reconnect
  uses the new identity; keep resume token bound to agent, not certificate).
- CRL: `control.v1` `GetRevocationList` + HTTP distribution endpoint; client
  cache with TTL, signature verification against the pinned CA, and a
  configurable `revocation_fail_closed` policy. Server re-checks revocation on
  session Open and before sensitive grants.
- OCSP: client-side provider interface + local stub responder; document that a
  real responder is external.
- Tests: renewal before expiry, revoked-at-Open, CRL refresh/expiry, stale CRL
  fail-closed, ACME/EST stub success and failure, interrupted renewal.
- Explicit documentation: local CA/stub evidence is not a production PKI.

## Batch 3 — Service observability data plane (§1, §O)

### 3a. Discovery and monitoring (`agent-services`)

- systemd via D-Bus (`zbus`): bounded unit iteration, `ActiveState`, `MainPID`,
  `NRestarts`, `ExecMainStartTimestamp`; graceful fallback when no bus.
- Container discovery through the Docker/Podman Unix socket API (bounded
  `/containers/json` + inspect); map container PIDs to existing cgroup grouping.
- Listening ports from `/proc/net/{tcp,tcp6,udp,udp6}` and socket-inode → PID.
- cgroup v1 and v2 limits/throttling; PSI from `/proc/pressure/*`; VSZ; disk I/O
  from `/proc/<pid>/io`.
- Manual logical registration file (versioned JSON): explicit service/instance
  overrides merged with discovered data, bounded and validated.
- `ServiceMonitor`: configurable interval + jitter, bounded concurrency, health
  checks, change events, graceful shutdown.

### 3b. Contracts and transport

- `ServiceMetricsReport`, `ServiceHealthReport`, `ServiceDiscoveryEvent`
  messages in `agent.v1`, each bounded and validated.
- Runner/transport emits periodic reports, not just one inventory snapshot.
- Control store: bounded per-instance metric/health ring buffers, current state,
  and discovery events; durable JSONL snapshot remains compatible.
- Refuse unsupported modes explicitly.

### 3c. MySQL metadata (V4)

- `managed_services`, `service_instances`, `service_discovery_events`,
  `service_health_checks`, `service_anomaly_events`, `detection_rules`,
  `service_detector_configs`.
- Latest-state + bounded history; **no high-frequency raw sample rows**.
- JDBC repository methods and tenant-scoped queries; retention job with bounds.

### 3d. Metrics backend abstraction

- `ServiceMetricsSink` interface: bounded in-memory window + Prometheus text
  exposition endpoint; optional remote-write/VictoriaMetrics adapter.
- Compose profile `observability-metrics` with Prometheus or VictoriaMetrics,
  optional, resource-capped.
- No MySQL samples. Document retention and cardinality limits.

### 3e. MCP and AI

- MCP tools: `services.metrics`, `services.health`, `services.anomalies`,
  `services.check_health`, `services.logs` (bounded journal excerpt),
  `services.traces` (trace store query, empty when unavailable).
- AI `ServiceEvidencePort` implemented over the real MCP client; preserve
  `TOOL_OUTPUT`/untrusted classification, instruction filtering, redaction.
- Tests: tool bounds, tenant isolation, redaction, untrusted evidence.

### 3f. Acceptance fixture

- Two example services: one rootless Podman container, one user/systemd unit.
- Discovery, mapping, metrics, health transitions, restart detection, anomaly
  injection, incident, AI investigation, remote diagnostics, root cause.
- Reproducible script and bounded runtime (< 5 min on the local host).

## Batch 4 — Flink anomaly job and incident integration (§1 E, §O E)

- `ServiceAnomalyJob`: Kafka `services.metrics.v1` source → keyBy
  tenant/host/service/instance/metric → `KeyedProcessFunction` with
  `ServiceAnomalyDetector` (state TTL, bounded series) → `services.anomalies.v1`.
- Detector additions: baseline/trend (slope/Mann-Kendall), change detection,
  cross-metric correlation (CPU+RSS+restarts+latency), optional hour-of-week
  seasonality, per-series isolation.
- Versioned anomaly event schema: tenant, host, service, instance, metric,
  observed, baseline, score, severity, method, window, detector version,
  evidence, trace/correlation IDs.
- Dedup and cooldown scope per service/instance/metric; bounded cardinality.
- Incident creation path with evidence references; idempotent by anomaly id.
- Runtime rule/config table; safe reload; defaults when absent.
- Tests: Flink mini-cluster job, serialization round-trip, dedup, correlation,
  isolation, late events, restart-from-checkpoint, bounded state.

## Batch 5 — OTel and Langfuse exporters (§6)

- Python: `opentelemetry-sdk` + OTLP/HTTP exporter; resource attributes
  (`service.name`, version, tenant, deployment); bounded batch processor;
  graceful flush on shutdown.
- Langfuse: batch ingestion client for `/api/public/ingestion` with correct
  trace/span/event payloads, base64 ids, retry/backoff, bounded queue,
  per-export timeouts, redaction, failure isolation.
- Java: OTel SDK + OTLP exporter and instrumentation for HTTP, JDBC, Kafka;
  W3C `traceparent` extraction/propagation.
- Rust: OTLP/HTTP exporter and `traceparent` propagation through agent
  messages, grants, and audit records.
- Cross-plane correlation: incident id, job id, tool invocation id, trace id.
- Compose profile `observability`: OTel collector + optional Langfuse,
  resource-bounded and not required by default.
- Tests: local OTLP stub, local Langfuse stub, partial failure, full queue,
  unavailable exporter, shutdown flush, redaction. Audit events must not be
  silently dropped: fall back to the durable local sink.

## Batch 6 — OIDC/JWT authenticator (§8)

- Rust `Authenticator` trait; `OidcVerifier` using an established JWT/JWK crate.
- Issuer/audience/exp/nbf validation, configurable leeway, algorithm allowlist
  (RS256/ES256), JWKS fetch + TTL cache + `kid` rotation, stale-while-error and
  fail-closed mode.
- Principal/tenant/roles/scopes mapping; authn/authz audit events.
- Preserve hashed bearer tokens as an alternative provider.
- Java operations API OIDC filter for operators (Nimbus JOSE + JWT), session
  handling, CSRF.
- Local test issuer + JWKS endpoint fixtures.
- Tests: malformed, expired, not-yet-valid, wrong signature, wrong issuer,
  wrong audience, `alg=none`, unknown `kid`, JWKS unavailable, scope denial.
- Document: local verifier ≠ production IdP.

## Batch 7 — Real privileged helper and sandbox (§2)

- New `remote-agent/apps/ops-helper` binary (root, socket-activated or explicit
  bind), using `agent-helper` protocol.
- Peer authentication: `SO_PEERCRED` UID/GID/PID, expected agent UID, socket
  `0660` root:ops-helper.
- Independent grant verification (existing), exact operation/parameter binding,
  expiry/nonce/replay (existing), plus local allowlist with per-operation
  validators.
- Real backends for allowlisted read-only diagnostics and, if safe, a narrow
  service restart operation with unit-name validation; no arbitrary shell.
- Sandbox: seccomp BPF allowlist, Landlock filesystem rules (kernel permitting),
  capability drop to empty, `NoNewPrivileges`, `Protect*`, restricted
  `ReadWritePaths`, bounded timeouts/output, process-group cancellation.
- Durable audit with hash chaining.
- Tests: `unshare -Ur` user namespace and rootless Podman harness; wrong peer,
  bad/expired/replayed grant, parameter tamper, timeout, output bound, path
  traversal and argument-injection attempts, seccomp/Landlock denials.
- Explicit docs: user-namespace/rootless results are **not** host-root
  privilege-separation proof. Installation procedure requires operator action;
  no silent sudo, no host security changes.

## Batch 8 — Fleet and fault-injection harness (§7)

- New `remote-agent/crates/agent-fleet-tests` (or `tests/fleet`): one in-process
  control plane + N independent agent tasks with separate identities/journals.
- Fault proxy: drop/pause/reorder/duplicate frames, delayed responses, reconnect
  storms, control-plane and store restarts, agent crashes, revocation mid-run,
  job expiry, cancellation, lost result after execution, concurrent assignments,
  journal/disk write failures where reproducible.
- Assert: no blind retry of non-idempotent work; `unknown_outcome` distinct from
  success/failure; bounded queues; eventual reconciliation.
- Deterministic seeds, bounded runtime/memory for 8 GB; single-VPS split
  topology verified via `ops-control` (`docs/remote-agent-vps.md`). Multi-VPS
  validation is not claimed.

## Batch 9 — Operator frontend and Java read APIs (§9)

- Java-served static frontend (no separate build system): login, incidents,
  hosts/agents, services/health/anomalies, jobs/results, remediation proposals,
  approvals (approve/deny), playbooks/policies, audit.
- New Java read APIs backed by existing repositories: incidents list/detail,
  hosts/agents, services/anomalies proxied from the control API, audit events.
- AuthN/AuthZ: OIDC session (Batch 6) or hashed token fallback; approval actions
  require authorized role and preserve separation of duties.
- Browser security: CSP, `X-Content-Type-Options`, frame denial, referrer
  policy, output escaping, CSRF token.
- Tests: endpoint behavior, tenant isolation, approval authorization, CSRF,
  security headers, escaping.

## Batch 10 — Acceptance, docs, validation (§12)

- End-to-end acceptance script for the two-service scenario.
- Update `docs/ARCHITECTURE.md`, `docs/project-status.md`, `PROJECT_MODEL.md`,
  `README.md`, `remote-agent/README.md`, and mirror this plan to `docs/plan.md`.
- Full validation: `cargo fmt --check`, `cargo clippy -D warnings`,
  `cargo test --workspace`, `mvn test`, `ruff`/`mypy`/`pytest -m 'not integration'`;
  opt-in MySQL/Kafka/Qdrant/Flink checks where available.
- Commit per batch after validation; never push.

---

# Part 3 — External-only or explicitly unverifiable here

```text
[!] Genuine host-root privilege separation (requires root install on a real host)
[!] Production HSM/TPM key custody (no SoftHSM/token; PKCS#11 provider tested with mock)
[!] Public CA / real ACME or EST endpoint and OCSP responder
[!] Hosted LLM/embedding quality (stub + mock only; no credentials)
[!] Real Langfuse/OTel collector deployment (local stubs + optional Compose profile)
[!] Multi-VPS/network-partition validation (single-VPS split topology verified;
    a second node is unavailable)
[!] Production identity provider (local issuer/JWKS only)
[!] Host-level systemd sandbox verification (units can be syntax-checked only)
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
