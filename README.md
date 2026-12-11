# Unified AI Infrastructure Intelligence & Operations Platform

A platform that observes infrastructure and applications, detects operational
problems, investigates them with evidence-backed AI, and can carry out
approved, narrowly scoped remediation through secure remote agents.

> **Status baseline:** 11 December 2026, verified against this repository.
> Test counts come from the latest full local runs: Rust 419 passed (3
> ignored), Java 313 tests with 0 failures (26 opt-in skipped), Python 192
> passed with 5 skipped.
> The previous long-form README is preserved as
> [docs/legacy-readme.md](docs/legacy-readme.md); the current plan and status are
> [docs/plan.md](docs/plan.md) and [docs/project-status.md](docs/project-status.md).

## Key technical highlights

- **Four-plane trust model**: a data plane of bounded Rust collection and Kafka
  transport; a Python/Flink intelligence plane that detects and reasons but
  cannot authorize or execute; a Java/Rust control plane that owns policy and
  grants; and a Rust execution plane that performs approved work.
- **AI proposes, authority disposes**: the AI analyst sees only attributed,
  read-only MCP service evidence and typed proposals; policy, a distinct human
  approver, and an Ed25519-signed short-lived grant are required before any
  mutating operation.
- **Defense in depth on the host**: an unprivileged agent forwards the exact
  verified grant over a Unix socket to a separate root helper, which
  independently re-verifies it and enforces an exact unit allowlist under
  seccomp, Landlock, dropped capabilities and `no_new_privs`.
- **Explicit uncertainty**: post-execution verification is a first-class
  `verifying` state, and an agent disconnect after a possible execution yields
  `UNKNOWN_OUTCOME` with no blind retry - proven under a real KVM network
  partition and control-plane restart.
- **Durable, idempotent data paths**: MySQL transactional outbox to Kafka,
  idempotent anomaly-to-incident creation, bounded 202 durability semantics,
  hash-chained audit stores, and per-job attempt history with exact result
  hashes and acknowledgements.
- **Deterministic, bounded everything**: versioned contracts, allowlisted
  operations, explicit resource limits, and property-based state-machine tests
  with a recorded-metrics detector replay - no unbounded queues, prompts,
  payloads or retries.

---

## 1. The problem and the solution

When a service becomes slow or unavailable, an engineer usually moves between
metrics dashboards, logs, traces, deployment data, runbooks, SSH sessions,
database consoles and incident systems, manually connecting evidence, deciding
on a fix, getting approval, executing it and verifying recovery.

This platform connects those steps:

1. **Observe** service, host, application and infrastructure signals.
2. **Detect** abnormal behavior with deterministic stream processing.
3. **Manage** a durable incident with evidence and history.
4. **Investigate** with an AI analyst limited to attributed, read-only evidence.
5. **Propose** a typed operation with exact parameters and scope.
6. **Authorize** through policy and, when required, a distinct human approver.
7. **Execute** only through a signed, short-lived grant delivered to a remote
   agent, with a separate restricted helper performing the operation.
8. **Verify** the real service state and update the incident.

The AI reasons and recommends; it cannot approve or execute its own proposal.

**60-second version:** Rust agents on managed Linux hosts collect bounded
telemetry. Kafka and Flink process streams and detect anomalies. Java services
own incidents, policy decisions, approvals and durable metadata; the Rust
control plane independently re-applies policy and signs the execution grant. A
Python AI analyst investigates with RAG and read-only MCP evidence tools. After
policy/approval, an unprivileged Rust agent receives the exact signed grant over
mTLS and forwards it to a separate privileged helper that independently verifies
it before performing an allowlisted operation. The platform then verifies the
outcome.

---

## 2. Repository map (verified)

```text
capstone/
├── compose.yaml                 # bounded profiles: ai, db, kafka, flink,
│                                #   lake, trino, observability{,-metrics}
├── pom.xml                      # Java multi-module build
├── services/
│   ├── ingestion-service/       # Java: HTTP admission, MySQL, Redis, Kafka, anomaly->incident
│   ├── detection-engine/        # Java/Flink: event detection + service anomaly job
│   ├── operations-service/      # Java: incidents, approvals, OIDC, outbox, metadata, web console
│   └── ai-analyst/              # Python FastAPI: gateway, RAG, workflow, MCP bridge
├── remote-agent/
│   ├── apps/
│   │   ├── node-agent/          # unprivileged host agent
│   │   ├── ops-control/         # control-plane server + CLI
│   │   ├── ops-helper/          # narrow privileged helper
│   │   ├── ops-mcp/             # allowlisted MCP stdio gateway
│   │   └── ops-console/         # operator CLI over the control API
│   └── crates/                  # 31 libraries: protocol, transport, control, gate,
│                                #   authorization, session, journal, services, ...
├── docs/                        # architecture, plan, status, acceptance, completion
├── scripts/                     # acceptance and verification helpers
└── deploy/, tools/              # deployment assets and utilities
```

---

## 3. Architecture: four planes

These are responsibility and trust boundaries; they do not require four
clusters.

| Plane | Question | Responsibility | Main technologies |
|---|---|---|---|
| **Data** | What is happening? | Collect, validate, transport, retain signals | Rust, Java, Kafka, Flink, MySQL, Iceberg/Trino |
| **Intelligence** | What does the evidence suggest? | Detect, retrieve, investigate | Flink detection, Python, Qdrant, LLM gateway, MCP |
| **Control** | Who may do what? | Identity, inventory, incidents, policy, approvals, grants, job lifecycle | Java services, Rust control, MySQL, Redis, OIDC, PKI |
| **Execution** | How is approved work performed safely? | Dispatch, execute, verify bounded operations | Rust agent, restricted helper, gRPC/mTLS |

```mermaid
flowchart TB
  OP[Operator] --> UI[Operator Console]

  subgraph DP[DATA PLANE]
    APP[Services / containers / host]
    AG[Unprivileged Rust agent]
    ING[Java ingestion API]
    K[(Kafka)]
    FL[Flink 2.0 detection]
    LAKE[(Iceberg + object storage)]
    APP --> AG
    AG -->|telemetry / health| K
    ING -->|raw events + outbox| K
    K --> FL
    FL -->|anomalies| K
    FL --> LAKE
  end

  subgraph CP[CONTROL PLANE]
    JAVA[Java incident/platform APIs]
    RCP[Rust agent control / jobs]
    DB[(MySQL)]
    JOURNAL[(Rust JSONL journal)]
    REDIS[(Redis)]
    POLICY[Policy + approval + grants]
    JAVA <--> DB
    RCP <--> JOURNAL
    JAVA <--> REDIS
    POLICY --> RCP
  end

  subgraph IP[INTELLIGENCE PLANE]
    AI[Python AI analyst]
    MCP[Read-only MCP tools]
    Q[(Qdrant)]
    LLM[LLM gateway]
    AI <--> MCP
    AI <--> Q
    AI <--> LLM
  end

  subgraph EP[EXECUTION PLANE]
    AGENT[Unprivileged Rust agent]
    HELPER[Restricted privileged helper]
    HOST[Managed systemd / containers]
    AGENT <--> HELPER
    HELPER --> HOST
  end

  UI <--> JAVA
  K -->|anomaly consumer| JAVA
  JAVA <--> AI
  MCP <--> RCP
  JAVA <--> POLICY
  RCP <-->|mTLS gRPC| AGENT
```

The diagram shows the intended integrated architecture. Section 9 lists which
links are implemented and which are still integration work.

---

## 4. Planes in detail

### 4.1 Data plane

**Rust collection agent** (`remote-agent/apps/node-agent`, `agent-services`):
runs unprivileged; discovers processes from `/proc`, groups by cgroup
unit/container, enumerates systemd units, discovers Docker/Podman containers over
their Unix sockets, attributes listening ports, samples CPU/RSS/VSZ/threads/FDs/
uptime/restarts/disk I/O, cgroup v2 limits/throttling, and PSI pressure. Health
checks cover TCP, HTTP, HTTPS, DNS, **MySQL handshake greeting** and **Redis
PING**. Collection intervals, payload sizes and timeouts are bounded. Network
byte counters and systemd D-Bus properties remain open.

**Java ingestion** (`services/ingestion-service`): bounded HTTP `/events`,
validation (400/413/415/422/429/503), bounded admission queue, MySQL
persistence with idempotent `event_id`, Redis sliding-window limits, idempotent
Kafka publication, and a bounded consumer with explicit offsets, retry and DLQ
handoff. The **202 contract is explicit**: with persistence configured the event
is written to MySQL before 202; if that write fails the API returns 503
`urn:problem:ingestion:durability-unavailable` with `Retry-After: 1`. Without a
durable store, 202 is queue admission only and is documented as such.

**Kafka + Flink** (`services/detection-engine`): KRaft transport, event-time
Flink 2.0 jobs with keyed state, deterministic rules (error thresholds, EWMA +
median/MAD service anomaly detection with TTL and cooldown), an anomalies sink
`services.anomalies.v1`, and Iceberg/Trino analytical history. The **Java
anomaly consumer** in the ingestion service validates anomalies, derives a
deterministic incident id, creates incidents idempotently in MySQL, publishes
`incidents.updated.v1`, and uses bounded retry plus DLQ with explicit commits.

**Storage roles:** MySQL for transactional metadata (not raw high-frequency
metrics); Kafka for asynchronous transport and replay within retention;
Iceberg/object storage/Trino for analytical history; Redis for transient rate
limits and quotas. The Rust control journal is the durable source for agent
service metrics and the bounded log window, and it supports tenant-scoped
metric range queries through `control.v1 QueryServiceMetrics` and the
`services.metrics` MCP tool. The agent tails operator-configured log files,
redacts and bounds each line, and the control plane retains a bounded newest
window per service behind
`control.v1 QueryServiceLogs` and the `services.logs` MCP tool. A dedicated
time-series store with downsampling/retention, longer log retention/indexing,
and trace storage are still missing.

### 4.2 Intelligence plane

**Python AI analyst** (`services/ai-analyst`): FastAPI, provider-independent
LLM gateway with OpenAI-compatible presets, bounded retries/timeouts/backoff,
circuit breaking and fallback, per-tenant token budgets, structured-output
validation, a bounded ReAct runtime, a typed investigation state machine,
hypotheses with supporting/contradicting evidence and uncertainty,
prompt-injection filtering, and hash-chained JSONL investigation state with
idempotent replay.

**RAG/Qdrant:** tenant-filtered retrieval with dense and lexical paths and
fusion; provenance-bearing documents. The deterministic hash-embedding adapter
is a test fixture, not semantic understanding. Hosted embeddings and a live
model need credentials and an evaluation set.

**MCP boundary** (`agent-mcp`, `ops-mcp`): an allowlisted JSON-RPC gateway over
the control API. The AI analyst is restricted to the read-only service, metric,
health, anomaly, bounded log and host evidence tools; the same gateway also
defines explicit control-plane job operations, but those are not exposed by the
narrow `ops-control serve` API subset. It is not a shell: no arbitrary
commands, SQL, file access, signing, approval minting or privileged execution.
`services.logs` reads only the bounded, redacted tails the agent already
reported; `services.traces` still lacks a backing store.

**LangGraph is not required.** The handwritten bounded state machine is an
intentional decision.

### 4.3 Control plane

**Java services** (`operations-service`): typed incident lifecycle, tenant-scoped
public API (`/api/v1/incidents`), optimistic concurrency, audit, approvals with
exact digests and separation of duties, a transactional outbox to Kafka, OIDC
verification, service metadata APIs, and durable AI investigation records
(V6 `ai_investigations`).

**Rust control** (`ops-control`, `agent-control`, `agent-control-plane`):
enrollment and sessions, mTLS transport, durable job intent/authorization/
dispatch/verification/reconciliation, ownership leases with epoch fencing,
and read-only diagnostics for MCP. `ops-control serve` exposes the narrow
control API subset used by MCP (services, hosts, metrics, logs, lease, verify and
CRL); job intake is through the `ops-control queue` CLI or the opt-in Kafka
consumer, and dispatch runs in the server loop. The full mutating control API
exists as a library (`agent-control-api`) and is exercised in-process. Some
authoritative state is still JSONL; the MySQL migration is incomplete.

**Policy, approval and grants** (`agent-authorization`, `agent-gate`): a
remediation is a typed operation, never free-form. Grants bind tenant, host,
environment, agent, job, operation, version, canonical parameter hash, playbook
version, expiry and nonce. A changed parameter or target invalidates the grant,
and the helper independently re-verifies it.

### 4.4 Execution plane

**Unprivileged agent**: outbound mTLS bidirectional gRPC with versioned
Protobuf, enrollment, heartbeat, durable journal, reconnect, bounded diagnostics,
explicit unknown-outcome handling, and **forwarding of `service.restart` to the
helper** - it never executes mutating operations itself. Bounded job arguments
now travel end to end from the control store through dispatch to the agent gate.

**Restricted privileged helper** (`ops-helper`, `agent-helper`): a separate
narrow process, never a root agent or generic command runner. It checks the Unix
peer UID, independently verifies the grant and parameter hash, and enforces an
exact unit allowlist fixed at startup. It implements **one mutating operation,
`service.restart`**: direct `systemctl` execution (no shell), bounded timeout,
timeout = unknown outcome, and post-execution `is-active` verification. Defense
in depth includes dropped capabilities, `no_new_privs`, Landlock (no writes, TCP
denied, execute only the fixed binary and its ELF interpreter), seccomp, and
systemd unit hardening.

**Verification matters:** an exit code is not proof of recovery. A successful
agent result moves the job to `verifying`; explicit verification with an
evidence reference resolves it to `Succeeded`/`Failed`. A disconnect after a
possible execution yields `UNKNOWN_OUTCOME`, and non-idempotent work is never
blindly retried.

---

## 5. Core workflows

### 5.1 Detection to incident

```mermaid
sequenceDiagram
  participant S as Service
  participant A as Rust agent
  participant C as Rust control plane
  participant K as Kafka
  participant F as Flink
  participant J as Java ingestion
  participant DB as MySQL

  S->>A: process / cgroup / health signals
  A->>C: bounded telemetry over mTLS
  C->>K: services.metrics.v1 (bounded projection)
  F->>F: keyed state + deterministic detection
  F->>K: services.anomalies.v1
  K->>J: anomaly consumer (implemented)
  J->>DB: idempotent incident upsert + audit
  J->>K: incidents.updated.v1
```

The agent reports service metrics over mTLS gRPC; the Rust control plane keeps
them authoritative and projects bounded flat samples to `services.metrics.v1`
when a broker is configured. Flink loads detector rules from the durable MySQL
rule table at job start. Metric history is also queryable from the durable agent
control journal over a bounded time range. Remaining in this chain: cross-metric
correlation, trend/seasonality, downsampling/retention, and a dedicated
time-series store.

### 5.2 AI investigation

```mermaid
sequenceDiagram
  participant O as Operator
  participant J as Java incident API
  participant AI as Python analyst
  participant M as MCP tools
  participant Q as Qdrant
  participant L as LLM gateway

  O->>J: start investigation
  J->>AI: authenticated context + W3C trace
  AI->>M: read service/host/metric/health/log evidence
  M-->>AI: bounded, redacted, untrusted evidence
  AI->>Q: tenant-filtered retrieval
  AI->>L: bounded structured request
  L-->>AI: hypotheses + evidence + uncertainty
  AI-->>J: validated investigation result
  J-->>O: findings and next steps
```

Both process-level fixtures now exercise this path with real services:
`scripts/incident-ai-acceptance.py` covers Java incident → facade → AI →
persisted findings → operator approval → real Rust agent/helper execution →
explicit verification → incident resolution, and
`scripts/live-mcp-evidence-acceptance.py` points the AI analyst at the real
`ops-mcp` gateway, which reads service, host, metric, anomaly and bounded log
evidence from a live Rust control plane over the loopback control API. The
closed-loop fixture queues the approved job identity into the execution plane
through the existing `ops-control queue` CLI.

The production handoff is now implemented as an opt-in path: when the Java
outbox relay publishes an enriched `job.authorized` event to
`jobs.requested.v1`, `ops-control serve` consumes it, re-validates the tenant,
operation and exact arguments, re-hashes them, applies local policy and signs
its own grant before the normal dispatch loop sends it. The consumer is enabled
with `KAFKA_BOOTSTRAP_SERVERS` and `JOBS_REQUESTED_ENABLED=1`; the relay is
enabled with `OPS_OUTBOX_ENABLED=1` and `OPS_KAFKA_BOOTSTRAP`. The fixture keeps
the CLI seam so the full loop remains runnable without a broker.

### 5.3 Proposal to verified remediation

```mermaid
sequenceDiagram
  participant AI as AI analyst
  participant O as Operator
  participant CP as Control plane
  participant P as Policy/approval
  participant A as Remote agent
  participant H as Helper
  participant S as Target service

  AI-->>O: typed proposal
  O->>CP: request operation
  CP->>P: evaluate policy/risk
  P-->>O: deny / allow / approval required
  O->>P: human approval when required
  P->>CP: exact signed grant
  CP->>A: dispatch over mTLS
  A->>H: typed helper request
  H->>H: verify peer + grant + allowlist
  H->>S: restart allowlisted unit
  S-->>H: result
  H-->>A: bounded result + audit
  A-->>CP: result
  CP->>A: verification
  A->>S: check real state
  A-->>CP: verification evidence
  CP-->>O: succeeded / failed / unknown
```

This path was verified end to end on a KVM guest for `service.restart` (see
Section 10), and `scripts/incident-ai-acceptance.py` now runs the local version
as one reproducible scenario: operator-approved job → real unprivileged agent
and helper → hash-chained helper audit → explicit post-execution verification →
`RESOLVED` incident with that verification as evidence. The helper executes a
compiled fake `systemctl` in the fixture; the real systemctl path is covered by
the helper tests and the KVM run.

---

## 6. Security model

| Identity | Meaning | Role |
|---|---|---|
| Human operator | Console user | OIDC session, roles/scopes |
| Platform service | Java/Rust/Python service | Shared service credential, least privilege; per-service identity remains work |
| Remote agent | Enrolled host agent | Per-agent certificate + mTLS |
| Helper peer | Local process | Unix peer credentials + grant |
| LLM provider | External endpoint | Outbound credential held by AI |

- AI cannot approve its own proposal, sign grants, or hold helper keys.
- Tool output and retrieved documents are untrusted input.
- Tenant identity must come from authenticated server-side context, never a
  model argument. The Java facade's `X-Tenant-Id` fallback is for local
  no-auth development only. Calling-service auth and signed tenant delegation
  for MCP remain work.
- The helper re-verifies the grant independently; systemd/Landlock/seccomp are
  defense in depth, not the authorization decision.
- Audit records are hash-chained in the helper, control store and investigation
  stores; the MCP gateway provides an optional hash-chained audit sink that the
  `ops-mcp` binary does not yet wire. Local chaining detects edits but is not
  protection against rewriting the whole chain; external anchoring is
  production hardening.

OIDC verification exists in both Rust (`agent-authn`) and Java
(`OidcAuthenticator`): RS256/ES256 only, bounded JWKS cache with TTL/rotation,
fail-closed or explicit stale-while-error, issuer/audience/exp/nbf validation.
Both are exercised against an in-process loopback JWKS issuer that rotates keys
and withholds an old one; principals expose exact fail-closed role checks.

---

## 7. Storage, consistency and delivery semantics

| Information | Authoritative store | Caveat |
|---|---|---|
| Incidents, approvals, audit, outbox | Java + MySQL | Richer host/service/deployment associations remain |
| Event idempotency | MySQL `events.event_id` | 202 durability now explicit (Section 4.1) |
| Service inventory/anomaly metadata | MySQL V4 + JDBC | Integration-tested against MySQL 8.0.40 |
| Agent/job control state | Rust control store | Partly JSONL; full MySQL migration incomplete |
| Investigation workflow | Python hash-chained JSONL | Backup/recovery ownership needs treatment |
| Embeddings | Qdrant | Source documents must stay attributable |
| High-frequency metrics | Agent control journal + Prometheus exposition | Bounded range query exists; no dedicated time-series store, downsampling or retention policy |
| Logs/traces | Rust control journal (bounded newest window) | No log retention/indexing; traces have no backing store |
| Audit | Append-only hash-chained files | Not externally anchored |

Do **not** claim global exactly-once. Guarantees are per boundary: Kafka
producer acknowledgement and consumer offsets, Flink checkpoints, MySQL
transaction + outbox, idempotent consumers, and the agent journal with
unknown-outcome reconciliation. Kafka idempotence is not business exactly-once.
Epoch fencing is not leader election.

---

## 8. Observability

The platform observes itself: ingestion accepted/rejected, queue depth, outbox
and consumer lag; Flink delay/late events/checkpoints/anomalies; incident
dedup and lifecycle latency; AI duration, model latency/failure, tokens and
cost; MCP tool latency/denials when the gateway recorder is attached; agent
heartbeat age, reconnects and pending jobs; grant failures, approval latency,
lease expiry and unknown outcomes; helper denials,
sandbox failures, durations and verification results.

OTLP/HTTP exporters exist in Rust, Java and Python; Python also has a Langfuse
adapter, but exporter code is not full OpenTelemetry SDK instrumentation.
Cross-plane trace correlation and deployed collector/storage paths remain
incomplete.
`compose.yaml` has bounded `observability` and `observability-metrics`
profiles; they are YAML-validated, not run in this environment.

Shared correlation fields where applicable: `tenant_id`, `host_id`,
`agent_id`, `service_id`, `incident_id`, `anomaly_id`, `investigation_id`,
`mcp_call_id`, `job_id`, `grant_id`, `trace_id`. High-cardinality identifiers
must not become Prometheus labels.

---

## 9. Verified status (11 December 2026)

### 9.1 Implemented and locally verified

- Bounded Java HTTP ingestion, validation, admission, MySQL idempotency, Redis
  limits, Kafka retry/DLQ; durable 202 when persistence is configured.
- Flink 2.0 event-time detection, deterministic rules, Kafka sinks, Iceberg/
  Trino work; keyed service-anomaly job with a recorded-metrics replay test.
- Java anomaly-to-incident consumer with deterministic identity, idempotent
  MySQL creation, `incidents.updated.v1`, DLQ and explicit commits.
- Java incident persistence, typed lifecycle, optimistic concurrency, fencing,
  audit and tenant-scoped APIs; MySQL V4 service metadata and bounded retention.
- Python AI gateway, bounded investigation state machine, typed evidence,
  prompt-injection controls and hash-chained persistence; Qdrant/Redis
  integration tests against local containers.
- Rust unprivileged agent, mTLS gRPC, enrollment/session, durable journal,
  reconnect/unknown-outcome behavior, bounded diagnostics, service discovery/
  monitoring and MySQL/Redis health probes.
- Durable service-metric history in the append-only control journal, with a
  bounded, tenant-scoped time-range query over `control.v1 QueryServiceMetrics`
  and the `services.metrics` MCP tool, plus an explicit `truncated` flag.
- Bounded service-log evidence: the agent tails operator-configured files,
  redacts and caps each line, the control plane retains a small newest window,
  and `QueryServiceLogs` / `services.logs` expose it as untrusted evidence.
  Traces still have no backing store.
- Policy matching, approval binding, Ed25519 grants, independent helper grant
  verification; allowlisted MCP gateway with read-only evidence tools and
  explicitly gated control-plane operations.
- Key custody providers, OCSP client + local fixture, CRL support, OIDC pieces,
  OTLP adapters and a Python Langfuse adapter.
- **Privileged helper**: narrow `service.restart` implemented, forwarded from
  the agent, installed as a socket-activated root service on a KVM guest and
  verified (allowlisted restart changed the unit `MainPID`, non-allowlisted
  denial, read-only diagnostics, `verified` result, hash-chained audit). Full
  loop from the host control plane to the guest helper reached `Succeeded`.
- **Two-VM KVM validation**: control plane on one guest, agent on a clone;
  job succeeded. Real `virsh domif-setlink` network partition: healed partition
  delivered exactly one result; persistent partition + control-plane restart
  left the job `Dispatched`, produced no blind re-dispatch, and was reconciled
  to `UnknownOutcome` while the unit restarted exactly once.
- Property-based journal/control-plane state-machine and lease tests
  (deterministic generator, no new dependency).
- Helper install/upgrade/uninstall script with a staged root; cross-UID peer
  rejection test.
- Bounded job arguments end to end (control store → dispatch → session → gate),
  a shared canonical parameter hash, and a metric producer that projects
  received service metrics to `services.metrics.v1`.
- Kafka contracts: `events.normalized.v1`, `services.metrics.v1`,
  `services.anomalies.v1`, `incidents.updated.v1`, `jobs.requested.v1` and
  `jobs.completed.v1`, each bounded and versioned.
- Runtime detector rules loaded from the durable MySQL rule table at job start.
- Per-job attempt history with exact result hashes and idempotent
  acknowledgements.
- End-to-end W3C trace propagation from the Java operations facade into the
  Python investigation workflow, with the caller's tenant ID checked against
  the AI service's configured tenant before findings are persisted.
- MCP resources and prompts (static, bounded), and a Prometheus label allowlist
  that rejects high-cardinality identifiers.
- Operator console read views over the same tenant-scoped facade: service
  detail (health checks, instances, recent anomalies), persisted investigation
  findings, incidents with their timeline and evidence references, and a
  bounded per-job lifecycle timeline from `GET /api/v1/jobs/{id}/timeline`,
  rendered with `textContent` only.
- A bounded read-only incident adapter (`OPS_INCIDENT_URL`, optional
  `OPS_INCIDENT_TOKEN`) proxies tenant-scoped incident list/detail/timeline
  reads without exposing a mutation path, and the configured AI investigation
  client is now actually installed by `OpsApp`.
- Live AI → MCP evidence: when `AI_ANALYST_SERVICE_MCP_JSON` is set, the
  investigation prefetches `services.list`, `hosts.list`, and per-service
  `services.check_health`, `services.metrics`, `services.anomalies` and
  `services.logs` through `ops-mcp`. Each signal is bounded and optional;
  failures degrade to less evidence, never to trusted or fabricated facts. A
  process-level fixture runs the real control plane, agent and MCP gateway and
  asserts live services, hosts, metrics, and a real log line tailed from an
  operator-configured file.
- Deterministic frame-level fault proxy in the fleet harness (dropped,
  duplicated, reordered and delayed frames), lost result acknowledgements
  without duplicate execution/attempts, and certificate revocation during an
  open session that preserves completed work while rejecting new connections.
- A bounded soak: three agents run 20 jobs each (60 total) through create,
  authorize, dispatch, result, and verification with no lost results or
  rejected results; production sustained-rate load remains external.

### 9.2 Partial - not complete

| Area | Remaining |
|---|---|
| Flink anomaly path | Cross-metric correlation, trend/seasonality, dedicated time-series store (bounded journal query exists) |
| OTel/Langfuse | SDK instrumentation, collector deployment, end-to-end trace correlation |
| Fleet testing | Sustained high-rate load (a bounded 60-job in-process soak is implemented) |
| AI investigation | Real model/embedding validation and evaluation (live Java incident integration and live MCP/control evidence are implemented) |
| RAG | Real semantic embeddings, corpus lifecycle, measured retrieval quality |
| Remote agent | Network byte counters, systemd D-Bus properties, wiring `max_concurrent_jobs` into the session in-flight limit |
| Identity | Production IdP, refresh/revocation, MCP calling-service identity + tenant delegation |
| Persistence | Rust control-store MySQL migration, entity coverage, object storage for large outputs, recovery tests |
| Logs/traces/metrics | Dedicated time-series store/retention, log retention/indexing and a trace store; bounded tenant-aware metric and log queries exist |
| Frontend | Host/agent and agent-side attempt views; console deployment beyond loopback |
| Acceptance | Full closed loop from live anomaly to verified resolution |

### 9.3 External-only

Production host deployment, real HSM/PKCS#11, public CA/EST/ACME/OCSP,
production identity provider, hosted LLM/embedding quality, deployed
OTel/Langfuse/Grafana, multi-zone HA and sustained load. A KVM guest is not a
production host, and a user-namespace sandbox result is not host-root proof.

---

## 10. Development topology and measured limits

Development runs on one Linux host, with KVM guests providing the remote-host
side.

- One guest: unprivileged agent + root helper; control plane on the host.
- Two guests: control plane on `<vm-1>` (`<vm-ip4>`), agent on the clone
  `<vm-2>` (`<vm-ip4>`), used for the split and partition tests.
- `compose.yaml` profiles: `ai`, `db`, `kafka`, `flink`, `lake`, `trino`,
  `observability`, `observability-metrics`, each with bounded memory/CPU.

Measured in debug, one-shot `node-agent`: **12.5 MiB peak RSS**, ~3 ms wall
time. An earlier idle `serve` measurement showed 10.2 MiB RSS and 0.0 % CPU over
8 s. Combined-stack RSS/CPU under a minimal end-to-end profile has not been
measured, and per-process network attribution is not implemented.

---

## 11. Interfaces

| Boundary | Protocol | Security |
|---|---|---|
| Browser → Java API | HTTP/REST on loopback | OIDC/session when configured, CSRF, secure headers; `X-Tenant-Id` fallback for local no-auth use |
| Producer → ingestion | HTTP (gRPC is remaining) | Tenant-like event source, validation, rate limits; no authenticated principal yet |
| Services ↔ Kafka | Kafka | Versioned schemas, bounded consumers; no Kafka auth/TLS/ACLs yet |
| Kafka → Flink | Kafka connector | Schema validation, checkpoints, bounded state |
| Agent ↔ control | mTLS bidirectional gRPC/Protobuf | Per-agent identity, versioning, bounds, replay protection |
| Agent ↔ helper | Protected Unix socket | Peer credentials + independent grant verification |
| Java ↔ Python AI | Authenticated service API | Shared bearer token, server-configured tenant, trace propagation; per-service identity/rotation remains work |
| AI ↔ MCP | MCP/JSON-RPC | Fixed operator bearer, fixed tenant, response redaction; calling-service identity/delegation remain work |
| AI ↔ Qdrant | Qdrant API | API key when configured, enforced tenant filters |
| AI ↔ model | HTTPS | Secret protection, budgets, timeouts, redaction |

Contracts are versioned; W3C trace context propagates through HTTP, Kafka
headers, agent messages and incident/job/investigation metadata where
implemented.

---

## 12. Failure handling

| Failure | Expected behavior |
|---|---|
| Ingestion overload | Backpressure/explicit rejection; never premature durability |
| Kafka unavailable | Outbox retains events; bounded relay retry; lag exposed |
| Duplicate event/anomaly | Idempotent upsert; no duplicate incident |
| Flink restart | Restore checkpoint and replay within sink guarantees |
| MySQL unavailable | Fail closed for durable mutations; bounded retry |
| Redis unavailable | Documented degraded mode; never silently bypass quotas |
| Qdrant/LLM unavailable | Typed degraded evidence; no invented answer |
| MCP timeout | Typed unavailable evidence, not a healthy result |
| Agent disconnect before execution | Pending/lease-controlled; safe reconnect |
| Agent disconnect after possible execution | `UNKNOWN_OUTCOME`; reconcile before retry |
| Duplicate job delivery | Journal/idempotency blocks unsafe re-execution |
| Expired/replayed/tampered grant | Helper rejects and audits |
| Helper unavailable | No fallback to arbitrary execution |
| Verification fails | Never report success; preserve evidence |
| Exporter unavailable | Bounded queue; audit sink must not silently drop |

Every boundary enforces byte, queue, concurrency, retry, timeout, output,
token-budget, cardinality and retention bounds; configured limits are backed by
tests wherever the runtime enforces them.

---

## 13. Decisions preserved

1. Separate reasoning from authority: AI investigates/recommends; the control
   plane authorizes.
2. Separate agent from helper: the agent stays unprivileged.
3. Kafka for event transport, gRPC for live agent control; agents never consume
   Kafka commands, and approved jobs enter the control plane through an opt-in
   Kafka consumer before gRPC dispatch.
4. MySQL for transactional metadata, not raw high-frequency metrics.
5. Outbox for DB-to-Kafka publication; no cross-system ACID claim.
6. Explicit unknown outcomes; never blindly retry uncertain non-idempotent work.
7. Treat AI evidence as untrusted; validate and preserve provenance.
8. Keep provider flexibility for LLM/embeddings.
9. Enforce resource bounds, not just configuration.
10. Label mocks, stubs, in-process fleets, one VM and unprivileged sandbox checks
    honestly.
11. No unnecessary framework: keep the deterministic investigation state
    machine (LangGraph is not required).

---

## 14. Roadmap and future implementation

Ordered by the project's own priority: close the horizontal workflow before
adding more isolated features. Items are marked local (can be built and tested
in this repository) or external (needs infrastructure or credentials).

### Next - close the operational loop

1. **Full acceptance fixture (local, implemented):** incident → AI
   investigation → evidence → operator approval → authorized
   `service.restart` → real agent/helper execution → explicit verification →
   incident resolution now runs as one reproducible scenario in
   `scripts/incident-ai-acceptance.py`. The production Java→execution handoff
   is implemented as an opt-in Kafka consumer on `jobs.requested.v1` with
   independent validation, hashing, policy and grant signing in the Rust
   control plane; a live anomaly → incident trigger and two discovered services
   in the same scenario remain.

### Then - evidence and storage

2. **Time-series hardening (local):** the bounded durable journal query is
   implemented; add downsampling/retention and a replaceable dedicated store
   behind the same interface before treating it as a time-series backend.
3. **Log retention and trace stores (local):** bounded, redacted file-tail
   collection plus `services.logs` is implemented; add offsets persisted across
   agent restarts, configurable retention/indexing and a tenant-scoped trace
   store before `services.traces` can return evidence.
4. **OTel SDK instrumentation and cross-plane correlation (local):** incident →
   investigation → MCP call → job → agent → grant in one trace; a deployed
   collector remains external.
5. **RAG evaluation (local + external):** a real embedding provider and an
   evaluation set with measured retrieval quality; the deterministic hash
   adapter stays a test fixture.

### Then - control-plane and identity hardening

6. **MCP calling-service identity and signed tenant delegation (local):**
   replace the fixed tenant bearer with authenticated service identity.
7. **Rust control-store MySQL migration and full entity coverage (local):**
   one authoritative relational design with recovery tests.
8. **Full job state machine (local):** the remaining states beyond the verified
   subset; per-job attempt history is already implemented.
9. **gRPC ingestion (local):** the HTTP boundary is implemented; gRPC is not.
10. **Backup/restore and a tenant-isolation acceptance suite (local):** MySQL,
    Qdrant, object storage, agent journals, certificates and signing keys.

### External - needs infrastructure or credentials

- Production host deployment of the helper and agent (a KVM guest is not a
  production host), with install/rollback runbooks.
- Real HSM/PKCS#11 key custody, a public CA with ACME/EST/OCSP, and a
  production identity provider with refresh/revocation.
- Hosted LLM and embedding providers for quality evaluation.
- A deployed OTel/Langfuse/Prometheus/Grafana stack and multi-zone HA with
  sustained load testing.

---

## Appendix - glossary

| Term | Meaning |
|---|---|
| Agent | Unprivileged Rust process on a managed host |
| Helper | Separate restricted process for specific privileged operations |
| Grant | Short-lived signed authorization bound to exact resource/operation/parameters |
| Incident | Durable operational record and lifecycle |
| Anomaly | Detection result from event or service telemetry |
| MCP | Protocol boundary for allowlisted tool access |
| Outbox | DB rows written with a business mutation, then relayed to Kafka |
| Unknown outcome | Operation may have executed but the final result is unproven |
| RAG | Retrieve attributed evidence before generating |
| Fencing | Stops a stale lease owner from committing after ownership changed |
