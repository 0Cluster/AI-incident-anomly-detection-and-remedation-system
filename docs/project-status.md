## Current: R1c–R1h/R2b–R2c/R3/R4 (2026-12-06)

### Documentation

All 34 architecture notes are merged into
[docs/ARCHITECTURE.md](ARCHITECTURE.md), organized into four planes: **Control
Plane** (decides, authorizes, records, coordinates), **Data Plane** (moves and
stores events), **Intelligence Plane** (investigates and proposes), and
**Execution Plane** (runs on or next to the managed host). Each note keeps an
explicit anchor, content was verified section by section before the separate
files were removed, and every reference in README, ROADMAP, PROJECT_MODEL,
this file, and `remote-agent/README.md` points at the merged document. Nothing
was dropped; status statements inside a note describe the increment when it was
written.

### Verification environment

```text
Rust 1.99.0
Cargo 1.99.0
Linux
Loopback TLS, a local Unix-domain socket, and temporary files only
No external service, root privilege, hosted credential, or benchmark used
```

### Commands and results

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Observed:

```text
cargo fmt --check: PASS
cargo clippy -D warnings: PASS
cargo test --workspace: 419 passed, 0 failed, 3 ignored
```

Test groups (unit tests unless noted):

```text
authn 12
authorization 20
certlifecycle 18
config 7
contracts 11
control 44
control-api 13
control-plane 7
core 10
diagnostics 8
dispatch 2
enrollment 10
fleet-tests 10 (integration)
gate 14
helper 23 (+1 socket integration)
journal 17
keycustody 10
mcp 11
metrics 5
observability 13
outbox 4
pki 19
playbook 5
policy 6
protocol 5
redaction 10
runner 1
services 22
session 20
transport 20
CLI 13
ops-console 3
```

### Control Plane

What decides, authorizes, records, and coordinates work.

#### Production Java job handoff (2026-12-10)

The Java facade now stores exact bounded job arguments, validates their
canonical SHA-256 hash at submission, and publishes a schema-versioned
`job.authorized` event (operation, version, hash, playbook, arguments) to
`jobs.requested.v1`. `ops-control serve` consumes that topic when
`JOBS_REQUESTED_ENABLED=1`; it re-validates the event, re-hashes the arguments,
applies local policy, signs a fresh grant, persists idempotently and dispatches
through the existing loop. Replays and conflicting intents are distinguished;
other-tenant and read-only events are skipped. The Java outbox relay is
opt-in (`OPS_OUTBOX_ENABLED=1`, `OPS_KAFKA_BOOTSTRAP`). Default offline suites
cover the canonical hashing, payload, validation, idempotency and rejection
paths; the broker round trip remains an opt-in integration run.

#### R1c — authorization, grants, and outbox

Implemented and tested:

- versioned exact-match `PolicySet`; zero matches deny, duplicate rules fail;
- `Approval` bound to tenant, host, environment, agent, job, operation,
  version, parameter hash, policy version, playbook version, expiry, and nonce;
- Ed25519 `ExecutionGrant` issuance and verification with a trusted key,
  binding equality, bounded TTL, clock skew, and nonce replay cache;
- `agent-gate` verifies the grant and canonical parameter hash before the
  bounded runtime is called; local policy still runs and cannot be widened;
- `agent-control` persists `JobAuthorization`; dispatch without one returns
  `job_not_authorized`;
- `agent-outbox` dispatches only authorized, never-dispatched jobs, records
  dispatch before the transport call, and reports `NotDelivered` versus
  `UnknownOutcome` without retrying;
- `agent-control-plane` resolves the host environment from the store, evaluates
  policy, issues the grant, persists the job and authorization, and delegates
  dispatch to the outbox.

Not implemented:

- production identity provider, token revocation/rotation, or an operator UI;
  the R1g API uses local hashed bearer tokens and optional mTLS;
- signing-key custody/rotation and an audit log with tamper evidence;
- a single shared outbox across adapters; the R1e/R1h transport coordinator
  and `agent-outbox` remain separate entry points;
- host-outcome probing that could suggest a reconciliation decision;
- invoking `agent-gate` from the one-shot `node-agent` CLI (the `serve` loop
  does invoke it);
- a distributed queue, leader election, or cross-process ownership; the R1h
  coordinator is one process with one store handle;
- multi-tenant isolation stronger than logical keys in one file.

Details: [docs/ARCHITECTURE.md#r1c-authorization-grants-outbox](ARCHITECTURE.md#r1c-authorization-grants-outbox).

#### R1d — durable session resume

Implemented and tested:

- additive `ResumeHello` and `ServerHello.session_resume_token`/`resumed`;
- `SessionRecord` persisted with only the SHA-256 hash of a rotating
  `sres_` token;
- registration requires a consumed enrollment for the same binding;
- resume rotates the token, records the resume, and rejects unknown, replayed,
  malformed, expired, revoked, and binding-mismatched requests;
- memory enrollment mode returns `session_resume_unavailable`;
- `ReconnectBackoff` is bounded and exhausts;
- loopback mTLS tests cover resume, rotation, replay rejection, and the rotated
  token.

Not implemented:

- distributed session ownership/fencing across control-plane processes;
- certificate-bound session identity;
- session TTL indexing or a separate session store;
- jitter, rate limiting, or reconnect-storm testing;
- non-blocking durable writes on the async connection task.

Details: [docs/ARCHITECTURE.md#r1d-session-resume](ARCHITECTURE.md#r1d-session-resume).

#### R1f — versioned control API and reconciliation

Implemented and tested:

- `control.v1.ControlApi` with `api_version = 1` on every request; any other
  version is rejected before state changes;
- `Evaluate`, `Submit`, `GetJob`, `PendingJobs`, `PrepareDispatch`, `Reconcile`,
  `RecordResult`, and `Cancel` RPCs over the existing `ControlPlane` facade;
- `JobIdentity` omits environment; it is resolved from the registered host;
- `PrepareDispatch` returns bounded `DispatchPlan`s carrying persisted
  `GrantEnvelope` JSON; `assignment_from_plan` validates plan-to-grant
  agreement and builds an `agent.v1` `JobAssignment`;
- durable `ReconciliationRecord` events with `confirmed_delivered`,
  `unknown_outcome`, and `cancelled`; terminal state is final, the same
  resolution is idempotent, and there is no requeue action.

Not implemented:

- caller authentication, tenant isolation at the transport listener, TLS,
  rate limiting, pagination, or audit export for the API;
- a `Dispatch` RPC or a single transport handle inside the API;
- automatic host-outcome probes that could confirm a delivery;
- a reconciliation UI or operator workflow.

Details: [docs/ARCHITECTURE.md#r1f-control-api-reconciliation](ARCHITECTURE.md#r1f-control-api-reconciliation).

#### R1g — API authentication, mTLS, and reconciled dispatch

Implemented and tested:

- `ApiAuth` tonic interceptor with tenant-bound bearer tokens; only SHA-256
  hashes are retained and `Debug` redacts them;
- every RPC compares the authenticated tenant with the request body tenant;
- `server_tls_config` requires a CA-signed client certificate, verified on
  loopback;
- dispatch records `dispatched` before destination checks and the send;
- `DispatchFailurePolicy::MarkUnknownOutcome` terminates a failed send as
  `unknown_outcome` with reason `transport_send_failed`;
- explicit `reconcile_job` is terminal and idempotent.

Not implemented:

- token expiry, rotation, revocation, rate limiting, or an identity provider;
- binding the client certificate identity to the bearer token's tenant;
- CRL/OCSP enforcement in the API or transport verifier;
- automatic host-outcome probes or an operator reconciliation UI;
- exported API audit events.

Details: [docs/ARCHITECTURE.md#r1g-api-auth-mtls-reconciled-dispatch](ARCHITECTURE.md#r1g-api-auth-mtls-reconciled-dispatch).

#### R1h — shared dispatch coordinator

Implemented and tested:

- `agent-dispatch` owns plan preparation, `DispatchPlan::assignment`,
  dispatch-state ordering, `DispatchFailurePolicy`, and reconciliation;
- `agent-transport` and `agent-control-api` both call it, so their plans and
  failure handling cannot drift;
- the control API gained a `Dispatch` RPC that requires an attached transport
  and applies the same no-retry failure policy;
- `agent-control` exposes `store_mut` for coordinators that own ordering.

Not implemented:

- a distributed queue, leader election, lease, or cross-process job ownership;
- a delivery receipt from the agent;
- conflict resolution when two processes prepare the same job;
- load, crash-injection, or multi-process testing.

Details: [docs/ARCHITECTURE.md#r1h-shared-dispatch](ARCHITECTURE.md#r1h-shared-dispatch).

#### Playbook registry

`agent-playbook` implements an immutable, versioned, Ed25519-signed playbook
registry: content hashing, trusted publishers, registered typed operations only,
risk/approval consistency, bounded timeout and output, and capability-checked
selection with an exact parameter hash. It is tested (5 tests) and is consulted by
`ControlPlane::submit` when a registry is configured; the control API does not
construct one yet. Details:
[docs/ARCHITECTURE.md#playbook-registry](ARCHITECTURE.md#playbook-registry).

#### Java operations REST facade

`services/operations-service` is a Java 21 JDK `HttpServer` facade with a
versioned `/api/v1` contract for operations, jobs, approvals, policies,
playbooks, and audit. Policy is deterministic and versioned (R0 allow, R4 deny,
R1–R3 approval). Approval requires a distinct human approver and the exact
request digest; self-approval and stale digests are rejected. Jobs are
idempotent by intent, audit is tenant-scoped, and `V3__create_operations.sql`
defines normalized MySQL tables; `JdbcOperationsRepository` writes a job, its
audit events, and its outbox event in one transaction when `OPS_DB_URL` is
configured. `OutboxRelay` publishes committed rows to Kafka at least once,
marking a row only after the broker acknowledgement. `OutboxConsumer` processes
a bounded batch, retries up to a bound, dead-letters permanent failures, and
commits offsets only after each record is handled; the guarantee is
at-least-once with process-local deduplication.
`mvn -q test` ran **216 Java tests with 0 failures and 0 errors**: six loopback
HTTP tests and five processor tests, plus four JDBC and two Kafka tests that
are opt-in. With local MySQL
8.0.40 and Kafka 3.9.0 containers all six passed, including at-least-once
replay, a real broker round trip, and consumer dead-lettering with committed
offsets.
Details: [docs/ARCHITECTURE.md#java-operations-rest-facade](ARCHITECTURE.md#java-operations-rest-facade).

#### Operator workflow

`apps/ops-console` provides bounded commands for pending jobs, dispatch plans,
job inspection, and explicit reconciliation. The token comes from
`CONTROL_API_TOKEN`, results are redacted, and there is no requeue command.
Details: [docs/ARCHITECTURE.md#operator-workflow](ARCHITECTURE.md#operator-workflow).

#### R2b — durable certificate records and revocation enforcement

Implemented and tested:

- `CertificateStore`: append-only, fsynced JSON Lines metadata with exclusive
  lock, replay validation, torn-tail truncation, and corrupt-line fail-closed;
- `CertificateAuthority::with_store` replays records, and issue/rotate/revoke
  persist before updating memory;
- `verify_der` rejects unknown, fingerprint-mismatched, revoked, and expired
  DER certificates with stable codes;
- `TransportService::with_certificate_authority` enforces the check at gRPC
  `Open` before a stream is created.

Not implemented:

- CA private-key custody, loading a CA with its store in one step, ACME/EST,
  renewal scheduling, certificate-to-agent identity binding;
- CRL/OCSP consumption by external peers or the rustls verifier;
- end-to-end TLS-1.3-only enforcement in `agent-transport`.

Details: [docs/ARCHITECTURE.md#r2b-durable-certificates-crl](ARCHITECTURE.md#r2b-durable-certificates-crl).

#### Threat model

A threat model with implemented controls and residual risks is in
[docs/ARCHITECTURE.md#threat-model](ARCHITECTURE.md#threat-model). It covers
enrollment, impersonation, cross-tenant access, replay, forged grants, approval
bypass, prompt injection, privilege escalation, secret leakage, and audit
modification, separating what is implemented from what is missing.

### Data Plane

What moves and stores events. The data-plane implementation is the historical Day 2–Day 8 work (bounded ingestion, MySQL/Redis, Kafka, Flink 2.0 detection, Iceberg/Trino), documented in the merged architecture file and the historical sections below. It was not re-run in this increment; live Kafka/MySQL/Trino verification remains unverified here.

The HTTP admission contract now has an explicit durability decision. Without a
durable store, `202` means only that the event entered the bounded in-memory
queue. When persistence is configured, admission writes the event to MySQL
(idempotent by event id) before `202`; if that write fails the service returns
`503` with `urn:problem:ingestion:durability-unavailable` and `Retry-After: 1`,
and a retry with the same event id is safe. A queued event is offered before
the durable write, so a `503` does not prove the event was not processed.
Queue-full and stopping responses never claim durability.

### Intelligence Plane

What investigates and proposes. The AI never approves or executes.

#### AI investigation workflow

`ai_analyst.workflow` implements the explicit state graph from incident
creation through post-execution verification. It has typed evidence, bounded
diagnostic hops, policy/approval/grant/execution ports, separation of duties,
prompt-injection filtering of untrusted tool output, and redacted trace events.
A command result alone never resolves an incident. Current offline suite:
192 passed (including local trace export, live MCP signal validation, and the
operations investigation endpoint).

Details: [docs/ARCHITECTURE.md#ai-investigation-workflow](ARCHITECTURE.md#ai-investigation-workflow).

#### Rust trace export and observability profile

`agent-observability` now has a bounded OTLP/HTTP JSON trace exporter (batch
cap, retries, timeouts, redaction, failure isolation) and W3C trace-context
parsing/child spans. `compose.yaml` adds optional `observability` (OTel
collector) and `observability-metrics` (Prometheus + Grafana) profiles with
memory/CPU caps and 256 MB Prometheus retention. The profiles are YAML-validated
only; the container images were not run in this environment.

#### Control-plane server

`apps/ops-control` is the control-plane server for a split topology: `init`
bootstraps the CA, server/agent certificates, grant key, enrollment token, and
an agent config directory; `queue` creates and authorizes one job while the
server is stopped; `serve` accepts mTLS agent sessions and dispatches authorized
jobs to the matching session. The full round trip (agent executes, result is
durable, both processes exit cleanly) was verified locally over loopback for
both `localhost` and IP SANs. Procedure: [docs/remote-agent-vps.md](remote-agent-vps.md).
It has no Control API listener, database, or HA. With `--metrics-bind` it also
hosts the bounded Prometheus endpoint over the control store; the agent's
discovered services and gauges were verified end-to-end locally.

#### Privileged helper

`apps/ops-helper` is a real one-connection-per-process helper (explicit bind or
systemd fd 3). It checks the peer UID, verifies the signed grant and parameter
hash, installs a sandbox (capabilities dropped, `no_new_privs`, Landlock
filesystem restriction, seccomp allowlist), executes one allowlisted read-only
`/proc` diagnostic with a bounded read, and appends a SHA-256 hash-chained audit
record. The audit chain detects edits and deletions on reopen. The sandbox was
exercised as an ordinary user: reads of allowed paths and `/proc` succeed while
writes, outside reads, `execve`, socket creation, and `fork` are denied
(Landlock ABI 10). That is not proof of host-root privilege separation, which
still requires a real installation.

The helper also implements one narrow mutating operation, `service.restart`.
The unprivileged agent runtime still rejects it. The helper accepts exactly one
bounded `unit` argument, requires the unit to be in an exact allowlist fixed at
start (an absent or empty allowlist denies every restart), and executes the
configured `systemctl` binary directly with a bounded timeout and no shell. A
timeout is reported as an unknown outcome, never a clean failure or success.
After a successful restart the helper re-reads `systemctl is-active` and
requires `active`. This operation uses a separate sandbox profile: seccomp still denies everything
except the syscalls needed to spawn the fixed binary and talk to systemd over
its Unix socket, capabilities stay dropped, `no_new_privs` stays set, Landlock
still denies writes and TCP bind/connect, and execute is granted only to the
configured binary and its ELF interpreter. A subprocess test proves the fixed
binary runs while another binary, writes, and TCP connections are denied. Unit
tests cover argument and allowlist rejection, failure versus unknown outcome,
real fixed-binary execution with timeout, and verification through a fake
`systemctl`. The node agent forwards `service.restart` assignments to the
helper socket (`helper_socket` config or `OPS_AGENT_HELPER_SOCKET`) and never
executes them itself; an end-to-end test forwards over a real Unix socket to a
helper that independently verifies the grant.

The helper was also installed as a socket-activated root systemd service on the
KVM guest and verified there with the ignored live tests: an allowlisted unit
restart changed its `MainPID`, a unit outside the allowlist was denied, the
read-only diagnostics still worked, the post-execution check reported
`verified`, and the audit chain recorded each outcome. The guest kernel reports
Landlock ABI 11. That run corrected the deployment template
(`StandardInput=socket` broke fd-3 activation, the per-connection service needs
`StartLimitIntervalSec=0`, the socket directory needs group traversal) and the
helper's service-control sandbox (sd-bus needs `bind`, `sendto`/`recvfrom`,
`setsockopt`, and related syscalls). Cross-UID rejection and a production-host
install are still not verified.

The whole loop was then exercised on the guest: the host control plane queued
`service.restart` with a unit argument, the unprivileged agent on the guest
opened a session advertising the helper-backed capability, received the
assignment, verified the grant, and forwarded it to the root helper. The helper
re-verified the grant independently, restarted the unit, and confirmed it
active; the control plane recorded the job `Succeeded` after explicit
verification, and the audit chain recorded `completed`/`verified`. The restart
changed the unit's `MainPID` each run. Supporting this required bounded argument
persistence in the control store and dispatch, `--arguments` in the control CLI,
and one canonical parameter-hash definition shared by the control plane,
session, and gate.

Two-VM validation followed, with a second KVM guest cloned from the first and
the control plane on one guest, the agent on the other. A queued job completed
and verified. A real network partition was then created with
`virsh domif-setlink` while a helper-backed restart was in flight: after the
link healed, TCP recovery delivered exactly one result and the job succeeded.
In a second run the control plane was killed during the partition; the job
remained `Dispatched`, a reconnected agent got no blind retry, and the operator
reconciled it to `UnknownOutcome` while the unit had restarted exactly once.
Frame-level fault injection, split topology, network partitions, and
control-plane restart were exercised; per-process network attribution remains
open.

#### Fleet harness

`agent-fleet-tests` runs several real `AgentRunner` tasks against one
in-process control plane with separate identities, enrollments, nonces, and
channels. Covered faults: one agent with a tampered enrollment is denied while
the others complete; an agent aborted mid-operation leaves its job
`dispatched`, which is then reconciled as `unknown_outcome` and never blindly
re-sent. Property-based tests drive the journal and control-plane state machines
with a deterministic xorshift generator: random operation sequences never escape
the transition rules, rejected operations do not mutate state, state survives
reopen, and leases keep one active owner with a monotonically advancing epoch.
Frame-level fault proxying covers duplicated assignments (executed once),
dropped assignments (stay `dispatched`, no blind retry), duplicated results
(no lifecycle corruption), reordered heartbeat/assignment frames, and lost
result acknowledgements (the accepted result and attempt are not duplicated on
reconnect). Revoking a client certificate during an open session rejects new
connections while the already-accepted result is preserved. Network partitions
and control-plane restarts are also exercised, and a bounded soak runs 60 jobs
across three agents through dispatch, result, and verification with no lost or
rejected results; sustained high-rate load remains.

#### Java trace export

The operations facade has a W3C trace-context parser and a minimal OTLP/HTTP
JSON trace exporter: bounded batch size, bounded in-process queue, retries for
retryable statuses, attribute redaction, and failure isolation. Inbound
`traceparent` is honored and the server span's context is returned in the
response header. The same context is forwarded to the AI analyst, which
continues the trace and returns its `trace_id`. Export is opt-in via
`OPS_OTLP_ENDPOINT`; no collector is deployed, and there is no OpenTelemetry
SDK auto-instrumentation.

#### Service metadata (MySQL V4)

`V4__create_service_observability.sql` adds `managed_services`,
`service_instances`, `service_discovery_events`, `service_health_checks`,
`service_anomaly_events`, `detection_rules`, and `service_detector_configs`.
Raw high-frequency samples are deliberately not stored. `JdbcServiceMetadataRepository`
provides tenant-scoped queries with explicit `LIMIT`s, per-tenant row bounds enforced
after each insert, and a bounded `pruneHistory`. In-memory and JDBC adapters share the
same contract tests; the JDBC tests ran against a local MySQL 8.0.40 container.
REST routes under `/api/v1/services` and `/api/v1/detection` expose the metadata, and a
daemon retention task prunes history older than seven days hourly.

#### Service metrics exposition

`agent-metrics` adds a bounded latest-value sink (series, labels, age) and a
minimal Prometheus HTTP endpoint (`GET /metrics`, `GET /healthz`) with fixed
request/size limits and no keep-alive. `ControlStore::render_prometheus(tenant)`
renders the latest sample per service instance as gauges, tenant-scoped. The
endpoint is a reusable component; no deployment currently hosts it, and there is
no remote-write adapter.

#### Certificate lifecycle

`agent-pki` can issue, rotate, revoke, and sign a CRL. A client-side `CrlCache`
now fetches a CRL, verifies its signature against the pinned CA, rejects
expired/tampered/oversized documents, bounds entries, caches with a TTL and
minimum refresh interval, and applies an explicit fail-closed or
stale-within-limit policy. `GetRevocationList` serves a freshly signed CRL over the control API, an
`HttpCrlFetcher` retrieves it with timeouts and a size cap, and a
`CrlCheckingClientVerifier` enforces the cached CRL in the rustls handshake
after normal WebPKI chain validation (fail-closed or best-effort). There is no
CRL distribution endpoint (`CrlHttpServer`, serving bounded `crl.pem`/
`crl.der`), EST client, or OCSP.

`agent-certlifecycle::acme` adds a bounded ACME (RFC 8555) client: directory
discovery, ES256 JWS with single-use nonces and one bad-nonce retry, account
registration, orders, HTTP-01 key authorization, bounded authorization/order
polling, CSR finalization, and a validated certificate download. It is tested
against an in-process stub that verifies every JWS, enforces the protected
`url`, consumes nonces, parses the CSR, and issues a real certificate. No public
or production CA is contacted, and EST is not implemented.

`agent-certlifecycle::est` adds a bounded EST (RFC 7030) client for `/cacerts`,
`/simpleenroll`, and `/simplereenroll`. Certificates are extracted from a
PKCS#7 certs-only response by a small DER reader that follows only the fixed
ContentInfo/SignedData shape, rejects indefinite lengths and trailing data,
caps the response at 1 MiB and the certificate count at 16, and validates each
certificate with `x509-parser`. mTLS is the transport's responsibility. Tests
cover real PKCS#7 fixtures, malformed structures, bounds, and transport
failures; no live EST server exists.

`agent-certlifecycle` adds a caller-driven renewal scheduler: it parses the
leaf serial and expiry, computes a jittered renewal time, validates that a
replacement has a new serial and a later expiry, keeps the old identity on
failure, and backs off exponentially within bounds. It does not speak ACME or
EST and does not install the certificate; a renewal takes effect on the next
reconnect.

#### Rust MCP bridge

`ops-control` now also serves a read-only ControlApi subset (services, hosts,
revocation list) over plaintext loopback, backed by the same exclusively locked
control store as the agent transport; mutating RPCs return `unimplemented`.
`apps/ops-mcp` is a stdio MCP gateway over that API: bounded lines, a `0600`
token file, and a loopback-only endpoint so the bearer token is never sent over
a network. Verified end-to-end: `initialize`, `hosts.list`, and `services.list`
returned real store data through the MCP JSON-RPC boundary. The Python AI service consumes that gateway directly. When
`AI_ANALYST_SERVICE_MCP_JSON` is configured, the investigation endpoint
prefetches `services.list` and `hosts.list` plus per-service
`services.check_health`, `services.metrics` and `services.anomalies` calls.
Every payload is validated and bounded, and each failed call is dropped instead
of failing the investigation. Services and hosts enter the workflow as
untrusted `TOOL_OUTPUT` evidence, and the response reports a
`service_evidence_summary`. `scripts/live-mcp-evidence-acceptance.py` proves
the live path with a real control plane, agent and MCP gateway: 32 services,
1 host, 13 metric samples and 1 anomaly, with health queried but empty because
the fixture configures no probes.

#### Transport metrics

`TransportService` keeps process-local counters (sessions opened/closed,
heartbeats and their latency sum/max, assignments sent, accepted/rejected
results, dispatch failures, and grant-verification failures) and exposes a
snapshot with the connected-session gauge. `StoreMetrics` renders them next to the tenant-scoped service gauges and
the pending-jobs gauge at the Prometheus endpoint. The operations facade also
records job-creation to approval-decision latency as a Prometheus summary.

#### Live Qdrant, Redis, and Kafka verification

With disposable containers, the previously skipped integration tests pass:
Qdrant 1.20.3 + Redis 7.4.2 gave 4 passed, 1 skipped (the live hosted-provider
test) for the Python suite, and a single-node Kafka 3.9.0 KRaft broker gave
2 passed for the Java outbox publisher and consumer tests. The containers were
removed afterwards.

#### Anomaly-to-incident consumer

The ingestion service consumes `services.anomalies.v1` in a dedicated bounded
Kafka loop. Each anomaly is validated (allowlisted metric, bounded identity,
finite numbers, severity), mapped to a deterministic incident id derived from
the full evidence tuple, and inserted idempotently (`ON DUPLICATE KEY`), so a
replay after a crash or rebalance never duplicates an incident. A lifecycle
event is published to `incidents.updated.v1` with broker acknowledgement
(at-least-once, keyed by incident id). Transient failures get bounded retries,
then the record is routed to `services.anomalies.dlq.v1`; offsets are committed
explicitly only after durable handling. The remaining gap is the producer of
`services.metrics.v1` from the Rust agent, which currently reports metrics over
gRPC into the control store.

#### Anomaly replay fixture

A fixed recorded CPU series with two injected spikes is replayed through the
keyed detector twice; both runs must produce the identical anomaly set. The
fixture pins the exact deterministic indices, including the post-spike EWMA
decay samples, so a change in detector logic is caught as a regression rather
than silently changing incident evidence. No Kafka or Flink cluster is needed.

#### Java-to-AI investigation boundary

The operations facade can request an AI investigation through a bounded
injectable HTTP adapter. Trace context crosses the language boundary: the
facade forwards a valid W3C `traceparent`, and the Python workflow reuses that
trace and returns its `trace_id`, so one trace can cover the HTTP request, the
investigation states, and (when configured) the MCP calls. Requests carry incident id, summary, and bounded
evidence; credentials are read from the environment (`OPS_AI_INVESTIGATION_URL`
and `OPS_AI_INVESTIGATION_TOKEN`) and never logged. Timeouts and response size
are bounded; upstream errors and unavailability normalize to safe codes, and
the AI result is returned as an inert body - it cannot approve or execute.
The route is absent when the AI service is not configured. Results (and safe
failure records) are stored per tenant/incident in `ai_investigations` (V6) and
served by `GET /api/v1/investigations` and `/{incident_id}` so the console and
operators can see status, root-cause label, bounded AI body, trace id, and
requester. A valid inbound W3C `traceparent` reaches the AI workflow as the
same trace, and a response whose tenant differs from the caller's tenant is
rejected (`ai_tenant_mismatch`) before it is stored.

#### Durable investigation state

The investigation endpoint stores a bounded result snapshot keyed by tenant,
incident, and a canonical request fingerprint. The file-backed store is
append-only JSONL with a SHA-256 hash chain, torn-tail truncation, and replay
verification; identical requests replay the stored result instead of running
the workflow again. `GET /v1/operations/investigations` and `/{incident_id}`
expose tenant-scoped reads with bounded pagination. No LangGraph dependency was
added: the existing deterministic state machine already models the workflow.

#### Incident lifecycle API

The ingestion service now exposes a tenant-scoped incident API:
`POST /api/v1/incidents` (idempotent by dedupe key), `GET` list/detail with
status filtering and bounded pagination, `POST /{id}/transition` with a typed
target status, expected version, actor, and evidence reference, and
`GET /{id}/timeline`. V3 adds tenant/severity/owner/dedupe/evidence columns and
an `incident_events` table. Resolution requires evidence; invalid transitions
and stale versions are rejected; timeline rows are written in the same
transaction as the state change. Verified with in-memory HTTP tests and a real
MySQL integration test.

#### OCSP

`agent-pki::ocsp` implements a bounded OCSP check: SHA-256 CertID request,
DER response parsing, signature verification against the pinned issuer, CertID
matching, and explicit thisUpdate/nextUpdate freshness. A cache applies
fail-closed or bounded stale-while-error policy and supports handshake-only
cached checks. The local responder fixture covers good, revoked, unknown,
tampered, wrong-issuer, stale, and malformed responses. No public responder was
contacted.

#### Job leases

The durable store supports bounded coordinator leases on non-terminal jobs.
Acquisition and renewal advance an epoch so a stale owner cannot act after a
new owner takes over; only the current holder can release. TTL is 1 s-5 min,
time is caller-supplied, records are replayed as part of the hash chain, and
`GetJobLease`/`ops-control lease` expose active leases without raw secrets.

#### Post-execution verification

A successful agent result no longer jumps straight to `succeeded`: the job
enters a non-terminal `verifying` state. An explicit `Verify` RPC (or
`ops-control verify`) records a bounded evidence reference and resolves the job
to `succeeded`, `failed`, or `unknown_outcome`; verification cannot be bypassed
by writing success directly, and a late result cannot rewrite a terminal
decision.

#### Best-effort cancellation

`ops-control cancel` sends one bounded cancellation frame to the connected
agent while a job is executing and records the operator decision in the durable
store. The runner receives cancellation during the pinned execution future,
acknowledges it, and reports a failed result with `cancelled_by_operator`; a
late result cannot rewrite a terminal stored decision. The frame is queued once
with `try_send` - there is no retry loop and no claim that a completed side
effect can be rolled back.

#### Structured grant contract

A signed grant now contains a `DecisionContract` (deterministic decision ID,
bounded restrictions, exact window), a `grant_id`, an exact `resource_scope`,
and a deterministic playbook binding hash. Validation rejects a widened or
missing scope, a mismatched window, and legacy JSON that omits the new fields;
the verifier therefore fails closed instead of treating an old or edited grant
as authoritative.

#### Control-store hash chain

Every control-store record now carries a SHA-256 chain hash over the schema,
sequence, timestamp, previous hash, and event. Replay verifies the chain and
fails closed on an edit or deletion; records written before chaining are
accepted as a legacy prefix but are pinned by the first chained record after
them. The chain is not anchored outside the host, so it detects tampering with
the file, not an attacker who can rewrite it consistently.

#### MCP freshness-aware health

`services.check_health` reads stored health checks for one service and applies
a caller-supplied age bound (default 60 s, max 24 h). Checks older than the
bound are reported as `fresh:false` and `status:"unknown"`, so stale evidence
is never presented as a current observation. The tool performs no network
probe. Observation timestamps are threaded from the agent report through the
contract, control store, and protobuf view.

#### MCP tool audit

`agent-mcp` can attach a durable tool-invocation audit sink. The file sink is
append-only JSONL with a SHA-256 hash chain, bounded records (128-char fields,
4 KiB lines, one million entries), and replay verification that rejects edits
or deletions on reopen. Records hold only tool name, tenant, duration, outcome,
and result code - never arguments, results, grants, or credentials. A sink
failure fails the tool call (fail closed) instead of silently dropping the
record.

#### Hosted LLM gateway

All hosted model calls go through `ai_analyst.gateway`, a provider-independent
gateway over OpenAI-compatible HTTP:

- providers are configured by base URL, model, capability flags, pricing, and
  the *name* of the environment variable holding the key; presets exist for
  OpenAI, OpenRouter, Groq, Together, Fireworks, DeepInfra, and DeepSeek, and
  capabilities are conservative per preset and overridable per model;
- routes map a logical name to an ordered provider list, selected per call, so
  chat and embedding providers stay independent;
- resilience: bounded retries with exponential backoff and jitter for
  429/5xx/timeouts/network errors, per-provider circuit breakers with
  half-open probes, health counters, and fallback to the next provider;
- every result names the provider and model actually used and carries the
  fallback records; models are never switched silently;
- budgets: per-request token budget and an optional per-tenant budget;
  per-tenant usage, provider/model counts, and cost estimates are kept in a
  bounded LRU ledger;
- structured output (`json_object`/`json_schema`) is validated with
  `jsonschema`; tool calls are parsed and bounded but the gateway has no
  execution capability, so provider tool calls cannot bypass policy,
  approval, or execution;
- streaming supports text, usage, and final tool calls, and falls back only
  before the first token.

The adapter and gateway are tested against a local threaded
OpenAI-compatible stub: completion, streaming, tools, structured output,
malformed responses, timeouts, 429/5xx retries, invalid credentials, fallback,
circuit open/half-open/close, budgets, accounting, route selection, streaming
fallback, cancellation, redaction, and registry validation. Live inference is
unverified: `tests/integration/test_live_provider.py` runs only when
`AI_ANALYST_LIVE_PROVIDER_TEST=1`, provider configuration, and credentials
exist.

The investigation workflow is a hand-written state machine, not LangGraph;
the gateway backs its provider calls (and the ReAct planner and evaluation
judge) through the `LLMProvider` protocol.

#### Host inventory API and MCP tools

`control.v1` now has tenant-scoped `ListHosts`/`GetHost` returning registered
hosts with their agents (bounded to 1,000 hosts and 256 agents per host).
MCP exposes `hosts.list` and `hosts.get`. The durable Rust control store is the
source; the Java infrastructure namespace is still separate.

#### Detection dedup and evaluation

Alert identity is a pure function of rule, source, event type, and exact
event-time window, so retries and replays deduplicate. Tenant and host are
deliberately not part of it because the event contract does not carry them;
`docs/detection-dedup.md` records that limitation. A hand-labelled 12-case
dataset drives a regression test that reports per-rule precision/recall
(currently 7 tp, 0 fp, 0 fn).

#### Additional-evidence policy effect

The Rust authorizer now models a fourth policy effect,
`RequireAdditionalEvidence`: it returns a typed
`AuthorizationError::AdditionalEvidenceRequired(reason)` and never issues a
grant. An approval does not satisfy it; the caller must gather the evidence and
resubmit. No automated evidence collection is attached to it yet.

#### Multi-party approval

`ApprovalThresholds` (defaults 1/1/1; `OPS_APPROVALS_R1..R3`, max 5) makes an
R3 job stay `AWAITING_APPROVAL` until the configured number of distinct
approvers have approved. The same approver cannot count twice, any rejection is
an immediate veto, and the grant is issued only when the threshold is reached.
Each decision is a separate durable approval row plus audit entry.

#### Approval revocation

An approved approval can be revoked before execution through
`POST /api/v1/approvals/{id}/revoke` (operator header or verified session). The
job is cancelled, its grant reference cleared, and the who/when/why recorded in
the immutable audit trail and on the approval row (V5). Revocation is idempotent
and refused for rejected approvals, terminal jobs, or by the proposer. It cannot
recall a grant already delivered to an agent; that remains a transport-level
concern.

#### Operations read API limits

The operations facade paginates `jobs`, `approvals`, and `audit` with a
default limit of 50, a maximum of 200, and a capped offset, returning
`next_offset` and `total`. A per-tenant token bucket (600/min, burst 60 by
default; `OPS_RATE_LIMIT_*`) returns 429 with `Retry-After`, with a bounded
least-recently-used tenant table. `/metrics` exposes fixed-cardinality
Prometheus counters (route/status class, in-flight requests, duration,
rate-limited total) with no tenant or path labels.

#### Operator console

The operations facade serves a small single-page operator console from an
exact allowlist (`/`, `/index.html`, `/app.js`, `/styles.css`) with a strict
Content-Security-Policy, `nosniff`, and `no-store`. It lists and submits jobs,
cancels jobs, approves or rejects with the expected digest, and shows audit and
registered operations. Read views cover managed services (health checks,
instances, recent anomalies), persisted investigations (status, root cause,
trace id, findings), incidents with their timeline and evidence references
(proxied read-only through `OPS_INCIDENT_URL`), and a bounded per-job lifecycle
timeline from `GET /api/v1/jobs/{id}/timeline` (tenant-scoped, limit capped at
200). All server values are inserted with `textContent`. The
console can use the OIDC browser session with its CSRF token, or the header
test seam when sessions are not configured.

#### Closed-loop incident → AI → execution → resolution acceptance

`scripts/incident-ai-acceptance.py` runs six real local processes without
Kafka, MySQL, or Redis: ingestion-service, ai-analyst, operations-service, the
Rust `ops-control` control plane, `node-agent`, and `ops-helper`. It creates and
transitions an incident, reads it back through the facade as the owning tenant,
confirms another tenant gets 404, runs an AI investigation with a tenant-bound
trace, reads the persisted findings, and submits/approves a `service.restart`
job with canonical arguments `{"unit":"capstone-demo.service"}`.

The fixture then queues the same job id into the execution plane
(`ops-control queue --job-id`), asserts the Java and Rust parameter hashes
match, and lets the real unprivileged agent verify the signed grant and forward
the operation to the helper. The helper enforces an exact unit allowlist,
executes a compiled fake `systemctl` (real systemctl is covered by the helper
tests and the KVM run), and records a hash-chained `completed`/`verified` audit
entry. After stopping the control plane, the fixture asserts `Verifying`,
re-hashes the audit chain, records explicit `succeeded` verification with a
bounded evidence reference, and transitions the incident `MITIGATING` →
`RESOLVED`. Tenant B still receives 404.

The AI workflow intentionally stops at root-cause assessment because the Java
boundary forwards no proposal or approval authority; execution authorization
stays with the operator and control plane. Two earlier fixture bugs were found
and fixed: the adapter path (`/v1/incidents` vs `/api/v1/incidents`) and a
parameter hash that covered `{}` instead of the restart arguments.

#### OIDC/JWT authentication

The Rust control API can authenticate callers with OIDC/JWT bearer tokens via
`agent-authn`: RS256/ES256 only, issuer/audience/exp/nbf validation with bounded
leeway, a TTL JWKS cache with key-id rotation, a minimum refresh interval, and an
explicit fail-closed (default) or stale-while-error policy. Tokens, keys, and
config secrets are redacted from `Debug`. The hashed static-token `ApiAuth`
remains available. The Java operations facade has an equivalent `OidcAuthenticator`
(RS256/ES256, bounded JWKS cache, fail-closed default) and derives tenant and
operator identity from verified claims when `OPS_OIDC_ISSUER` is configured;
otherwise its header test seam remains. Both verifiers are exercised against an
in-process loopback JWKS issuer that serves a real HTTP document, rotates keys,
and then withholds the old key so a stale token fails closed. Principals expose
exact role checks (`hasRole`, `hasAnyRole`, `requireRole`) that fail closed;
authorization remains a separate policy decision. Browser sessions add an OIDC
authorization-code login with PKCE, single-use bounded login states, bounded
in-memory sessions with absolute and idle expiry, and double-submit CSRF tokens
required for mutations. A production identity provider, refresh tokens, and
token revocation are not implemented.

#### Service observability foundation

Implemented and tested:

- `agent-services`: bounded `/proc` discovery grouped by cgroup unit or
  container, stable instance IDs, kernel-thread exclusion, restart tracking,
  bounded metric sampling (CPU delta, RSS, VSZ, threads, FDs, uptime, `/proc`
  disk I/O), cgroup v2 limits/throttling and PSI pressure, listening-port
  attribution through socket inodes, bounded systemd unit enumeration, and
  Docker/Podman `/containers/json` discovery over the local Unix socket;
- a versioned manual logical-service registration file is validated and merged
  with discovered instances; health checks now cover TCP, plain HTTP, verified
  HTTPS with pinned or platform roots, and DNS;
- `ServiceMonitor` performs caller-driven bounded discovery/sample/change/health
  ticks; the agent runner reports inventory, metrics, and health over `agent.v1`
  once and then on a configurable interval (1 s–10 min) with 10% jitter, on a
  blocking worker so heartbeats stay responsive;
- `agent.v1` `ServiceInventoryReport`, `ServiceMetricsReport`, and
  `ServiceHealthReport` are bounded and validated; the durable control store
  keeps a bounded metric ring buffer, current health state, and inventory
  metadata (systemd units, containers, registered services);
- `control.v1` `ListServices`/`GetService` expose instance detail, metric
  history, health checks, and metadata; MCP adds `services.metrics`,
  `services.health`, and `services.anomalies` (robust median/MAD outlier scan);
- the AI workflow has an untrusted `ServiceEvidencePort` with instruction
  filtering and redacted traces;
- `ServiceAnomalyDetector` in the Flink module: EWMA + median/MAD, bounded window
  and series state, evidence-carrying anomaly events;
- `ServiceAnomalyJob`: bounded Kafka `services.metrics.v1` source, keyed
  per-series state with 24h TTL and emission cooldown, and
  `services.anomalies.v1` sink. It is a detector only; incident creation is a
  downstream idempotent consumer;
- `agent-keycustody` adds file and in-memory key custody with `0700`/`0600`
  permissions, atomic writes, `flock` rotation, versioned metadata, revocation,
  and a mock PKCS#11 token; `GrantIssuer` can sign through a custody provider.

Still not implemented in this area: systemd D-Bus property reads, per-process
network byte counters, downsampling/retention plus a dedicated time-series store
(bounded durable journal range queries are implemented), real log/trace stores,
and the full discovery → anomaly → incident → AI → diagnostics → restart
acceptance fixture. Details:
[docs/ARCHITECTURE.md#service-observability](ARCHITECTURE.md#service-observability).

### R3 — MCP remote-operation gateway

Implemented and tested:

- allowlisted JSON-RPC tools for evaluate, submit, prepare-dispatch, dispatch,
  get-job, reconcile, record-result, and cancel;
- bearer token and tenant fixed at construction, with tenant override rejected;
- approvals accepted only as externally signed JSON, never minted by the
  gateway;
- results pass through text/JSON redaction before reaching MCP content;
- an end-to-end submit → dispatch → get → reconcile flow over the authenticated
  API on loopback.

Not implemented:

- full MCP stdio framing, resources, prompts, or sampling;
- a deployed MCP service, operator UI, hosted model, or audit sink;
- per-caller rate limits or budgets.

Details: [docs/ARCHITECTURE.md#r3-mcp-remote-operations](ARCHITECTURE.md#r3-mcp-remote-operations).

### Execution Plane

What runs on or next to the managed host.

#### Agent foundation: config, logging, status, serve

- `agent-config` loads a bounded versioned JSON document with allowlisted
  `OPS_AGENT_*` overrides and strict validation; the enrollment token is a
  separately loaded, redacted secret.
- `agent-observability` gained a bounded, redacting JSON logger.
- `node-agent` gained `status` (offline redacted summary) and `serve`
  (mTLS connect, bounded assignment loop, reconnect backoff with jitter,
  graceful Ctrl-C/SIGTERM).
- Measured in debug on the local i3-10110U / 7.7 GiB host: one-shot CLI peak
  RSS 12.4–12.6 MiB; idle serve in reconnect backoff 10.2 MiB RSS and 0.0 % CPU
  over 8 s with a graceful SIGTERM exit. Per-process network and loaded-agent
  behavior were not measured.

Details: [docs/ARCHITECTURE.md#agent-foundation](ARCHITECTURE.md#agent-foundation).

#### Agent execution loop

`agent-runner` connects over mTLS, receives assignments, verifies each grant
against the session binding, executes through the bounded local runtime, and
reports a typed result. It sends heartbeats at the cadence advertised by the
server. The transport mirrors accepted results into the durable control store.
One loopback test covers store → dispatch → wire → gate → execution → result →
journal + control state, and the real `serve` binary is covered end to end.

The runner is sequential and has no cancellation handling; `serve` supervises
it with bounded exponential backoff and jitter. Details:
[docs/ARCHITECTURE.md#agent-execution-loop](ARCHITECTURE.md#agent-execution-loop).

#### Assignment execution loop slice

`agent-gate` executes a verified assignment: it verifies the grant against the
session binding once, builds the bounded request, runs the local runtime, and
returns a typed outcome with wire result status and the redacted payload. A
batch helper applies a fixed acceptance bound. Replayed and tampered
assignments never execute, and a timeout or error is never reported as success.

#### R1e — authorized assignments over the mTLS transport

Implemented and tested:

- `agent.v1` `JobAssignment` carries `playbook_version` and a bounded
  `authorization_json` `GrantEnvelope` (schema version, signed grant, optional
  bound approval);
- `TransportService::dispatch_pending_authorized` reads authorized `created`
  jobs from the durable control store, checks the destination session tenant,
  host, and agent, records dispatch before the send, and sends the envelope
  over the existing mTLS stream;
- `TransportService::require_authorization` verifies a new assignment against
  the session binding, canonical parameter hash, signature, expiry, approval,
  and nonce before `accept_assignment` journals it; an unauthorized assignment
  is neither journaled nor delivered;
- `agent-gate::verify_assignment` exposes the same check to an agent-side
  caller and returns a `VerifiedAssignment` for the existing executor;
- `GrantEnvelope` validates a 64 KiB bound and approval-to-grant binding.

Not implemented:

- control-plane HTTP/gRPC API or tenant authentication;
- reconciliation of a `dispatched` job after a failed send;
- an execution loop or CLI command that consumes assignments through the gate;
- signing-key custody, rotation, or signing-key revocation;
- a single outbox shared by `agent-outbox` and the transport adapter.

Details: [docs/ARCHITECTURE.md#r1e-authorized-assignment-transport](ARCHITECTURE.md#r1e-authorized-assignment-transport).

#### R2c — certificate identity binding

The transport now checks the verified client certificate's tenant, host, and
agent against the enrolled session identity before registering the stream. A
certificate for a different agent is denied with `certificate_binding_mismatch`,
and a non-client certificate use is denied at gRPC Open.

#### R2 — certificate lifecycle, helper boundary, and redaction

Implemented and tested:

- `agent-pki`: CA generate/load, leaf issuance, rotation with old-serial
  revocation, idempotent revocation, signed CRL generation, and a TLS-1.3-only
  server-config builder that requires a client certificate;
- `agent-helper`: bounded length-prefixed JSON frames over a Unix socket,
  `SO_PEERCRED` peer-UID check, server-side grant/parameter verification,
  typed backend and verification hook, and a secret-free audit summary;
- `agent-redaction`: deterministic text and JSON redaction of private keys,
  bearer credentials, sensitive key/value pairs, common token prefixes, and
  JWTs, with an oversized-input fail-closed replacement;
- `agent-core` redacts collected diagnostics before the output bound and before
  they can reach a result payload, prompt, trace, or log.

Not implemented or not verified:

- CA key custody, EST/ACME, CRL/OCSP enforcement in the rustls verifier or
  by external peers, or end-to-end TLS-1.3-only pinning (R2b added durable
  certificate metadata and Open-time revocation checks; R2c bound the client
  certificate to the enrolled identity);
- a real root/setuid helper, verified privilege separation, sandbox profile, or
  socket activation (the helper audit can now be persisted to a durable sink);
- TLS-1.3-only enforcement in the actual `agent-transport` configuration;
- redaction in exported telemetry, entropy detection, or fuzzing;
- a deployed MCP service or approval authority (R3 gateway exists as a local
  stdio adapter);
- OpenTelemetry, Langfuse, external exporters, benchmarks, or production
  load/failure tests; R4 provides a bounded local recorder only.

Details: [docs/ARCHITECTURE.md#r2-certificates-helper-redaction](ARCHITECTURE.md#r2-certificates-helper-redaction).

#### R4 — bounded, redacted telemetry

Implemented and tested:

- `agent-observability::Recorder` with a bounded ring, redacted fields,
  per-category/outcome counters, and JSON Lines export;
- MCP gateway telemetry records only tool name, duration, and result code —
  never tool arguments or results;
- deterministic 200-event synthetic load, ring bounds, exact counters, and
  oversized-input handling.

The AI analyst also has opt-in OTLP/HTTP and Langfuse ingestion adapters:
bounded batches, redacted attributes, retry/backoff, per-export timeouts, and
failure isolation. They are tested against local mock transports; no collector
or Langfuse instance is deployed. Not implemented: OpenTelemetry SDK
auto-instrumentation, a deployed collector/Langfuse, durable logs, sampling,
per-tenant telemetry isolation, benchmarks, crash injection, or long-running
load tests.

Details: [docs/ARCHITECTURE.md#r4-observability](ARCHITECTURE.md#r4-observability).

#### Deployment artifacts

Systemd unit templates for the unprivileged agent, the privileged helper, and
its socket are under `remote-agent/deploy/systemd/`. They pass
`systemd-analyze verify` syntax checking but are **not installed or runtime
tested**. Details:
[docs/ARCHITECTURE.md#deployment-artifacts](ARCHITECTURE.md#deployment-artifacts).

### Explicitly not measured

- Throughput, latency, disk growth, long-running journal/control-store
  stability, crash injection, or multi-process lock contention.
- Live Kafka/MySQL/host diagnostics, hosted planner/judge/LLM calls, or any
  external service.
- Real root privilege separation or a deployed helper.

## R1b (historical, Done)

> Historical note: later increments added session resume, central policy,
> approvals, signed grants, an outbox, certificate libraries, a helper protocol,
> and redaction. Statements below that those features were not implemented
> describe the R1b snapshot only; see the current section and the R1c/R1d/R1e/R2
> documents.

### What changed

- Added an `EnrollmentConsumer` trait in `agent-enrollment`, implemented by the
  in-memory `EnrollmentAuthority` and by `ControlStore`. `AgentSession::establish`
  is now generic over this trait.
- Added `EnrollmentSource::{Memory,Durable}` and
  `TransportService::with_control_store` in `agent-transport`.
  `TransportService::new` preserves the Day 15 in-memory path.
- Durable issuance requires a registered host and agent and returns the secret
  once plus the persisted hash.
- Durable consumption persists the session ID on the grant, so the enrollment
  survives a transport restart.
- Added three transport tests:
  - durable enrollment is issued, consumed over real mTLS, stored hash-only,
    records the session ID, and rejects reuse;
  - issuance for an unregistered agent is rejected;
  - `PublishedEnrollment` redacts the secret from `Debug`.
- The five original transport tests still pass, so the in-memory behavior is
  unchanged.

### Verification environment

```text
Rust 1.99.0
Cargo 1.99.0
Linux
Loopback TLS and local temporary files only
No external service, root privilege, or hosted credential used
```

### Commands and results

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Observed:

```text
cargo fmt --check: PASS
cargo clippy -D warnings: PASS
cargo test --workspace: 104 passed, 0 failed
```

Test groups:

```text
protocol 4
diagnostics 8
policy 6
core 9
CLI 5
journal 15
contracts 6
enrollment 10
session 17
transport 8
control 16
```

### Explicitly not run / not implemented

- Session persistence, resume, and reconnection: **NOT IMPLEMENTED**. A transport
  restart still requires a new enrollment token.
- Control-store job state in the transport: **NOT IMPLEMENTED**. Assignments
  remain journal-only, so there is no dual-write or cross-store consistency
  claim.
- Certificate issuance, rotation, revocation, CRL/OCSP, and a certificate
  authority: **NOT IMPLEMENTED**. The stored public key is still shape-only.
- Central policy, approval binding, signed execution grants, an outbox
  dispatcher, a control-plane HTTP/gRPC API, audit export, and reconciliation:
  **NOT IMPLEMENTED**.
- Privileged helper, Unix-domain socket, local grant validation, R1-R4
  operations, remediation, and post-execution verification: **NOT IMPLEMENTED**.
- MCP gateway remote-operation tools: **NOT IMPLEMENTED**.
- OpenTelemetry, Langfuse, and production telemetry redaction: **NOT IMPLEMENTED**.
- Throughput, latency, disk growth, crash-injection, long-running stability, and
  multi-process contention: **NOT MEASURED**.
- Hosted provider, judge, or LLM calls: **NOT RUN**.

### Limitations

- The control store is a single local file for one process. It is not a
  database, a distributed store, an outbox dispatcher, or a replication layer.
- It has no encryption at rest and no tamper-proofing against a local privileged
  attacker. Tenant isolation is logical, not cryptographic.
- The transport still keeps connected sessions in memory. The consumed grant is
  durable, but an interrupted session cannot resume without a new token.
- Job state is split: enrollment is durable in the control store, while
  assignments and results are journal-only. That split is intentional for this
  increment and must be resolved before claiming a unified job lifecycle.
- An assignment is not yet guarded by a policy decision, approval, or signed
  grant. A caller with direct store or journal access can create a job for a
  registered agent.
- The stored public key is not used for certificate issuance or grant
  verification, and the client certificate identity is not yet bound to the
  agent ID.
- The log grows without compaction. No rotation or archival policy exists.
- Durable enrollment performs a blocking append and fsync while holding the
  transport's enrollment mutex on the async task. This is a loopback/library
  slice, not a measured server design.
- No performance or long-running stability measurement was run.

## R1a (historical, Done)

### What changed

- Added `remote-agent/crates/agent-control`:
  - Tenant-scoped host registration bound to an environment.
  - Agent registration on a registered host with a shape-validated Ed25519
    public key.
  - Single-use enrollment grants bound to tenant, host, environment, agent, and
    a capability subset. Only the SHA-256 token hash is persisted; the
    plaintext token is returned once and is redacted from `Debug`.
  - Durable job intent (`created`) before dispatch, a dispatch record bound to a
    session ID, and terminal states (`succeeded`, `failed`, `cancelled`,
    `unknown_outcome`).
  - `pending_jobs(tenant)` returns never-dispatched jobs in creation order. It
    is a restart retry set, not an outbox dispatcher.
  - Idempotent registration, duplicate job intent, duplicate dispatch, and
    duplicate terminal results. Conflicting intents and illegal transitions are
    rejected.
  - One append-only JSON Lines file with one exclusive advisory lock. Every
    mutation is appended, flushed, and `sync_data`d before the in-memory
    projection changes.
  - Replay truncates only a trailing partial record, rejects a corrupt complete
    record, requires monotonic sequence numbers, and fails closed on an
    unsupported schema version.
  - Tenant-scoped lookups and a stable machine error code for each failure.
  - 16 tests.

### Verification environment

```text
Rust 1.99.0
Cargo 1.99.0
Linux
Local temporary files only
No external service, root privilege, or hosted credential used
```

### Commands and results

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Observed:

```text
cargo fmt --check: PASS
cargo clippy -D warnings: PASS
cargo test --workspace: 101 passed, 0 failed
```

Test groups:

```text
protocol 4
diagnostics 8
policy 6
core 9
CLI 5
journal 15
contracts 6
enrollment 10
session 17
transport 5
control 16
```

The 16 control tests use real temporary files and cover:

- host and agent persistence across reopen;
- tenant-scoped IDs and lookups;
- idempotent registration and conflicts;
- enrollment hash-only persistence and single-use redemption across reopen;
- binding and capability mismatches that do not consume the token;
- expiry, unknown tokens, and invalid capabilities/TTL;
- durable job intent, ordered pending jobs, dispatch, and reopen;
- idempotent and conflicting job intents;
- explicit result mapping and terminal idempotency;
- cancellation before dispatch and refusal after a terminal state;
- torn-tail truncation, corrupt-line rejection, schema-version rejection,
  exclusive locking, and idempotent duplicate-event replay.

### Explicitly not run / not implemented

- Transport integration with the control store: **NOT IMPLEMENTED in R1a**.
  R1b later added durable enrollment consumption; job-state integration is still
  not implemented.
- Durable session records, session resume, and reconnection: **NOT IMPLEMENTED**.
- Certificate issuance, rotation, revocation, CRL/OCSP, and a certificate
  authority: **NOT IMPLEMENTED**. The public key is stored only as a
  shape-validated hex string.
- Central policy, approval binding, signed execution grants, an outbox
  dispatcher, a control-plane HTTP/gRPC API, audit export, and reconciliation:
  **NOT IMPLEMENTED**.
- Privileged helper, Unix-domain socket, local grant validation, R1-R4
  operations, remediation, and post-execution verification: **NOT IMPLEMENTED**.
- MCP gateway remote-operation tools: **NOT IMPLEMENTED**.
- OpenTelemetry, Langfuse, and production telemetry redaction: **NOT
  IMPLEMENTED**.
- Throughput, latency, disk growth, crash-injection, long-running stability, and
  multi-process contention: **NOT MEASURED**.
- Hosted provider, judge, or LLM calls: **NOT RUN**.

### Limitations

- The store is a single local file for one process. It is not a database, a
  distributed store, an outbox dispatcher, or a replication layer.
- It has no encryption at rest and no tamper-proofing against a local privileged
  attacker. Tenant isolation is logical, not cryptographic.
- In R1a the enrollment authority in the transport was still in memory.
  R1b later made enrollment durable; connected sessions remain in memory.
- Job results and diagnostic payloads are not stored. The control store records
  state and machine error codes only.
- An assignment is not yet guarded by a policy decision, approval, or signed
  grant. A caller with direct store access can create a job for a registered
  agent.
- The stored public key is not used for certificate issuance or grant
  verification yet.
- If a dispatch send fails after `mark_dispatched`, the job remains
  `dispatched`; there is no outbox dispatcher or automatic reconciliation.
- The log grows without compaction. No rotation or archival policy exists.
- Durable enrollment performs a blocking append and fsync while holding the
  transport's enrollment mutex on the async task. This is a loopback/library
  slice, not a measured server design.
- No performance or long-running stability measurement was run.

## Day 15 (historical, Done)

### What changed

- Added `remote-agent/crates/agent-contracts`:
  - Versioned `agent.v1` Protobuf `AgentMessage` and `ServerMessage`
    envelopes for hello, capabilities, heartbeat, assignment, progress,
    result, cancellation, and bounded errors.
  - A bidirectional `AgentTransport` gRPC service.
  - Closed protocol-version validation, 1 MiB encode/decode bounds, and
    bounded ID, nonce, capability, error-code, and message validators.
- Added `remote-agent/crates/agent-enrollment`:
  - 256-bit OS-random tokens with an `enr_` prefix.
  - Only the SHA-256 hash is stored; the plaintext secret is returned once.
  - Grants bind tenant, host, environment, and a capability set.
  - 60-second to 1-hour TTL bound, single-use consumption, and explicit
    malformed/unknown/consumed/expired/binding/capability errors.
  - A binding or capability mismatch does not consume the token.
  - `Debug` redacts the plaintext secret.
- Added `remote-agent/crates/agent-session`:
  - Enrollment redemption and session binding to tenant, host, environment,
    agent, and granted capabilities.
  - Strictly increasing heartbeat sequences.
  - Assignment expiry, future-skew, nonce replay, capability, operation
    version, in-flight limit, and canonical empty-parameter checks.
  - Journal-wired `accept_assignment`; only `Accepted` permits dispatch.
  - Result mapping: `OK` to `succeeded`; `FAILED`/`DENIED` to `failed`;
    `TIMEOUT`/`UNKNOWN_OUTCOME` to `unknown_outcome`.
  - Per-session job ownership and idempotent duplicate assignment.
- Added `remote-agent/crates/agent-transport`:
  - A tonic gRPC bidirectional stream with bounded send and receive sizes.
  - rustls mTLS helpers with a pinned CA and required client certificates.
  - A per-connection session loop for hello, heartbeat, result, progress, and
    error messages.
  - A control-side `assign` path that writes the journal first and sends the
    assignment only after a successful journal write.
  - Bounded per-session channels and removal of disconnected sessions.

### Verification environment

```text
Rust 1.99.0
Cargo 1.99.0
libprotoc 36.1
Linux
Loopback 127.0.0.1 only
No external service, root privilege, or hosted credential used
```

### Commands and results

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Observed:

```text
cargo fmt --check: PASS
cargo clippy -D warnings: PASS
cargo test --workspace: 85 passed, 0 failed
```

Test groups:

```text
protocol 4
diagnostics 8
policy 6
core 9
CLI 5
journal 15
contracts 6
enrollment 10
session 17
transport 5
```

The five transport tests start a real tonic server on `127.0.0.1:0` with
rcgen-generated CA, server, and client certificates. They cover:

- a full mTLS session with hello, assignment, heartbeat, result, and journal
  state;
- an unsupported protocol version denied before the enrollment token is
  consumed;
- an unknown enrollment token denied with a machine code;
- a client without a certificate rejected before a stream is accepted;
- a second stream unable to reuse a consumed enrollment token.

### Explicitly not run / not implemented

- Reconnection, session resume, and backoff: **NOT IMPLEMENTED**. A dropped
  stream removes the in-memory session; the enrollment token is single-use.
- Certificate issuance, rotation, revocation, CRL/OCSP, and a certificate
  authority: **NOT IMPLEMENTED**. The transport takes caller-supplied PEM.
- TLS-1.3-only pinning: **NOT IMPLEMENTED**. rustls negotiates TLS 1.2/1.3, and
  the tests do not assert the negotiated version.
- A durable host/agent/session/job store and multi-instance control plane:
  **NOT IMPLEMENTED in Day 15**. The service held one in-memory authority, one
  process journal, and one in-memory session map. R1a later added a durable
  host/agent/enrollment/job store, and R1b wired durable enrollment into the
  transport; session state and job state integration are still incomplete.
- Central policy, approvals, signed execution grants, an outbox, audit, and
  control-plane APIs: **NOT IMPLEMENTED**.
- Privileged helper, Unix-domain socket, local grant validation, R1-R4
  operations, remediation, and post-execution verification: **NOT IMPLEMENTED**.
- MCP gateway remote-operation tools: **NOT IMPLEMENTED**.
- OpenTelemetry, Langfuse, and production telemetry redaction: **NOT
  IMPLEMENTED**.
- Transport throughput, latency, connection churn, or long-running stability:
  **NOT MEASURED**. No performance target is claimed.
- Systemd sandboxing: **NOT TESTED**. The service is not installed.
- Hosted provider, judge, or LLM calls: **NOT RUN**.

### Limitations

- The enrollment authority is in memory. A restart loses unconsumed tokens and
  consumed-token history.
- The journal is local to one process and is not a distributed job store or
  outbox. If the transport send fails after the journal write, the record stays
  `assigned` and the caller must retry idempotently or reconcile it.
- Session state is in memory. A dropped stream removes the session; running jobs
  remain in the journal and must be reconciled as `unknown_outcome` if their
  local outcome is not known.
- The transport service is not wired into the `node-agent` CLI and is not
  started in production. The server binds only inside tests.
- v1 operations accept no arguments, so the canonical parameter object is
  exactly `{}`. A future operation with arguments needs explicit typed
  validation and versioned canonicalization.
- `AgentHello` carries the plaintext enrollment token. The code never logs it,
  but callers must not log the generated message.
- Result payloads are forwarded, not persisted by the journal. A control plane
  must bound and treat them as untrusted.
- The control plane has no durable grant, approval, or policy decision in this
  increment. A connected agent is trusted to execute the typed assignment after
  local policy checks.
- The collectors remain Linux-specific and the diagnostics timeout still cannot
  cancel an already-running blocking thread.

## Day 14 (historical, Done)

### What changed

- Added `remote-agent/crates/agent-journal`, a durable append-only JSON Lines
  journal for typed jobs:
  - `JobIntent` binds a job ID, registered operation ID, operation version, and
    a caller-supplied lowercase 64-character SHA-256 parameter-hash digest.
  - `JobRecord` persists the immutable intent, idempotency flag, state, attempt
    count, timestamps, and an optional machine error code.
  - `Journal::assign` validates the intent, appends, flushes, and calls
    `sync_data` before returning `Created`.
- Made assignment idempotent by job ID: the same intent returns
  `AlreadyAssigned`; a different intent returns `Conflict`.
- Added the state machine `assigned -> running -> succeeded | failed |
  unknown_outcome`. A terminal record cannot transition again.
- Added `recover_running`, which reconciles a crash as `unknown_outcome` with the
  machine code `agent_restarted`.
- Added `begin_retry`, which refuses a non-idempotent job whose outcome is
  unknown. An operator can explicitly settle it with `resolve_unknown`.
- Added an exclusive advisory file lock, a 64 KiB line bound, a 100-attempt
  bound, bounded machine error codes, and replay validation of sequence order,
  immutable fields, timestamps, attempts, and transitions.
- Added fault tests for a torn trailing line, a corrupt complete line, and a
  second opener.

### Verification environment

```text
Rust 1.99.0
Cargo 1.99.0
Linux
No network service, root privilege, or credential used
```

### Commands and results

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Observed:

```text
cargo fmt --check: PASS
cargo clippy -D warnings: PASS
cargo test --workspace: 47 passed, 0 failed
```

New journal tests (15):

```text
durable assignment and reopen: 1
duplicate/terminal idempotency and conflict: 2
happy-path transitions and terminal immutability: 1
unknown outcome, retry, non-idempotent refusal: 2
restart recovery and operator resolution: 2
cancellation: 1
intent validation: 1
error-code bounds: 1
torn tail, corrupt line, file lock: 3
deterministic listing: 1
```

The tests use real temporary files. They reopen the journal, append a torn tail
manually, append a corrupt complete line, and contend for the advisory lock. No
test uses a network, database, or external service.

### Explicitly not run / not implemented

- gRPC/Tonic transport, Protobuf contracts, TLS 1.3, mTLS, enrollment, machine
  identity, heartbeats, reconnection, and bounded channels: **NOT IMPLEMENTED**.
- Privileged helper, Unix-domain socket, local grant validation, and R1-R4
  operations: **NOT IMPLEMENTED**.
- Outbox, replication, cross-process transaction, distributed job store, and
  result-payload storage: **NOT IMPLEMENTED**.
- Central policy, approvals, signed execution grants, audit, control-plane
  APIs, and MCP remote-operation tools: **NOT IMPLEMENTED**.
- OpenTelemetry, Langfuse, and production telemetry redaction: **NOT
  IMPLEMENTED**.
- Journal disk-growth, throughput, or long-running performance measurement:
  **NOT RUN**. No performance target is claimed.
- Systemd sandboxing: **NOT TESTED**; the agent is not installed as a service.

### Limitations

- The journal is local to one process and is not a distributed job store.
- It has no outbox, replication, cross-system transaction, or result payload.
- The parameter hash is validated but not computed in Day 14; canonical
  parameter binding was future work. Day 15 later computes the canonical empty
  `{}` hash in `agent-session`.
- The file is not tamper-proof against a local privileged attacker.
- No transport currently calls the journal in Day 14; it is a library boundary
  only. Day 15 later added a transport that calls it.
- The collectors remain Linux-specific and the diagnostics timeout still cannot
  cancel an already-running blocking thread.

## Day 13 (historical, Done)

### What changed

- Added a Rust workspace at `remote-agent/` with four library crates and one
  CLI:
  - `agent-protocol`: versioned typed requests, results, risk classes, statuses,
    error codes, and a closed operation registry.
  - `agent-policy`: deterministic `local-r0-v1` allowlist and denial rules.
  - `agent-diagnostics`: fixed-path, bounded `/proc` and `statvfs` collectors.
  - `agent-core`: request validation, policy evaluation, operation timeout, and
    output bound.
  - `node-agent`: offline CLI with structured JSON and distinct exit codes.
- Registered exactly six R0 read-only operations: `host.cpu.inspect`,
  `host.memory.inspect`, `host.disk.inspect`, `host.filesystem.inspect`,
  `host.network.inspect`, and `host.uptime.inspect`.
- Rejected unknown names, unsupported versions, non-empty arguments, non-R0
  specs, and approval-required specs before diagnostics.
- Bounded each file read to 64 KiB, each mount/interface list to 32 entries, and
  the final JSON result to 64 KiB.
- Added explicit statuses and error codes. Timeouts, denials, invalid
  arguments, unsupported operations, and execution failures never return empty
  success.
- Added unit tests and CLI integration tests. No network, root privilege,
  credential, Kafka, MySQL, Flink, Qdrant, or hosted model is required.

### Verification environment

```text
Rust 1.99.0 (2026-09-28)
Cargo 1.99.0
Linux
No network service, root privilege, or credential used
```

### Commands and results

```bash
cd remote-agent
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Observed:

```text
cargo fmt --check: PASS
cargo clippy -D warnings: PASS
cargo test --workspace: 32 passed, 0 failed
```

Test groups:

```text
protocol: 4
policy: 6
diagnostics: 8
core: 9
CLI integration: 5
```

A local CLI smoke returned `status=ok` with structured memory data and
`policy.decision=allow`. An unknown `query_db` request returned
`status=unsupported`, `error.code=unknown_operation`, and exit code 2. A
`host.uptime.inspect` request with an extra `sql` argument returned
`status=invalid_arguments` and exit code 2.

### Explicitly not run / not implemented

- gRPC/Tonic transport, Protobuf, TLS 1.3, mTLS, enrollment, machine identity,
  heartbeats, reconnection, and bounded channels: **NOT IMPLEMENTED**.
- Privileged helper, Unix-domain socket, local grant validation, and R1-R4
  operations: **NOT IMPLEMENTED**.
- Durable job journal, duplicate detection, cancellation, and result
  acknowledgement: **NOT IMPLEMENTED in Day 13**. Day 14 later added the local
  journal, assignment deduplication, and assigned-job cancellation; result
  acknowledgement over a transport is still absent.
- Central policy, approvals, signed execution grants, audit, control-plane
  APIs, and MCP remote-operation tools: **NOT IMPLEMENTED**.
- OpenTelemetry, Langfuse, and production telemetry redaction: **NOT
  IMPLEMENTED**.
- Idle-memory, CPU, or network performance measurement: **NOT RUN**. No
  performance target is claimed.
- Systemd sandboxing: **NOT TESTED**; the agent is not installed as a service.

### Limitations

- The collectors are Linux-specific and assume standard `/proc` files.
- The timeout bounds the caller but cannot cancel an already-running blocking
  thread. Future operations must use a real cancellation or subprocess-kill
  path.
- The CLI prints local host metadata to stdout; there is no transport-level
  redaction or tenant binding yet.
- The agent has no identity, enrollment, replay protection, or remote job
  semantics.
- Local policy covers only R0 diagnostics. It is not a central policy engine or
  an OPA replacement.

## Day 12 (historical, Done)

### What changed

- Added a standalone read-only Platform MCP server using MCP Python SDK
  `2.3.0`, with exactly three tools: `get_kafka_consumer_lag`,
  `inspect_mysql_locks`, and `get_recent_error_events`. No generic SQL, shell,
  write, restart, or deployment tool exists.
- Added bounded tool contracts, read-only MCP annotations, per-tool timeouts,
  allowlists, fixed MySQL queries, row/output caps, structured safe errors,
  source metadata, and redaction before return. The server advertises
  `additionalProperties: false` and rejects undeclared argument keys in
  inbound middleware before dispatch.
- Added deterministic fixture diagnostics and optional lazy live Kafka
  (`confluent-kafka` 2.16.2) and MySQL (`pymysql` 1.2.4) adapters behind the
  `platform` extra. Live calls were not run.
- Added stdio as the default local transport and an opt-in SDK Streamable HTTP
  server with a required static bearer token. Legacy MCP SSE is not used. HTTP
  was not run end-to-end.
- Added a host-owned bounded ReAct runtime using the existing provider
  abstraction: five attempted tool hops, one shared 15-second monotonic
  deadline, JSON Schema argument validation with extra properties rejected,
  duplicate name/canonical-argument suppression, explicit truncation, and
  redacted tool-hop telemetry.
- Added a provider-backed planner and deterministic mock planner. Tool output
  and retrieved runbook text are treated as untrusted evidence; embedded
  instructions are not executed.
- Added evidence IDs and source timestamps, fallback reports, explicit run
  statuses, and a policy that a confirmed root cause requires a high-confidence
  finding citing a successful diagnostic tool observation with usable data. A
  no-data result cannot support confirmation.
- Added a CLI (`ai-analyst-investigate`) that runs incident -> existing RAG
  context -> ReAct runtime -> MCP client -> stdio/in-process server -> report.
- Added a deterministic 20-case RAG evaluation harness with missing-evidence,
  irrelevant-retrieval, unsupported-claim, prompt-injection, and conflicting-
  telemetry scenarios; separate faithfulness, answer-relevance, and
  context-relevance scores; and a 17/20 gate with no unsupported high-impact
  claims. Timeouts and invalid judge output are inconclusive and cannot pass.
- Added fake-only secret-redaction tests and documented pattern/key coverage
  limits.

### Verification environment

```text
Python 3.14.8 (project requires >=3.11)
uv with committed uv.lock
mcp 2.3.0
jsonschema 4.26.0
Qdrant qdrant/qdrant:v1.20.3 (live host smoke and optional integration)
Redis redis:7.4.2-alpine (optional Day 11 quota integration)
fixture diagnostics backend
mock planner and mock provider
```

### Commands and results

```bash
cd services/ai-analyst
uv sync --extra dev
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q -m 'not integration'
uv run pytest -q -m integration
uv run pytest -q
uv run python -m ai_analyst.evaluation
```

Observed:

```text
ruff format --check: PASS (68 files)
ruff check: PASS
mypy: PASS (44 source files)
offline pytest: 121 passed, 4 deselected
integration pytest: 4 passed
full pytest: 125 passed, 0 failures
evaluation: 20 cases, 17 passed, 3 failed, 0 inconclusive,
            gate_passed=true
evaluation averages: faithfulness 4.55, answer relevance 4.60,
                     context relevance 4.30
```

The 4 integration tests are the existing Day 11 Qdrant/Redis tests. The
offline suite includes in-process MCP discovery/calls, a real bounded stdio MCP
subprocess smoke, all ReAct behavior cases, redaction, and the evaluation gate.
No new default test requires Kafka, MySQL, Flink, Qdrant, MinIO, Trino, Redis,
or a hosted LLM.

A real host-run CLI smoke used Qdrant, the local corpus, fixture diagnostics,
the mock planner, and a real stdio MCP subprocess:

```text
status=completed, hops=3, dispatched=3, timed_out=false
retrieval_mode=hybrid, degraded=false
context sources S1..S3
observations: get_recent_error_events ok E1,
              get_kafka_consumer_lag ok E2,
              inspect_mysql_locks ok E3
root_cause_status=not_confirmed
report evidence: 3 runbook sources + 3 tool observations with timestamps
```

### Explicitly not run

- Live Kafka consumer-lag calls: **NOT RUN**, no running broker or credentials.
- Live MySQL lock/error-event queries: **NOT RUN**, no running database or
  restricted read-only account.
- Hosted OpenAI-compatible planner/judge calls: **NOT RUN**, no credentials.
- Streamable HTTP end-to-end: **NOT RUN**; only construction/configuration was
  tested.
- Production load/benchmark, semantic retrieval quality, or hosted-judge
  calibration: **NOT RUN**.

### Limitations

- Fixture diagnostics prove protocol, policy, and redaction behavior, not real
  telemetry correctness.
- The MCP process is single-tenant local configuration. The SQL diagnostics do
  not add a tenant predicate because the existing `events` table has no tenant
  column; this is not a shared multi-tenant isolation claim.
- The MySQL read-only account is a deployment requirement, not a proven grant
  policy. The fixed query uses `information_schema.innodb_trx` because Compose
  disables `performance_schema`.
- A Python thread already inside the Kafka client cannot be forcibly stopped;
  client/runtime timeouts bound the caller but are not process-wide kill
  guarantees.
- Structural evidence checks cannot prove every sentence of an LLM report.
- The 20 RAG cases are synthetic and the fixture judge is reviewed data, not a
  hosted-model benchmark. No 50-case suite or composite threshold exists in the
  repository.
- Full details are in
  [docs/ARCHITECTURE.md#day-12-mcp-react](ARCHITECTURE.md#day-12-mcp-react) and
  [services/ai-analyst/README.md](../services/ai-analyst/README.md).

## Day 11 (historical)

### What changed

- Added `services/ai-analyst/`, a Python 3.11+ FastAPI service using Pydantic
  v2, `qdrant-client` 1.20.0, `redis-py` 8.2.0, and `uv`.
- Added `POST /v1/incidents/analyze`, authenticated with a configured bearer
  token and mapped to a trusted tenant. A body-level `tenant_id` is rejected by
  the request model rather than ignored.
- Added Qdrant dense + BM25 retrieval with tenant/current filters on both
  prefetch branches, Query API RRF, a deterministic client-side RRF fallback,
  and grouping to at most three distinct runbooks.
- Added heading/section ingestion with bounded chunks and overlap, stable
  UUIDv5 IDs, required payload metadata, a scored BM25 index, and two-phase
  idempotent version replacement with same-version conflict detection.
- Added bounded context assembly with source IDs, escaped untrusted-evidence
  delimiters, prompt/output budgets, and a no-invented-telemetry policy.
- Added a provider protocol, deterministic offline mock, and one hosted
  OpenAI-compatible adapter with streaming, timeouts, bounded output, error
  mapping, and usage support.
- Added SSE `meta`, `token`, `usage`, `done`, and safe `error` events; request
  IDs; actual/estimated/unknown usage; configured price estimates; client
  disconnect handling; upstream stream closure; and semaphore release.
- Added optional in-memory and atomic Redis quota adapters. Quota is disabled
  by default and the Redis balance is not auto-provisioned.
- Added structured redacted telemetry, `/healthz`, `/readyz`, and `/metrics`.
- Added an isolated Compose `ai` profile with only Qdrant; the FastAPI app is
  host-run for this low-memory increment.

### Verification environment

```text
Python 3.14.8 (project requires >=3.11)
uv with committed uv.lock
FastAPI 0.165.0
Pydantic 2.14.4
qdrant-client 1.20.0
Qdrant qdrant/qdrant:v1.20.3
Redis redis:7.4.2-alpine
mock LLM provider
```

### Commands and results

```bash
cd services/ai-analyst
uv sync --extra dev
uv run ruff format --check .
uv run ruff check .
uv run mypy ai_analyst
uv run pytest -q
```

Observed:

```text
ruff format --check: PASS
ruff check: PASS
mypy: PASS (24 source files)
pytest: 80 passed, 1 warning, 0 failures, 0 skipped
```

The 80 tests include 4 live integration tests while Qdrant and Redis were
running: Qdrant idempotent ingestion/version replacement, tenant-scoped hybrid
retrieval and distinct-runbook grouping, collection dimension mismatch, and
atomic Redis quota reserve/settle/refund. The remaining tests are offline.

A real host-run `curl -N` smoke against Qdrant and the mock provider returned:

```text
meta: 1 event
token: 31 events
usage: 1 event
done: 1 event
retrieval_mode=hybrid, degraded=false
sources: rb-payment-auth-001 v3, rb-kafka-lag-001 v2,
         rb-checkout-latency-001 v1
usage.status=estimated, usage.source=preflight_estimate
usage.request_id matches meta.request_id and done.request_id
cost_status=not_configured
done.citations=["S1"] (only the source actually cited in the generated text)
```

Qdrant was started with `docker compose --profile ai up -d qdrant` and
`/readyz` returned `all shards are ready`. Redis was started separately as a
local test container; it is not required by the default path and is not part of
the `ai` Compose profile.

### Explicitly not run

- Hosted OpenAI-compatible LLM calls: **NOT RUN**, no credentials.
- Hosted OpenAI-compatible embedding calls: **NOT RUN**, no credentials.
- Groq calls: **NOT RUN**, no credentials.
- A production load/benchmark or semantic retrieval-quality evaluation:
  **NOT RUN**. The hash embedding is lexical, not a semantic model.
- Day 9 incident correlation, Kafka/MySQL/lakehouse diagnostic tools, AIRS,
  ReAct/MCP, autonomous remediation, semantic caching, cross-encoder reranking,
  and the Rust LSM engine: not implemented in this increment.

### Limitations

- The app is host-run, single-process, and uses one local bearer token mapped
  to one tenant. It is not a production identity, TLS, HA, or multi-worker
  deployment.
- The default hash embedding is deterministic and lexical. It is not a learned
  semantic embedding and does not support a retrieval-quality claim.
- The Redis quota adapter is atomic and tested, but disabled by default and has
  no balance-provisioning workflow. The in-memory backend is single-process.
- Qdrant and Redis are local single containers. Qdrant data uses a named
  Compose volume; Redis persistence and production operations are out of scope.
- Full details and the acceptance matrix are in
  [docs/ARCHITECTURE.md#day-11-ai-analyst](ARCHITECTURE.md#day-11-ai-analyst)
  and [services/ai-analyst/README.md](../services/ai-analyst/README.md).

## Day 8 (historical)

Environment:

```text
openjdk version "21.0.12.1" 2026-08-18
Apache Maven 3.10.0
Flink 2.0.0
Iceberg client/runtime 1.11.0
REST catalog apache/iceberg-rest-fixture:1.10.1
MinIO alpine/minio:RELEASE.2025-10-15T17-29-55Z
Trino 476
Host memory 7.6 GiB
```

### What changed

- `DetectionJob` still produces the Day 7 `IncidentAlert` stream for
  `incidents.v1` and the late-event sink, and now also appends it to
  `lakehouse.events_summary` through `IcebergSink`.
- The table is Iceberg format v2, partitioned by `day(window_start)`, and uses
  Avro data files. There is no primary key, equality field, upsert, or
  deduplication.
- `LakehouseConfig` reads all endpoints and credentials from the environment;
  credentials are redacted from `toString()`.
- A serializable `LakehouseTableLoader` uses `RESTCatalog` and `S3FileIO`
  instead of Iceberg's Hadoop-based catalog loader.
- The bounded smoke source emits the deterministic fixture once and stays open,
  so the job cannot finish before a checkpoint. The main thread waits for a
  newer snapshot with a real `flink.max-committed-checkpoint-id`, then cancels.
- Compose adds MinIO, bucket initialization, the REST catalog, and Trino under
  the `lake` profile, plus the existing `flink` profile wiring.

### Build and tests

```bash
mvn clean verify
```

Result:

```text
ingestion-service: 168 tests, 0 failures, 0 errors, 17 skipped
detection-engine:   31 tests, 0 failures, 0 errors, 0 skipped
BUILD SUCCESS
```

The shaded detection jar is
`services/detection-engine/target/detection-engine-0.1.0-SNAPSHOT.jar`
(about 170 MiB). It contains the Iceberg runtime, REST catalog, `S3FileIO`, and
AWS SDK classes. Flink core/table API artifacts are provided by the Flink image
and excluded; Kafka connector and RocksDB classes are bundled.

The Day 8 unit tests do not require Kafka, MySQL, Redis, MinIO, Trino, or a
running Flink cluster. They cover configuration defaults/redaction, table
schema/partition/Avro properties, UTC timestamp mapping, and the deterministic
fixture's two alerts using a local Flink test environment.

### Bounded live smoke

`scripts/day8-lakehouse-smoke.sh` started MinIO and the REST catalog, ensured
the namespace/table, ran the real Day 7 aggregation in a local Flink
MiniCluster with a temporary checkpoint directory, and stopped after a
checkpoint-committed snapshot.

The table contains two snapshots:

| Snapshot | Parent | Commit | Checkpoint ID | Added records | Total records | Files |
|---|---|---|---|---:|---:|---:|
| `4773087280978265476` | — | end-of-input | `9223372036854775807` | 2 | 2 | 1 |
| `4327753570220745749` | `4773087280978265476` | checkpoint `1` | `1` | 2 | 4 | 2 |

The first snapshot is **not** checkpoint evidence; it is the earlier
end-of-input commit retained as append-only history. The second snapshot is the
verified checkpoint commit. The current table has four rows because the fixture
ran twice; `count(DISTINCT alert_id)` is `2`.

The fixture is 260 `payment.failed` events in the five-minute window
`2026-01-01T00:00:00Z`–`2026-01-01T00:05:00Z`, plus one watermark-advancing
event at `00:05:10Z`. Both rules fire with total/error counts 260, ratio 1.0,
and 52.0 errors/minute.

### Trino verification

`scripts/day8-trino-verify.sh` passed:

```text
PASS: 2 snapshot(s), all append operations
PASS: latest snapshot 4327753570220745749 was committed by Flink checkpoint 1
PASS: 2 data file(s), 4 records tracked by the current snapshot
PASS: current rows=4 distinct_alerts=2 total_count=1040 error_count=1040
PASS: file record_count sum=4 matches current rows=4
PASS: ERROR_RATIO=2 ERROR_RATE=2 total=260 errors=260 ratio=1.0 rate=52.0
PASS: historical rows=2 total_count=520 error_count=520
```

`$files` showed two Avro files, each with two records and 1748 bytes. The
historical query pinned the oldest snapshot `4773087280978265476` and returned
the first run's two rows. The documented SQL is in
`deploy/trino/verify-day8.sql`; it uses `$snapshots`, `$files`, and
`FOR VERSION AS OF <snapshot-id>`.

For a clean table, the smoke produces two rows and 520/520 totals. The
verification script defaults expect that clean state. For append-only repeat
runs, set `DAY8_EXPECTED_ROWS`, `DAY8_EXPECTED_DISTINCT`,
`DAY8_EXPECTED_TOTAL`, `DAY8_EXPECTED_ERRORS`, and
`DAY8_EXPECTED_RULE_ROWS` explicitly.

### Day 8 limitations

- Append-only means repeated fixture runs duplicate rows and double the sums.
  There is no primary key, upsert, equality field, or deduplication.
- The smoke source is a fixture, not Kafka. The sink's checkpoint commit is
  verified, but end-to-end Kafka-source-to-Iceberg exactly-once behavior is not.
  Kafka transactions still cover only the Kafka sink.
- The REST catalog server is 1.10.1 while the client/runtime is 1.11.0. The used
  operations worked, but this is not a supported production version matrix.
- Avro is used because the stock Flink image lacks Hadoop classes. Parquet was
  not verified in this environment.
- No snapshot expiration or orphan-file deletion. Old snapshots and files
  remain, and local volumes can grow.
- Trino verification is read-only and bounded to this fixture. No query
  performance, concurrency, or scale benchmark was run.
- Single host, single MinIO, single REST catalog, single Trino coordinator. No
  HA, replication, TLS, or authentication. The MinIO root credentials are local
  development secrets.
- The Compose Flink profile was not run as an end-to-end
  Kafka -> Flink -> Iceberg -> Trino smoke; the bounded MiniCluster path is the
  verified Day 8 path.

### Day 8 reproduce and cleanup

```bash
cp .env.example .env
# Replace local-only placeholder credentials; do not commit .env.
scripts/day8-lakehouse-smoke.sh
scripts/day8-trino-verify.sh

# Stop lake services; keep named volumes.
docker compose --profile lake down
```

Do not use `docker compose down -v`, `docker volume prune`, or snapshot
expiration unless the data is intentionally being discarded. The smoke
checkpoint directory under `/tmp` is disposable.

## Historical Day 6 snapshot (2026-11-29/30)

Environment:

```text
openjdk version "21.0.12.1" 2026-08-18
Apache Maven 3.10.0
Linux 7.2.9-zen1-1-zen x86_64
Kafka client 3.9.0
Broker image apache/kafka:3.9.0 (single-node KRaft)
MySQL 8.0.40 (ephemeral container, no named volume)
Redis disabled for this smoke
```

The consumer uses `group.protocol=classic` plus `CooperativeStickyAssignor`,
`enable.auto.commit=false`, `auto.offset.reset=earliest`,
`ByteArrayDeserializer`, and 1 MiB fetch limits. It starts only when
`INGESTION_CONSUMER_ENABLED=true`, persistence is enabled, and Kafka is enabled.
The retry/DLQ contract is one `events.retry.v1` topic and one `events.dlq.v1`
topic; there are no delay-tier retry families in this increment.

### Build and tests

```bash
mvn clean verify
```

Result:

```text
Tests run: 168, Failures: 0, Errors: 0, Skipped: 17
BUILD SUCCESS
```

The 17 skips are the existing MySQL/Redis integration classes gated by
`-Dday3.it=true`. The focused consumer suite is **43 tests, 0 failures, 0
errors**:

```bash
mvn -pl services/ingestion-service \
  -Dtest='com.platform.ingestion.consumer.*Test' test
```

The 12 requested acceptance areas map to implemented tests:

| Area | Test evidence |
|---|---|
| Valid event persisted idempotently | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| DB success then commit failure replay | `KafkaConsumerLoopTest.databaseSuccessThenCommitFailureReplaysWithoutDuplicateBusinessEffect` |
| Malformed payload to DLQ | `EventDecoderTest`, `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Transient dependency failure to retry | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Handoff failure/timeout never commits | `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Stable handoff identity | `HandoffRecordFactoryTest`, `ConsumerRecordProcessorTest`, `KafkaConsumerLoopTest` |
| Contiguous frontier with out-of-order completion | `PartitionOffsetFrontierTest` |
| Same-partition ordering | `KafkaConsumerLoopTest.samePartitionProcessesInOffsetOrder` |
| Independent partition progress | `KafkaConsumerLoopTest.differentPartitionsCanBeDispatchedConcurrently` |
| Bounded pause/resume | `KafkaConsumerLoopTest.boundedQueuePausesAndThenResumesPartitions` |
| Revoke/lost fencing | `KafkaConsumerLoopTest.revokeDrainsWithinDeadlineAndCommitsOnlySafeOffsets`, `KafkaConsumerLoopTest.lostPartitionIsNeverCommittedAndLateCompletionIsFenced` |
| Bounded wakeup shutdown | `KafkaConsumerLoopTest.shutdownWakesOwnerAndClosesConsumer` |

### Live Kafka + MySQL smoke

The smoke used isolated topics and a new consumer group so it did not consume
existing `events.raw.v1` data:

```text
events.raw.smoke.v1
events.retry.smoke.v1
events.dlq.smoke.v1
group: ingestion-day6-smoke
client: ingestion-day6-smoke-consumer
```

Kafka used the existing Compose `kafka` profile and retained named volume.
MySQL was a one-off `docker run --rm` container on `127.0.0.1:13306` with no
named volume. The app ran on `127.0.0.1:18086` with rate limiting disabled.

Three valid HTTP events returned `202 QUEUED`. The HTTP worker inserted all three
rows; the consumer then read the same three records and logged
`event persistence duplicate` for each. `/healthz` reported:

```text
recordsConsumed=3
recordsProcessed=3
permanentFailures=0
processingFailures=0
retryPublished=0
dlqPublished=0
```

The group committed next offset `3` on partition 2 with lag `0`; the `events`
table had exactly three rows. This exercised the real replay/idempotency path,
not just a mock.

A `not-json` record was produced directly to `events.raw.smoke.v1` at partition
2, offset 3. The consumer reported `permanentFailures=1`, `dlqPublished=1`, and
committed next offset `4`. The DLQ message had:

```text
x-handoff-kind:dlq
x-handoff-id:events.raw.smoke.v1:2:3:0
x-error-class:PermanentEventException
x-error-reason:malformed JSON
key: checkout-api
originalValueBase64: bm90LWpzb24=   # "not-json"
```

MySQL was then stopped, and a valid record was produced directly to
`events.raw.smoke.v1` at partition 2, offset 4. The consumer logged
`SQLException[SQLState=08S01]`, reported `processingFailures=1` and
`retryPublished=1`, and committed next offset `5` only after the retry handoff
was acknowledged. The retry message preserved the original JSON bytes and had:

```text
x-handoff-kind:retry
x-handoff-id:events.raw.smoke.v1:2:4:1
x-event-id:evt-day6-retry-1
x-retry-count:1
x-retry-max-attempts:3
x-error-class:SQLTransientConnectionException
x-error-reason:SQLException[SQLState=08S01]
```

SIGTERM shutdown completed in **2920 ms** while MySQL was already stopped.
Consumer wakeup, owner join, handoff producer close, raw producer close, and DB
close all completed within their bounds; Hikari waited about 2 seconds for its
connection pool. No live commit-failure injection was performed; that case is
covered by deterministic unit tests.

### Day 6 limitations

- No retry re-drive consumer, delay scheduler, tiered retry family, or automatic
  recovery. `events.retry.v1` is a durable handoff only.
- No outbox, Kafka transaction, cross-system exactly-once claim, or crash
  survival of accepted-but-unqueued HTTP events. `202` remains queue admission.
- No production-readiness, HA, multi-node, broker-failover, TLS, authentication,
  or replication claim. The local broker is one KRaft node with RF1.
- No sustained-load, p99, network-partition, broker-crash, or multi-instance
  rebalance test. The live smoke was bounded to a handful of records.
- The Day 3/4 MySQL/Redis regression was not rerun. The live check used MySQL
  only and disabled Redis.
- Handoff producer idempotence is process-local; stable `x-handoff-id` is the
  application-level identity for a future re-drive dedupe.
- A worker that ignores interruption can outlive the shutdown deadline; Java
  cannot safely kill it.

### Day 6 cleanup

```bash
docker compose --profile kafka down
docker stop capstone-day6-mysql   # --rm removes the ephemeral container
```

No `down -v` or destructive volume cleanup was run. The retained Kafka volume
still contains the smoke topics; they were intentionally not deleted. The
ephemeral MySQL container had no named volume.

## Historical Day 5 snapshot (2026-11-28)

Environment:

```text
openjdk version "21.0.12.1" 2026-08-18
Apache Maven 3.10.0
Linux 7.2.9-zen1-1-zen x86_64
Kafka client 3.9.0
Broker image apache/kafka:3.9.0 (single-node KRaft)
```

The repository did not have an `infra-lite` profile or Kafka service before
Day 5. A separate Compose profile `kafka` was added; it starts only the broker.
The broker is loopback-only, has 768 MiB / 1 CPU, a 512 MiB heap, 24-hour /
512 MiB log retention, and a named volume. The topic used for verification was
`events.raw.v1` with 3 partitions and replication factor 1.

### Build and tests

```bash
mvn clean verify
```

Result:

```text
Tests run: 124, Failures: 0, Errors: 0, Skipped: 17
BUILD SUCCESS
```

The 17 skips are the existing MySQL/Redis integration classes gated by
`-Dday3.it=true`. The Day 5 producer tests require no live broker. Focused tests:

```bash
mvn -pl services/ingestion-service \
  -Dtest=KafkaProducerWrapperTest,KafkaEventProcessorTest,KafkaConfigTest,CompositeEventProcessorTest \
  test
```

They verify the exact producer properties (`acks=all`, idempotence,
`max.in.flight=5`, `batch.size=32768`, `linger.ms=20`, LZ4, String serializers),
topic/key/value serialization, callback success/failure, bounded idempotent
close, use-after-close rejection, worker handoff, failed-async accounting, and
processor ordering.

The Day 3/4 MySQL and Redis regression was **NOT RUN** for Day 5 because the
task scope explicitly limited live dependencies to Kafka. The Day 4 results below
are historical, not Day 5 evidence.

### Live Kafka smoke

Only Kafka was started; MySQL and Redis were not started. `.env` was copied from
`.env.example` because Compose interpolates the MySQL variables even when the
`db` profile is inactive.

```bash
cp .env.example .env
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

Three fixed events were posted. Each returned HTTP `202` with
`{"status":"QUEUED"}`. After the worker acknowledged all three, `/healthz`
reported `offeredCount=3`, `acceptedCount=3`, `processedCount=3`,
`failedCount=0`.

Topic description:

```text
Topic: events.raw.v1  TopicId: vIOQxOyOR4SxuSL_MQuRTQ
PartitionCount: 3  ReplicationFactor: 1
Partition: 0  Leader: 1  Replicas: 1  Isr: 1
Partition: 1  Leader: 1  Replicas: 1  Isr: 1
Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

Console consumer output:

```text
Partition:2  Offset:3  checkout-api  {"eventId":"evt-kafka-final-1", ...}
Partition:2  Offset:4  checkout-api  {"eventId":"evt-kafka-final-2", ...}
Partition:2  Offset:5  checkout-api  {"eventId":"evt-kafka-final-3", ...}
Processed a total of 3 messages
```

Broker log dump showed `compresscodec: lz4` for all three batches, with key
`checkout-api` and producer sequences 0, 1, and 2.

SIGTERM shutdown evidence: the final process exited in **215 ms**. The worker drain
reported `drained=true`, `remaining=0`, `processed=3`, `failed=0`; the Kafka
producer logged `Closing the Kafka producer with timeoutMillis = 5000 ms` and
closed successfully.

### Day 5 limitations

- `202` remains queue admission only; it is not a Kafka acknowledgement or a
  crash-durability claim.
- MySQL and Kafka are not atomic. There is no outbox, Kafka transaction,
  cross-system exactly-once claim, application retry, or DLQ.
- Kafka idempotence deduplicates supported producer retries, not repeated
  business events.
- Ordering is per source/partition, not global. The local broker has one node and
  replication factor 1; that is not HA.
- The worker waits for each acknowledgement; no throughput or p99 benchmark was
  run. No sustained-load, crash-recovery, network-partition, or multi-node test
  was run.
- `/healthz` is not a Kafka readiness probe. A Kafka failure increments
  `failedCount` but does not change health status.
- The producer is process-local and its idempotent session state is lost on
  restart.

### Day 5 cleanup

`docker compose --profile kafka down` removed the broker container and network
and intentionally retained the named Kafka volume. No `down -v` or destructive
volume cleanup was run. No MySQL or Redis containers were started for Day 5.

## Historical Day 4 snapshot (2026-11-27)

The remainder of this file documents the Day 4 verification. It is retained as
history and is not Day 5 or Day 6 evidence.

## 1. Verified on Day 4

Environment:

```text
openjdk version "21.0.12.1" 2026-08-18
Apache Maven 3.10.0
Linux 7.2.9-zen1-1-zen x86_64
MySQL Community Server 8.0.40 (InnoDB)
Redis 7.4.2 (standalone, existing Day 3 regression only)
Resilience4j 2.4.0 (circuit-breaker module)
```

Local Compose profile `db`:
- `mysql:8.0.40`, loopback `127.0.0.1:3306`, named volume `capstone_capstone-mysql-data`, 512 MiB / 1 CPU limit, 128 MiB InnoDB buffer pool, max connections 40.
- `redis:7.4.2-alpine`, loopback `127.0.0.1:6379`, no volume, no disk persistence, 128 MiB / 0.5 CPU limit.
- No application container; the shaded JAR runs on the host.
- Day 4 needs only MySQL. Redis was started only for the existing limiter regression.

### Build and tests

Command:

```bash
mvn clean verify
```

Result:

```text
Tests run: 108, Failures: 0, Errors: 0, Skipped: 17
BUILD SUCCESS
```

The 17 skipped tests are the MySQL/Redis integration classes. They are gated behind `-Dday3.it=true` (the cumulative real-dependency gate).

Command with only MySQL running and `.env` sourced:

```bash
mvn -Dday3.it=true verify
```

Result:

```text
Tests run: 108, Failures: 0, Errors: 0, Skipped: 7
BUILD SUCCESS
```

The seven skips are the existing Redis-dependent tests (`RateLimitHttpIntegrationTest` and six `RedisSlidingWindowRateLimiterIntegrationTest` cases). All MySQL-backed Day 4 tests ran.

Command with MySQL and Redis running and `.env` sourced:

```bash
mvn -Dday3.it=true clean verify
```

Result:

```text
Tests run: 108, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

The shaded executable JAR remains:

```text
services/ingestion-service/target/ingestion-service.jar
```

### Schema and migration

Flyway resources:

- `services/ingestion-service/src/main/resources/db/migration/V1__create_events_and_incidents.sql`
- `services/ingestion-service/src/main/resources/db/migration/V2__add_incident_epoch_and_audit.sql`

A clean disposable database test asserted:

- MySQL reports `8.0.x`;
- tables are exactly `events`, `flyway_schema_history`, `incident_audit_logs`, and `incidents`;
- `events.payload` is MySQL `JSON`;
- `incidents.version` is `BIGINT NOT NULL`;
- `incidents.epoch` is `BIGINT NOT NULL`;
- `incidents.title` is `VARCHAR NOT NULL`;
- `idx_incidents_service_created` and the foreign-key index `idx_incident_audit_incident` exist;
- Flyway version 2 succeeded;
- no `incident_events` table exists.

Flyway log excerpt:

```text
Migrating schema ... to version "1 - create events and incidents"
Migrating schema ... to version "2 - add incident epoch and audit"
Successfully applied 2 migrations, now at version v2
database ready: product=MySQL version=8.0.40 poolSize=2 connectionTimeoutMs=2000
incident write circuit breaker: failureRate=50.0% slowCallMs=200 slowRate=50.0% window=10 minCalls=5 openWaitMs=5000 halfOpenCalls=3
```

### Executable smoke check

The shaded JAR was started against the real MySQL container with the Redis limiter
disabled, then probed and stopped with `SIGTERM`:

```bash
set -a
. ./.env
set +a
INGESTION_PORT=18080 \
INGESTION_PERSISTENCE_ENABLED=true \
INGESTION_RATE_LIMIT_ENABLED=false \
java -jar services/ingestion-service/target/ingestion-service.jar
```

`GET /healthz` returned `200` with `"status":"RUNNING"` and:

```json
"incidentCircuitBreaker":{"name":"incident-db-write","state":"CLOSED",
"failureRate":-1.0,"slowCallRate":-1.0,"bufferedCalls":0,
"successfulCalls":0,"failedCalls":0,"slowCalls":0,"notPermittedCalls":0}
```

Startup logs showed both Flyway migrations applied to version 2, the MySQL
connection pool ready, and the production breaker values. `SIGTERM` completed
the bounded shutdown and closed the pool.

### Epoch registration and protected writes

Verified against real MySQL/InnoDB:

- create starts at `epoch=0`, `version=0`;
- register epoch 10 -> `REGISTERED`;
- register epoch 11 -> `REGISTERED`;
- register epoch 11 again -> `IDEMPOTENT`; the stored epoch stays 11;
- register epoch 9 -> `StaleEpochException`; the stored epoch stays 11;
- protected update with epoch 10 / version 0 -> `StaleEpochException`;
- protected update with epoch 11 / version 0 -> success, `version=1`, status/title updated;
- repeat with epoch 11 / version 0 -> `OptimisticConcurrencyException`;
- missing incident -> `IncidentNotFoundException`;
- a stale version does not report success.

The conditional SQL is one statement:

```sql
UPDATE incidents
SET status = ?, title = ?, version = version + 1,
    updated_at = UTC_TIMESTAMP(6)
WHERE incident_id = ? AND epoch = ? AND version = ?
```

### Concurrency and transaction rollback

Two independent repository reads observed version 0. Two worker threads waited
on a `CyclicBarrier`, then called the protected writer concurrently. Exactly one
update succeeded, the other received `OptimisticConcurrencyException`, the final
row was version 1, and exactly one `incident_audit_logs` row existed.

Audit rollback was verified in both directions:

- a stale-version update threw and added no audit row;
- a valid update added one audit row;
- a test-created trigger (`SIGNAL SQLSTATE '45000'`) made the audit insert fail;
  the incident kept its old status, title, and version, and no audit row remained.

A separate transaction still holds `SELECT ... FOR UPDATE`; a second connection's
`FOR UPDATE NOWAIT` fails with MySQL error 3572. This is a locking demonstration,
not a replacement for the epoch/version transition.

### Circuit breaker

Production configuration (fixed in `IncidentResilienceConfig`):

| Setting | Value |
|---|---:|
| Failure rate threshold | 50% |
| Slow call duration threshold | 200 ms |
| Slow call rate threshold | 50% |
| Sliding window | 10 calls (count-based) |
| Minimum calls | 5 |
| Wait in OPEN | 5 seconds |
| Permitted HALF_OPEN trials | 3 |

Unit tests with short durations verified:

- CLOSED permits calls and records success;
- repeated `IncidentPersistenceException` failures open the circuit;
- OPEN rejects without invoking the delegate;
- HALF_OPEN permits exactly three blocked trial calls, rejects the fourth, then
  closes after the three succeed;
- three failed HALF_OPEN probes reopen the circuit;
- `StaleEpochException`, `OptimisticConcurrencyException`,
  `IncidentNotFoundException`, and `IllegalArgumentException` do not increase the
  failure count;
- three slow 40 ms calls in a 4-call window open via the 25 ms/50% slow-call
  threshold.

A real MySQL test verified:

- six optimistic conflicts and three stale-epoch conflicts left the breaker
  CLOSED with `failedCalls=0`;
- after closing the Hikari pool, dependency failures opened the breaker;
- the next call threw `IncidentCircuitOpenException` and did not reach JDBC.

`GET /healthz` now includes `incidentCircuitBreaker` when persistence is enabled:

```json
{
  "name": "incident-db-write",
  "state": "CLOSED",
  "failureRate": -1.0,
  "slowCallRate": -1.0,
  "bufferedCalls": 0,
  "successfulCalls": 0,
  "failedCalls": 0,
  "slowCalls": 0,
  "notPermittedCalls": 0
}
```

Resilience4j returns `-1.0` while there are too few calls to compute a rate.
This is a process-local breaker snapshot, not a MySQL readiness probe.

### Existing Day 3 regression

The full real-dependency run also passed the existing tests for event
persistence, duplicate event IDs, transaction rollback, Redis quota/concurrency,
tenant isolation, expiry, Redis outage policy, and HTTP `429`. No Day 3
measurement was re-benchmarked in this run; the historical 186 ms 150/100 result
remains a correctness observation, not a throughput claim.

## 2. Unverified or not measured

- **No multi-node deployment or leadership test.** Epoch fencing was exercised
  through one MySQL container and local JVM sessions. No Raft, lease service, or
  network partition was tested.
- **No distributed epoch issuer.** The caller supplies the token. The schema
  enforces forward movement but does not decide who is the legitimate owner.
- **No shared circuit-breaker state.** Each JVM has its own breaker and metrics;
  no cross-instance coordination was tested.
- **No sustained load or slow-call production timing test.** Slow-call behavior
  used test-specific 25–40 ms values. The production 200 ms threshold and 5 s
  OPEN wait were not load-tested.
- **No crash/recovery or retry/outbox test.** Rejected incident writes are not
  queued or retried automatically.
- **No HA, replication, failover, backup, or MySQL outage via host destruction.**
  The breaker outage test closed the Hikari pool deliberately.
- **No public incident API, authenticated owner identity, TLS, or authorization.**
  The epoch value is only as trustworthy as the internal caller.
- **No resource measurement this run.** Docker CPU/memory readings were not
  captured for Day 4; earlier Day 3 idle observations are historical.
- **No Windows/macOS verification.**
- **No Prometheus/tracing/dashboard.** JSON `/healthz` only.

## 3. Not implemented

| Area | Status | Notes |
|---|---|---|
| Distributed epoch issuer / lease authority | Not implemented | Epoch storage/enforcement only |
| Raft / leader election / distributed lock | Not implemented | Explicit non-goal for Day 4 |
| Public incident API | Not implemented | Internal writer/repository only |
| Incident-event relationship | Not implemented | `incident_events` absent |
| Incident retry/outbox/DLQ | Not implemented | Breaker does not retry |
| Kafka / durable transport | Not implemented on Day 4 | Day 5/6 later added the producer and bounded consumer; see current sections |
| Outbox / durable event retry / DLQ | Not implemented on Day 4 | Day 6 later added consumer retry/DLQ handoff; no outbox |
| Stream processing / Flink | Day 7 detection engine | Implemented locally; Flink 2.0, single-node MiniCluster/Compose; no HA |
| Iceberg lakehouse | Day 8 alert sink | Implemented for `lakehouse.events_summary`; append-only, Avro, local REST catalog |
| Paimon lakehouse | Not implemented | Stretch comparison only |
| Trino queries | Day 8 verification | Read-only snapshot/files/count/historical checks; no performance benchmark |
| Qdrant retrieval | Day 11 | Implemented for tenant-scoped runbook evidence with dense + BM25/RRF; local single Qdrant |
| Groq/LLM investigation | Day 11 | Deterministic mock verified; OpenAI-compatible hosted adapter implemented but NOT RUN without credentials |
| HA/multi-instance deployment | Not implemented | Single local dependencies |
| Authentication/TLS | Not implemented | Day 11 has a local bearer token only; no production identity provider or TLS |
| Prometheus/tracing | Not implemented | JSON metrics only |
| Rust remote agent | Day 13/14/15 | Offline, unprivileged R0 diagnostics core; local append-only job journal with idempotent assignment and `unknown_outcome`; loopback-tested mTLS gRPC transport, single-use enrollment, sessions, and journal-wired assignment; no deployed control plane, resume, helper, or grants yet |
| Rust LSM engine | Deferred | Earlier storage-engine idea; not part of the remote-operations claims |

## 4. Known limitations and risks

1. **Epoch issuance is external.** The database rejects stale tokens but cannot
   prove the caller was authorized to register the latest one.
2. **`202` is still not durable.** A crash after queue admission and before the
   worker commit loses the event.
3. **Incident writes are internal.** There is no HTTP route or service workflow
   invoking the protected writer yet.
4. **The breaker is process-local.** It protects one JVM from a failing
   dependency; it is not cluster-wide health state.
5. **OPEN is not a fallback.** Callers receive a dependency-unavailable error;
   the system does not pretend the write succeeded.
6. **No retry.** A rejected write requires a fresh read and caller retry.
7. **Audit logs record successful transitions only.** Failed attempts are logged
   but not persisted because their transaction rolls back.
8. **Single MySQL instance.** No replication/failover/backup tested.
9. **Limiter identity is spoofable.** `source` is supplied by the client.
10. **The Day 1 `422`-vs-`400` deviation remains documented.** Day 4 preserves
    the existing event status contract.
11. **Local Compose limits are not production sizing.**
12. **Bounded shutdown depends on cooperative processors.** A JDBC/Redis call
    that ignores interruption can outlive the drain deadline.

## 5. Day 4 acceptance checklist

| Requirement | Status |
|---|---|
| Epoch/version schema via migration | Done; Flyway V2, MySQL 8.0.40 |
| Higher epoch replaces lower | Done |
| Lower epoch rejected | Done; `StaleEpochException` |
| Same-epoch registration idempotent | Done; `IDEMPOTENT` |
| Stale-owner write rejected by database | Done; epoch + version predicate |
| Concurrent same-version writes: one winner | Done; real InnoDB barrier test |
| Rejected update not reported as success | Done; domain exception |
| Transactional audit rolls back | Done; stale and forced-trigger cases |
| Resilience4j integrated at incident write boundary | Done; 2.4.0, no Spring |
| Failure/slow-call thresholds configured | Done; 50%/200 ms/50%/10/5/5 s/3 |
| CLOSED behavior | Done; unit test |
| OPEN rejects without DB call | Done; unit + real closed-pool test |
| HALF_OPEN success/failure behavior | Done; 3 trial calls |
| Business exceptions excluded | Done; unit + real MySQL test |
| Slow calls counted | Done; 25 ms test threshold |
| Health/metrics exposure | Done; `/healthz` breaker snapshot |
| Existing regression | Done; 108/108 with MySQL + Redis |
| Trusted token-provider interface | Done; `TrustedIncidentEpochProvider` |
| No distributed lease/Raft implementation | Done; documented as out of scope |
| No unrelated stack migration | Done; only Resilience4j dependency |
| Documentation limitations | Done; architecture + learning + status |

## 6. Reproduce

```bash
cp .env.example .env
# edit local-only passwords; INGESTION_DB_PASSWORD must match MYSQL_PASSWORD
set -a
. ./.env
set +a

# Day 4 needs only MySQL.
docker compose --profile db up -d mysql
docker compose --profile db ps

mvn clean verify
mvn -Dday3.it=true clean verify

# Optional existing Day 3 Redis regression.
docker compose --profile db up -d redis
mvn -Dday3.it=true clean verify
```

Inspect the schema and migration:

```bash
docker exec capstone-mysql \
  mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" \
  -e "SHOW COLUMNS FROM incidents; SELECT version, description, success FROM flyway_schema_history;"
```

## 7. Cleanup

Stop and keep the named MySQL volume:

```bash
docker compose --profile db down
```

Stop, remove containers, and delete the named MySQL volume:

```bash
docker compose --profile db down -v
```

Redis has no volume. Volume deletion is destructive and removes local
`events`/`incidents`/`incident_audit_logs` rows. The untracked `.env` can be
removed separately:

```bash
rm -f .env
```

This verification run removed the test databases it created. After the final
smoke check, the actual cleanup was:

```bash
set -a
. ./.env
set +a
docker compose --profile db down -v
rm -f .env
```

That removed both containers, the Compose network, the named MySQL volume, and
the local `.env`. No capstone container or volume remains. Recreate from
`.env.example` when rerunning. The build output under `target/` is left in place.
