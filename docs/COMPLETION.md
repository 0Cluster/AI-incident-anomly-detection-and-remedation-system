# Completion report

Scope: the final increments of this build on top of the reconciled baseline.
This is a local engineering record, not a deployment claim. Reproducible
commands and the full acceptance table are in [ACCEPTANCE.md](ACCEPTANCE.md);
per-item state is tracked in [plan.md](plan.md).

## Validated results

| Suite | Result |
|-------|--------|
| Rust workspace (`cargo test --workspace`) | 419 passed, 0 failed, 3 ignored |
| Rust `cargo fmt --check` / `clippy -D warnings` | clean |
| Java (`mvn test`) | 313 tests, 0 failures, 0 errors, 26 opt-in skipped |
| Python (`pytest -q`, default env) | 192 passed, 5 skipped (Qdrant/Redis/live provider absent) |
| `ops-helper sandbox-check` (read-only) | allowed reads succeed; write, outside read, exec, socket, fork denied (Landlock ABI 10) |
| `ops-helper sandbox-check --profile service-control` | fixed binary runs; another binary, writes, and TCP connect denied; seccomp + capability drop + Landlock active |
| KVM guest root helper | socket-activated root service; 3 consecutive live runs passed: allowlisted restart (MainPID changed), allowlist denial, read-only diagnostics, `verified`, audit chain (Landlock ABI 11) |
| KVM full loop | control plane (host) → agent (guest) → root helper (guest) → `systemctl restart` → `is-active` → job `Succeeded`; MainPID 5032 → 5192, audit `completed`/`verified` |
| KVM two-VM split | control plane on `<vm-1>`, agent on cloned `<vm-2>`; job dispatched and verified `Succeeded` |
| KVM network partition | `virsh domif-setlink` mid-restart; healed: one result and `Succeeded`; persistent + control-plane kill: `Dispatched` → no re-dispatch → reconciled `UnknownOutcome`, unit restarted once |

## Increments in this build

### Narrow `service.restart` helper operation

Before: `service.restart` was registered in the Java operations facade as an
R3 job but the Rust protocol rejected it, and the helper was read-only.

Implemented: `OperationId::ServiceRestart` with an R3 spec, bounded unit-name
validation, and a dedicated helper backend (`agent-helper::service_control`).
The helper accepts exactly one `unit` argument, enforces an exact allowlist
fixed at start (absent or empty denies all), executes the configured
`systemctl` binary directly with a bounded timeout and no shell, reports a
timeout as an unknown outcome, and verifies `is-active` = `active` afterwards.
A separate sandbox profile keeps seccomp (spawn/socket syscalls only), drops
capabilities, sets `no_new_privs`, denies writes and TCP bind/connect with
Landlock, and grants execute only to the configured binary and its parsed ELF
interpreter.

Security/failure tests: argument and allowlist rejection, extra keys, path and
metacharacter units, failure vs. unknown outcome, real fixed-binary execution
with timeout, verification through a fake `systemctl`, and the subprocess
sandbox check above.

### Node-agent to helper forwarding

Before: the agent had no path to the privileged helper.

Implemented: `PrivilegedForwarder` in `agent-gate`, a Unix-socket forwarder in
`agent-runner`, and `helper_socket` configuration (also
`OPS_AGENT_HELPER_SOCKET`). A verified `service.restart` assignment is forwarded
with its exact grant, approval, and arguments; the helper re-verifies the grant
and enforces its own allowlist. Without a forwarder the operation is denied
locally. Tests cover forwarding, local denial, helper-error mapping, and an
end-to-end round trip over a real Unix socket.

### Local OIDC issuer fixture and role checks

Before: JWKS verification had only scripted fetchers; a reusable issuer
fixture was listed as remaining.

Implemented: an in-process loopback JWKS issuer for both the Rust and Java
verifiers, exercising real HTTP fetch, key rotation, and fail-closed rejection
of a withheld old key. Principals expose exact `hasRole`/`hasAnyRole`/
`requireRole` checks that fail closed; authorization remains a separate policy
decision.

### Property-based state-machine tests

Before: transition tests were example-based; no property-testing dependency
was present.

Implemented with a deterministic xorshift generator (no new dependency):
random journal operations (5,000 per run) and control-plane job operations
(4,000 per run) never escape the transition rules, rejected operations do not
mutate state, state survives reopen, and random lease sequences (2,000 per run)
keep a single active owner with a monotonically advancing epoch.

### HTTP 202 durability decision

Before: 202 meant queue admission only, even with persistence enabled.

Implemented: with a durable event store configured, admission offers the event
to the bounded queue and then persists it (idempotent by event id) before 202.
A failed durable write returns 503
`urn:problem:ingestion:durability-unavailable` with `Retry-After: 1`. Without a
durable store the queue-only contract is unchanged and documented. A queued
event is offered before the durable write, so a 503 does not prove the event
was not processed; retries are idempotent. Queue-full and stopping responses
never claim durability.

### Operator console read views and job timeline

Before: the console listed jobs, approvals, audit, and operations; service
detail and investigation records were available only through the API.

Implemented: Services and Investigations views over the existing tenant-scoped
facade, rendering health checks, instances, recent anomalies, and persisted
investigation findings. A bounded read-only `IncidentClient` (`OPS_INCIDENT_URL`,
optional `OPS_INCIDENT_TOKEN`) proxies tenant-scoped incident list, detail, and
timeline reads, and the Incidents view renders the timeline and evidence
references. A new bounded `GET /api/v1/jobs/{id}/timeline` returns the job's
audit trail (limit capped at 200, tenant-scoped) and the console shows it with
the job state, operation, decision, approval, grant, and request digest. The
same wiring change fixes `OpsApp`, which previously constructed but never
passed the configured AI investigation client into the HTTP boundary. A failed
method check now raises an internal signal instead of sending a response and
continuing, which removes a double-send path.

### Live incident → AI acceptance fixture

Before: the Java incident, AI investigation, and job paths were each covered by
fixture-backed tests, but no single run exercised real processes across the
boundary.

Implemented: `scripts/incident-ai-acceptance.py` starts real ingestion,
AI-analyst, and operations-service processes with no Kafka, MySQL, or Redis.
It creates and transitions an incident, reads list/detail/timeline back through
the operations facade (including the evidence reference and another tenant
receiving 404), runs an AI investigation, verifies the stored record keeps the
tenant-bound `trace_id` and AI body, and submits/approves a `service.restart`
job whose timeline contains `grant_issued`. The fixture found and fixed one
real bug: the incident adapter requested `/v1/incidents` while the ingestion
service serves `/api/v1/incidents`, so every proxied read was a 404.

The investigation stops at `insufficient_evidence` by design: the Java boundary
forwards only incident id, summary, and evidence, so the AI fixture has no
proposal, approval, or execution authority. Job authorization remains an
explicit operator action.

### Live AI → MCP control-plane evidence

Before: the AI analyst could snapshot `services.list` through an optional MCP
server, but no metric, health, anomaly or host evidence reached the workflow,
and the live control-plane path was unexercised.

Implemented: the MCP evidence bridge now calls `hosts.list` once and, for a
bounded set of services, `services.check_health`, `services.metrics` and
`services.anomalies`. Every payload is validated, truncated and treated as
untrusted tool output; any individual call failure is dropped without failing
the investigation. The workflow adds service signals and host inventory as
`TOOL_OUTPUT` evidence with `trusted=false`, and the result reports
`service_evidence_summary`.

`scripts/live-mcp-evidence-acceptance.py` proves the live path with the real
`ops-control`, `node-agent` and `ops-mcp` binaries over loopback mTLS. The AI
investigation reported `service_evidence=live`: 32 discovered services, 1 host,
13 metric samples and 1 anomaly. It also found and corrected the documented
environment variable name (`AI_ANALYST_SERVICE_MCP_JSON`).

### Closed-loop remote execution and incident resolution

Before: the incident → AI fixture ended at an authorized Java job. The Rust
agent/helper and the Java approval were proven separately (including on KVM),
but no single reproducible local run carried an approved job through real
remote execution, verification and incident resolution.

Implemented:

- `ops-control init` accepts `--helper-socket` and `--helper-operations`. Helper
  operations are validated against `OperationId::SERVICE_CONTROL`, added to the
  control-plane policy and advertised as session capabilities, while the
  unprivileged agent's `diagnostics` allowlist stays R0-only. `init` rejects
  one option without the other.
- `ops-control queue` accepts `--job-id` (validated with `agent-contracts`) and
  prints `parameter_hash`, so an operator-approved Java job can be handed to
  the execution plane without inventing a second identity. This remains the
  broker-free acceptance seam; the production Kafka consumer is described
  below.
- `scripts/incident-ai-acceptance.py` now starts six real processes including
  `ops-control serve`, `node-agent serve` and `ops-helper serve`. It submits and
  approves `service.restart` with canonical arguments
  `{"unit":"capstone-demo.service"}`, queues the same job id, and asserts the
  Java and Rust parameter hashes match. The agent verifies the grant, forwards
  to the helper, and the helper enforces the unit allowlist and audits
  `completed`/`verified`.
- The fixture stops the control plane, asserts the job reached `Verifying`,
  re-hashes the helper audit chain (rejecting a broken chain or bad record),
  records an explicit `succeeded` verification with a bounded evidence
  reference, and transitions the incident `MITIGATING` → `RESOLVED`. Tenant B
  still receives 404.
- Real systemctl is not touched locally: the helper executes a compiled ELF
  fake `systemctl` that answers `active` to `is-active`. The real path remains
  covered by the helper tests and the KVM run.

Executed result: incident `RESOLVED`, 4 timeline events, job
`AUTHORIZED` → `Verifying` → `Succeeded`, helper audit hash re-verified, tenant
isolation enforced. One real bug in the earlier fixture was corrected along the
way: the Java job's parameter hash had been the hash of `{}` rather than the
restart arguments.

### Production Java outbox → Rust execution handoff

Before: an approved Java job produced a `job.authorized` outbox row containing
only `{job_id, tenant_id, state, grant_id}`. Nothing consumed
`jobs.requested.v1`, and the payload lacked the operation and arguments needed
to dispatch, so the acceptance fixture had to bridge the job identity through
`ops-control queue --job-id`.

Implemented:

- `CanonicalParameters` in the Java facade: bounded (4 KiB, depth 8, 64 nodes,
  128-character ASCII keys, 1,024-character text), recursively key-sorted
  canonical JSON for objects, arrays, strings, integral numbers, booleans and
  null. Floating point and control characters are rejected so the Java hash
  matches the Rust agent gate byte for byte. `service.restart` accepts exactly
  one bounded `unit`; every other operation accepts `{}`.
- `JobRequest.arguments` and `operation_jobs.arguments_json`
  (`V7__job_arguments.sql`). Submission rejects a hash that does not match the
  canonical arguments; the HTTP boundary canonicalizes and fills the hash when
  it is omitted. The console gained an optional arguments field.
- An enriched schema-versioned `job.authorized` payload (`JobAuthorizedEvent`)
  with operation id/version, parameter hash, playbook version and exact
  arguments. Only a job in `AUTHORIZED` is enqueued; an awaiting-approval job
  publishes after the human decision. The outbox relay is started by
  `OPS_OUTBOX_ENABLED=1` + `OPS_KAFKA_BOOTSTRAP`.
- `ops-control` consumes `jobs.requested.v1` (rdkafka, manual offset commits).
  It re-validates schema, event type, tenant, state, job id, operation version,
  exact arguments and canonical hash; rejects conflicting intents; skips
  other-tenant and read-only events; applies local policy; signs its own grant;
  persists idempotently with `with_control_store_mut`; and lets the existing
  dispatch loop deliver the job. Invalid records are logged and committed so
  they cannot block a partition; a store or authorization failure stops
  `serve` before the offset commits rather than dropping an approval. Enabled
  with `KAFKA_BOOTSTRAP_SERVERS` + `JOBS_REQUESTED_ENABLED=1`.
- Tests: 4 Java canonical-parameter tests, a payload test, an HTTP
  exact-argument test, existing approval/JDBC assertions extended, and 5 pure
  Rust ingest tests (authorize/duplicate/conflict/hash/tenant/read-only). The
  broker-backed round trip remains opt-in because no Kafka/MySQL broker is
  present in the default local run.

### Bounded service log evidence

Before: `services.logs` had no backing store. The AI could cite metrics, health
and anomalies, but not what a service logged.

Implemented:

- An operator-owned JSON file (separate from the agent schema) lists bounded
  log sources. Each entry is an absolute path under an explicit root allowlist,
  a valid service id, and a unique path; relative paths, `..`, duplicates and
  paths outside the roots are rejected. The agent never accepts a log path from
  a request, a tool or the control plane.
- `agent-services::ServiceLogTailer` reads incrementally with an inode/size
  cursor, recovers from truncation and rotation, keeps only the newest bounded
  lines, caps bytes and lines per tick, drops partial and oversized lines,
  neutralises control characters and redacts common secret shapes before the
  line leaves the process.
- `agent.v1 ServiceLogsReport` carries the bounded batch. The control store
  validates the agent binding, service id, source basename, timestamp, length
  and control characters, retains a bounded ring buffer per service, and
  journals the batch so it survives replay.
- `control.v1 QueryServiceLogs` and the `services.logs` MCP tool return the
  newest bounded window for one tenant and service. Logs are untrusted
  evidence; they cannot influence policy, approval or execution.
- The AI service-evidence bridge now fetches `services.logs` as an optional,
  bounded signal, includes the count in `service_evidence_summary` and the
  `service_evidence` trace event, and appends the newest neutralised line to
  the untrusted service statement.
- `scripts/live-mcp-evidence-acceptance.py` tails a real file through the real
  agent and control plane, then requires `services.logs` to return the exact
  line.

Tests: source validation, incremental/newest-only tailing, secret redaction,
truncation recovery, control-store bounds/validation/tenant scope/restart
replay, the MCP tool, and the Python bridge. Traces remain unimplemented
because no span store exists.

## Resource measurement

Debug build, one-shot `node-agent --operation host.uptime.inspect` on the
local host, measured with `getrusage(RUSAGE_CHILDREN)`: maximum RSS 12.5 MiB,
3 ms wall time, ~2 ms user + ~1 ms system CPU. The earlier serve measurement
(idle reconnect backoff: 10.2 MiB RSS, 0.0 % CPU over 8 s) is unchanged in
`docs/project-status.md`. Per-process network attribution was not measured.

## What works locally

- All suites above, including the helper sandbox subprocess checks.
- The Rust agent/control-plane loop over loopback mTLS, the Java services with
  their in-memory and JDBC paths, and the Python AI analyst with its
  deterministic provider.
- The single-KVM split topology recorded in ACCEPTANCE.md (job dispatched and
  recorded `Succeeded`).
- The full mutating loop on the KVM guest: control plane → unprivileged agent →
  root helper → `systemctl restart` → verification → `Succeeded`.

## Not verified here (external)

- Host-root helper installation on a production host (a KVM guest install was
  verified), cross-UID helper rejection, and individual verification of every
  systemd sandbox setting.
- A real HSM/PKCS#11 token, public CA, or live EST/ACME/OCSP servers.
- A production identity provider, token rotation/revocation, and tenant
  delegation for MCP.
- Hosted LLM/embedding providers, a deployed OTel collector/Langfuse,
  Prometheus/Grafana images, or a Kafka/MySQL cluster.
- Production multi-host behavior and per-process network attribution. (A
  two-VM split and a real network partition were verified on KVM; frame-level
  fault injection and a bounded 60-job in-process soak are implemented;
  sustained production load remains.)

## Remaining local work (tracked in plan.md)

- Runtime-persisted detection rules, cross-metric correlation, and
  trend/seasonality in the anomaly detector.
- A dedicated time-series store with downsampling/retention (the bounded
  durable journal query and MCP/control API path are implemented), and real
  log/trace stores behind `services.logs`/`services.traces`.
- The Rust control store's MySQL migration.
- The full discovery → anomaly → incident → AI → diagnostics acceptance
  fixture.
