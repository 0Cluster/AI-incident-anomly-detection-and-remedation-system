# Local acceptance record

This file records what was actually executed in this working tree. It is not a
deployment claim.

## Reproducible suites

```sh
# Rust agent/control plane
cd remote-agent
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# Java services
cd ..
mvn test

# Python AI analyst
cd services/ai-analyst
.venv/bin/python -m ruff check ai_analyst tests
.venv/bin/python -m mypy ai_analyst
.venv/bin/python -m pytest -q
```

Optional integration suites, skipped unless their environment is provided:

```sh
# MySQL-backed repositories (a disposable database is created and dropped)
OPS_IT=true OPS_IT_DB_URL="jdbc:mysql://127.0.0.1:3306/?sslMode=DISABLED" \
OPS_IT_DB_USER=root OPS_IT_DB_PASSWORD=... \
mvn -pl services/operations-service -am test -Dtest='*RepositoryIntegrationTest'

# Qdrant/Redis-backed AI tests
# start the compose "ai"/"db" profiles, then re-run pytest
```

Live dependency runs (rootless Podman, containers removed afterwards):

- Qdrant 1.20.3 + Redis 7.4.2: `pytest tests/integration` reported
  **4 passed, 1 skipped** (the skipped one is the credential-gated live
  provider test).
- Kafka 3.9.0 (single KRaft broker with replication factors 1):
  `OPS_KAFKA_IT=true mvn ... -Dtest=KafkaOutboxPublisherIntegrationTest,OutboxConsumerIntegrationTest`
  reported **2 passed** (outbox publish round trip and outbox consumer).

## Verified results

| Check | Result |
|-------|--------|
| Rust workspace tests | 419 passed, 0 failed, 3 ignored |
| Rust clippy (`-D warnings`) | clean |
| Java suite (`mvn test`) | 313 tests, 0 failures, 0 errors, 26 opt-in skipped |
| Python suite | 192 passed, 5 skipped (Qdrant/Redis absent in the default run) |
| Python integration suite with live Qdrant + Redis | 4 passed, 1 skipped (live provider) |
| Ruff and mypy | clean |
| MySQL V4 repository integration | 2 passed against MySQL 8.0.40 (rootless Podman) |
| `ops-helper sandbox-check` | allowed read and `/proc` read succeed; write, outside read, exec, socket, and fork denied (Landlock ABI 10) |
| `service.restart` helper unit tests | exact allowlist and argument rejection, failure vs unknown outcome, real fixed-binary execution with timeout, and `is-active` verification through a fake `systemctl` |
| `service.restart` forwarding | gate forwards a verified assignment to the helper instead of the local runtime (and denies without one); an end-to-end test forwards over a real Unix socket to a helper that re-verifies the grant |
| Bounded service log evidence | operator-source validation, incremental tail, rotation/truncation recovery, redaction and per-tick caps; control-store ring buffer, tenant scope, validation and restart replay; `QueryServiceLogs` + `services.logs`; a real line tailed end to end by the live fixture |
| Java canonical arguments | the `{}` and restart hashes match the Rust fixture constants; recursive key sorting, float/type/unit rejection, and the "no arguments" rule for read-only operations are unit-tested |
| Java `job.authorized` payload | the payload carries schema version, event type, tenant/job identity, operation version, canonical hash, playbook version, and exact arguments; only an actually `AUTHORIZED` job is enqueued |
| `jobs.requested.v1` ingest | pure Rust tests: a restart event is persisted with exact arguments and a locally signed grant; replay is idempotent; a conflicting intent, hash mismatch or wrong operation version is rejected; other-tenant and read-only events are skipped |
| Service-control sandbox | subprocess check: the configured binary runs, another binary cannot, writes are denied, and TCP connect is denied; seccomp, capability drop, and Landlock remain active |
| Local OIDC issuer fixture | Rust and Java verifiers fetch a loopback JWKS document, rotate keys, fail closed on an unknown old key, and enforce exact roles |
| Property-based state machines | 4,000 random job operations and 2,000 random lease operations per run, deterministic seed, state survives reopen |
| Fleet fault injection | duplicated assignment executed once; dropped assignment stays `Dispatched` with no blind retry; duplicated result leaves `Verifying`; lost result ack does not duplicate the attempt or result; revocation during an open session rejects new connections but keeps the accepted result |
| Bounded fleet soak | three agents × 20 jobs (60 total) complete create → authorize → dispatch → result → verification with no rejected results or lost jobs |
| Operator console read views | exact-allowlist asset test asserts the Services, Investigations, and Incidents tabs and their loaders are served; service detail, investigation, incident (list/detail/timeline), and bounded per-job timeline (`limit` ≤ 200, tenant-scoped) read routes are covered by the service-metadata, incident-client, and operations API tests |
| Durable admission (202) | with a durable store, the event is persisted before 202; a failed persist returns 503 `urn:problem:ingestion:durability-unavailable` with `Retry-After: 1`; a full queue does not persist |
| Closed-loop acceptance (`scripts/incident-ai-acceptance.py`) | six real local processes (ingestion, AI analyst, operations facade, Rust control plane, node agent, helper) with no broker or database: incident create → investigating → mitigating, facade reads, AI investigation whose tenant-bound trace reaches `ROOT_CAUSE_ASSESSMENT`, persisted findings, tenant isolation, operator-approved `service.restart`, real agent/helper execution, `Verifying` → explicit verification → `Succeeded`, and incident `RESOLVED` with the hash-verified helper audit as evidence |
| Live AI → MCP evidence (`scripts/live-mcp-evidence-acceptance.py`) | real `ops-control serve`, `node-agent serve` and `ops-mcp` over loopback mTLS; the AI investigation reported `service_evidence=live` with 32 discovered services, 1 host, 13 metric samples and 1 anomaly, all marked untrusted in the workflow trace |

## Service-discovery acceptance fixture

`scripts/service-acceptance.sh` starts one rootless Podman container
(`redis-server` on a TCP port) and one transient user systemd unit
(`python3 -m http.server`), then runs the real `node-agent watch` loop while
restarting the unit and killing/starting the container. Result:

```json
{"result":"pass","ticks":12,"container_service":"container:...","unit_service":"unit:capstone-acceptance-svc","unit_restarts":1,"container_health":["up","up","up","up","up","down","down","up","up","up","up","up"],"unit_health":["up", ...],"samples":21}
```

This covers discovery, mapping, metrics, health transitions, and restart
detection in about 30 seconds. The same Podman/systemd fixture does not create
incidents or run AI investigations; those are covered by the separate
`scripts/incident-ai-acceptance.py` process-level fixture below.

## Closed-loop incident → AI → execution → resolution fixture

`scripts/incident-ai-acceptance.py` starts six real local processes without
Kafka, MySQL, or Redis:

- `ingestion-service` with `INGESTION_KAFKA_ENABLED=false`,
  `INGESTION_CONSUMER_ENABLED=false`, `INGESTION_PERSISTENCE_ENABLED=false`,
  and `INGESTION_RATE_LIMIT_ENABLED=false`;
- `ai-analyst` with the mock LLM provider and hash embeddings under a bearer
  token mapped to one tenant;
- `operations-service` with `OPS_INCIDENT_URL` and
  `OPS_AI_INVESTIGATION_URL` pointed at the two processes above;
- the real Rust `ops-control serve` over loopback mTLS;
- the real unprivileged `node-agent serve`, enrolled for `agent-1`;
- the real `ops-helper serve`, unprivileged in the fixture, with an exact
  `capstone-demo.service` allowlist and a compiled fake `systemctl`.

Flow:

1. Create an incident (`OPEN`, version 0), transition it to `INVESTIGATING`
   with an evidence reference, and read list/detail/timeline through the
   operations facade. Another tenant receives 404.
2. Run an AI investigation through the facade, check the stored record keeps
   the tenant-bound `trace_id` and `ai_body`, and confirm it stops at
   `insufficient_evidence`; the AI has no proposal, approval, or execution
   authority.
3. Submit and approve a `service.restart` job with arguments
   `{"unit":"capstone-demo.service"}`. The parameter hash is the canonical hash
   of those arguments, and the job timeline contains `grant_issued`. Transition
   the incident to `MITIGATING` with the authorized job as evidence.
4. Initialize the Rust control plane with `service.restart` registered as a
   helper-backed R3 policy operation, then queue the same job id and arguments
   through `ops-control queue --job-id`. The emitted parameter hash must equal
   the Java job's hash.
5. Start the helper and control plane, then let the unprivileged agent connect,
   receive the assignment, verify the grant, and forward it to the helper. The
   helper re-verifies the grant, enforces the unit allowlist, executes the
   fixed `systemctl` binary, and records a hash-chained audit entry. The agent
   exits only after the server acknowledges the result.
6. Stop the control plane, confirm the job is `Verifying`, re-hash the helper
   audit chain, and record an explicit `succeeded` verification with a bounded
   evidence reference derived from the verified audit hash. Confirm the job is
   `Succeeded`.
7. Transition the incident `MITIGATING` → `RESOLVED` with that verification
   reference, confirm `resolved_at` and the final timeline event, and confirm
   tenant B still receives 404.

Result from the executed run:

```json
{"incident_id":"inc-...","incident_status":"RESOLVED","timeline_events":4,
 "investigation_status":"insufficient_evidence","investigation_root_cause":"confirmed",
 "ai_states":7,"job_id":"job-...","job_state":"AUTHORIZED",
 "execution_state":"Verifying","final_job_state":"Succeeded",
 "verification_evidence":"job:job-...:helper-audit:...",
 "helper_audit_hash":"...","tenant_isolation":"enforced"}
```

The investigation still stops at `insufficient_evidence` by design: the Java
boundary forwards incident id, summary, and evidence only, so the AI cannot
propose, approve, or execute anything itself. The job is authorized by an
explicit operator approval, and the execution plane independently authorizes
and signs the grant.

The helper executes a compiled fake `systemctl`; the real systemctl
path is covered by the helper unit tests and the KVM acceptance run.

### Production Java → execution handoff

The approved Java job can also reach the Rust execution plane without the CLI
bridge. The Java facade stores the exact bounded `arguments` with the job
(`V7__job_arguments.sql`), validates the canonical hash before accepting the
submission, and publishes an enriched `job.authorized` payload:

```json
{
  "schema_version": 1,
  "event_type": "job.authorized",
  "tenant_id": "tenant-a",
  "job_id": "job-...",
  "state": "AUTHORIZED",
  "grant_id": "grant-...",
  "operation_id": "service.restart",
  "operation_version": 1,
  "parameter_hash": "<sha256 of canonical arguments>",
  "playbook_version": 3,
  "arguments": {"unit": "capstone-demo.service"}
}
```

Enable the publisher and consumer with:

```bash
# Java operations facade
OPS_DB_URL=... OPS_OUTBOX_ENABLED=1 OPS_KAFKA_BOOTSTRAP=127.0.0.1:9092 \
  java -jar services/operations-service/target/operations-service-*.jar

# Rust control plane
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 JOBS_REQUESTED_ENABLED=1 \
  ops-control serve --dir <plan-dir>
```

`ops-control` re-validates the tenant, `AUTHORIZED` state, operation version,
exact arguments and canonical hash, applies its own policy and signs its own
grant. Replays are idempotent on `tenant_id + job_id`; a conflicting intent is
rejected. Other-tenant and read-only events are skipped, not treated as errors.
Offsets commit only after a successful local ingest; store or authorization
failures stop `serve` before the offset is committed, so an approval is never
silently dropped. This path is covered by Java
canonical-hash/payload tests, Rust pure-ingest tests for authorization,
idempotency, hash/tenant mismatch and read-only skips, and the opt-in MySQL/Kafka
integration environment. The broker-backed round trip requires a running Kafka
and MySQL and is not part of the default offline suite.

## Live AI → MCP evidence fixture

`scripts/live-mcp-evidence-acceptance.py` starts the real Rust control plane
and agent, then points the AI analyst at the real `ops-mcp` stdio gateway:

- `ops-control init` writes a temporary CA, agent certificates, grant key and
  operator token under a temporary directory;
- `ops-control serve` listens on loopback for the agent (`mTLS`) and operator
  API (bearer token);
- `node-agent serve` enrolls, discovers services, reports inventory, metrics
  and health, and tails one bounded log source from an operator-owned JSON file
  over the session;
- `ai-analyst` receives `AI_ANALYST_SERVICE_MCP_JSON` with the `ops-mcp`
  command, endpoint and `0600` token file;
- the investigation calls `services.list`, `hosts.list`, and per-service
  `services.check_health`, `services.metrics`, `services.anomalies` and
  `services.logs`; the fixture also reads `services.logs` directly and requires
  the exact line written to the demo file.

Result: `service_evidence=live`, discovered services, 1 host, bounded metric
samples, at least one anomaly and one log excerpt in both
`service_evidence_summary` and the `service_evidence` trace event, and
`service_evidence`/`host_evidence` trace events marked `trusted=false`. Health was empty because the fixture configures no
health probes; the tool call itself succeeded. The workflow still stopped at
`insufficient_evidence` because no operation was proposed, which is the
expected fail-closed boundary.

## Root helper on a KVM guest

The helper was installed on the KVM guest (`<vm-hostname>`, Arch Linux, kernel
7.3.7) as a socket-activated root service:

- `ops-helper.socket` listening on `/run/ops-helper/helper.sock`,
  `root:ops-helper 0660`; the agent user `<agent-user>` is in `ops-helper`.
- `ops-helper.service` running as root under the full unit hardening
  (no capabilities, `no_new_privs`, `PrivateNetwork`, `ProtectSystem=strict`,
  systemd `@system-service` filter) plus the helper's own seccomp/Landlock
  profile. The guest kernel reports Landlock ABI 11.
- The grant key was the fixed non-deployment proof key in
  `remote-agent/apps/ops-helper/tests/live_root_helper.rs`.

Executed with the ignored live tests (`--ignored --test-threads=1`), three
consecutive runs, all passing:

```text
restart_of_a_unit_outside_the_allowlist_is_denied ... ok
restart_of_the_allowlisted_unit_is_executed_and_verified ... ok
the_root_helper_still_serves_read_only_diagnostics ... ok
```

The allowlisted `capstone-demo.service` `MainPID` changed after each proof run
(for example 3466 → 3623 → 3652 → 3681), the audit chain recorded the denied
unit and the `completed`/`verified` restart, and a unit outside the allowlist
was denied with `helper_unit_not_allowed`.

What this run corrected in the deployment template: `StandardInput=socket`
prevented systemd from passing `LISTEN_FDS`; the one-process-per-connection
service needs a disabled start-rate limit; the socket directory needs group
traversal; and the helper's sandbox needed the `bind`, `sendto`/`recvfrom`,
`setsockopt`, and related syscalls used by `systemctl`/sd-bus.

Full loop on the same guest: the host control plane queued
`service.restart` with `{"unit":"capstone-demo.service"}`; the unprivileged
agent on the guest advertised the helper-backed capability, received the
assignment, verified the grant, and forwarded it over the helper socket; the
root helper re-verified it, restarted the unit, and confirmed `is-active`. The
control plane recorded the result as `verifying` and then `Succeeded` after an
explicit verification. `capstone-demo.service` `MainPID` changed
(5032 → 5192 in the final run), `ActiveEnterTimestamp` advanced, and the audit
chain recorded `completed`/`verified` (seq 20).

Not verified: rejection of a peer outside `allowed-uid` (cross-UID), and any
production-host deployment.

## Two-VM split and network partition on KVM

A second KVM guest was cloned from the first (`<vm-2>`, `<vm-ip4>`)
while the first (`<vm-1>`, `<vm-ip4>`) was shut down. The control
plane ran on the first guest and the unprivileged agent on the clone, with UFW
opened only for `<vm-subnet>:7443`.

- Baseline: a queued `host.uptime.inspect` job was dispatched, reported, and
  explicitly verified to `Succeeded`.
- Healed partition: a helper-backed `service.restart` was dispatched, and the
  clone's virtual link was cut with `virsh domif-setlink ... down` while the
  privileged helper was still running the restart. After the link was restored,
  TCP retransmission delivered the single result; the job reached `Verifying`
  and then `Succeeded`, and the unit had restarted once.
- Persistent partition with control-plane restart: the link was cut the same
  way and the control plane was killed during the partition. The helper still
  completed and verified the restart (the unit's `MainPID` changed), but the
  agent observed a connection reset and could not deliver a result. The job
  stayed `Dispatched`; after the link was restored a freshly connected agent
  received no re-dispatch of that job. It was explicitly reconciled to
  `UnknownOutcome` with reason `network_partition`, and the unit had restarted
  exactly once.

The KVM guests are development VMs; this is not a production network-partition
claim. Frame loss/duplication/reordering and per-process network attribution
remain unverified.

## Split topology on a single KVM/VPS guest

Verified: the control plane (`ops-control`) ran on this host and the
unprivileged `node-agent` ran on a KVM guest (`<agent-user>`/`<vm-hostname>`), connected over
mTLS to `<host-ip4>:7443`. A queued job was dispatched, executed
(`host.uptime.inspect`), and recorded `Succeeded`; the agent reported
`results_accepted: 1` and exited 0.

Procedure: [docs/remote-agent-vps.md](remote-agent-vps.md).

Not verified: multi-VPS behavior or network partitions (a second node is not
available), and per-process network attribution on the guest.

## Not verified here (external)

- host-root installation of the helper and real privilege separation;
- a real HSM/PKCS#11 token, public CA, or live EST/ACME server;
- hosted LLM/embedding providers, a deployed OTel collector/Langfuse, or
  Multi-VPS measurements;
- production IdP, MySQL/Kafka cluster, or the observability Compose images.

These are labelled unimplemented or external in `docs/plan.md`; no result above
should be read as evidence for them.
