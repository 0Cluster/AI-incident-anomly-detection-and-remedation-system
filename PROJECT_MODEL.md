# Project Model and Architecture Decisions

## Vision

Build a portfolio-quality **Distributed AI Event and Incident Intelligence Platform** that demonstrates the full path from raw operational events to an AI-assisted incident investigation:

```text
events -> bounded ingestion -> durable stream -> processing/correlation
       -> lakehouse tables -> SQL/analytics -> incident context -> AI investigation
```

The master product specification extends this into a unified infrastructure
operations platform with a Rust remote agent, policy-controlled jobs, human
approvals, signed execution grants, and verified remediation. The earlier Rust
LSM-tree idea is deferred; the Rust track is now the remote agent.

Historical increments: Day 2 built bounded, observable ingestion; Day 3 added
asynchronous MySQL persistence, internal incident versioning, and a Redis
admission limiter; Day 4 added database-enforced epoch fencing, transactional
incident audit rollback, and a Resilience4j breaker; Day 5 added an idempotent
Kafka producer; Day 6 added a bounded, resilient consumer with manual offsets,
idempotent MySQL replay, and retry/DLQ handoff; Day 7 added the Flink 2.0
detection job; Day 8 added the Iceberg/Trino lakehouse; Day 11 added the
tenant-scoped Qdrant retrieval and AI analyst slice; Day 12 added the bounded
ReAct investigator and read-only Platform MCP server.

Remote-operations increments: Day 13 added the unprivileged Rust R0 diagnostics
core; Day 14 the durable job journal with `unknown_outcome`; Day 15 the
versioned Protobuf contracts, hashed single-use enrollment, heartbeats, and mTLS
gRPC streaming. R1a added the durable tenant-scoped control store; R1b wired
durable enrollment into the transport; R1c added exact-match central policy,
bound approvals, Ed25519 grants, the local gate, durable authorization, an
authorized-only outbox, and a control-plane facade; R1d added durable session
resume with rotating hashed tokens; R1e carried persisted grants in
`JobAssignment` and verified them before job journaling; R1f added the versioned
control API and explicit reconciliation without requeue; R1g added tenant-bound
bearer authentication with hashed tokens, mTLS, and failed-send reconciliation;
R1h unified planning and reconciliation in one shared dispatch coordinator;
R2/R2b added CA-side certificate lifecycle, durable certificate metadata, DER
revocation/expiry checks at gRPC Open, a typed Unix-socket helper protocol with a
durable secret-free audit sink, and deterministic redaction; R2c bound the
client certificate to the enrolled tenant/host/agent identity; R3 added an
allowlisted MCP remote-operation gateway; R4 added bounded redacted telemetry
and deterministic synthetic-load tests. The agent runner now closes the
execution loop (`serve` connects over mTLS, sends heartbeats, executes through
the gate, reconnects with backoff, and shuts down gracefully), the operator
console exposes pending/plan/job/reconcile commands, the signed playbook
registry is enforced on submission when configured, and the Java operations
facade has a MySQL-backed repository with a transactional outbox, Kafka relay,
and bounded consumer with retry/DLQ.

## Platform planes

One product, four planes. The full architecture notes are organized the same way
in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

```text
 Data Plane          Intelligence Plane      Control Plane           Execution Plane
 events, storage  ->  evidence, hypotheses -> policy, approval,   ->  managed Linux hosts
 Kafka, Flink,        AI workflow, MCP        grant, dispatch,        node agent, mTLS,
 lakehouse            gateway                 API, audit, identity    journal, gate, helper
```

### Control Plane

Owns durable metadata, identity, policy, approvals, signed grants, dispatch
orchestration, versioned APIs, operator tooling, playbooks, and audit.

- **Implemented locally:** Rust append-only control store, enrollment and
  session records, exact-match policy, bound approvals, Ed25519 grants, shared
  dispatch/reconciliation, `control.v1` gRPC API with tenant-bound bearer
  tokens and mTLS, Java operations REST facade with MySQL repository and
  transactional outbox, operator console, signed playbook registry, CA-side
  certificate metadata and revocation checks.
- **Not implemented:** production identity provider, token rotation/revocation,
  CA and signing-key custody (KMS/HSM), external CRL/OCSP, distributed queue or
  cross-process job ownership, distributed leases/leadership.

### Data Plane

Owns event movement and storage: bounded ingestion, MySQL persistence, Redis
admission limits, Kafka producer/consumer paths, Flink 2.0 detection, and the
Iceberg/Trino lakehouse.

- **Implemented Day 2–8 and documented historically:** the event API, durable
  persistence, fenced incident writes, idempotent producing and bounded
  consuming, event-time anomaly detection, and append-only lakehouse tables.
- **Not re-verified in the latest increment:** live Kafka/MySQL/Trino and the
  full data-plane suite were not re-run here.

### Intelligence Plane

Owns investigation and proposal: incident summarization, evidence collection,
retrieval, hypothesis generation, diagnostic selection, root-cause assessment,
remediation proposals, and post-execution verification.

- **Implemented locally:** FastAPI AI analyst slice, Qdrant retrieval, bounded
  ReAct runtime, read-only Platform MCP server, the explicit investigation
  workflow with policy/approval/grant/execution/verification ports, local trace
  export, and the MCP remote-operation gateway.
- **Hard boundary:** the AI never approves its own proposal, never holds a
  signing key, and never executes arbitrary commands. Tool output is untrusted
  data, filtered and redacted before it can reach a prompt or trace.
- **Not implemented/verified:** hosted LLM and Langfuse integration, live
  Qdrant in the latest run, and a deployed MCP service.

### Execution Plane

Owns what runs on or next to a managed host: the unprivileged node agent, the
mTLS transport, enrollment and session resume, the durable journal, the local
grant gate, the runner/serve loop, the helper boundary, certificate
enforcement, deployment artifacts, and telemetry.

- **Implemented locally:** six bounded R0 diagnostics, journal recovery, mTLS
  bidirectional gRPC, hashed enrollment, rotating session resume, grant
  verification before execution, typed helper protocol with durable audit,
  runner/serve with heartbeats and graceful shutdown, redacted telemetry,
  bounded service discovery/monitoring/health checks, and measured
  one-shot/idle resource use.
- **Not implemented:** a real root/setuid helper and verified privilege
  separation, systemd deployment (templates only), TLS-1.3-only enforcement in
  the live transport, and external telemetry exporters.

## What the platform is for

The target user is an on-call engineer or platform team facing a flood of events:

- payments fail,
- latency spikes,
- deployments change,
- downstream errors fan out.

The platform should ingest those events safely, preserve enough context to correlate them, and support an investigation workflow that explains what changed and what to inspect next. The AI layer must be grounded in retrieved evidence, not allowed to invent incident facts.

## The two resume projects

### Project A: Distributed AI incident platform

Planned capabilities, in order:

1. **Bounded ingestion** (implemented Day 2): validate and admit events without allowing overload to become unbounded memory growth.
2. **Durable state** (implemented Day 3): workers persist events to MySQL; incidents have an optimistic version; Redis enforces a per-source sliding-window quota.
3. **Fenced incident writes and resilience** (implemented Day 4): epoch registration is forward-only, protected updates require epoch + version, audit rows share the transaction, and Resilience4j guards the write path.
4. **Kafka producer boundary** (implemented Day 5): validated events are published asynchronously to `events.raw.v1` by one shared idempotent producer. Day 3 persistence and Day 5 publishing do not make queue admission durable.
5. **Kafka consumer and handoff boundary** (implemented Day 6): one bounded consumer, explicit next-offset commits, idempotent MySQL replay, malformed-to-DLQ, transient-to-retry handoff, cooperative rebalances, and bounded shutdown. Retry re-drive, delay scheduling, outbox, and exactly-once remain planned.
6. **Lakehouse analytics** (implemented Day 8): append-only Iceberg tables written through a local REST catalog and MinIO, queried through Trino; Paimon is a stretch option, not the baseline.
7. **Incident correlation and detection** (planned): normalize signals into incident candidates with evidence; the Day 3 incident table/version is the foundation, not the public workflow. Day 7 provides basic event-time anomaly alerts; correlation is still future work.
8. **AI investigation** (partially implemented): the bounded ReAct investigator, retrieval, and the explicit investigation state machine exist as local slices with a mock/offline path; hosted Groq-backed generation is unverified without credentials, and the Java incident API is not yet wired to the workflow.
9. **Operational hardening** (planned): observability, security boundaries, load tests, failure drills.

### Project B: Rust remote operations agent

Day 13 added an offline foundation: typed R0 host diagnostics, a deterministic
local allowlist, bounded `/proc`/`statvfs` collectors, explicit failure statuses,
and a CLI. Day 14 added a durable append-only job journal: intent is persisted
before dispatch, duplicate assignment is idempotent, a crash is reconciled as
`unknown_outcome`, and a non-idempotent unknown outcome cannot be retried
automatically. Day 15 added versioned `agent.v1` Protobuf contracts, a
bidirectional gRPC stream, mTLS with a pinned CA and client certificates,
single-use enrollment tokens stored only as hashes, a transport-agnostic
session with heartbeat sequencing and replay checks, and assignment that is
written to the journal before it is sent. R1a added a local durable control-plane
store for host and agent registration, enrollment hashes, durable job intent,
dispatch records, and terminal state. R1b made the transport consume enrollment
through that store instead of the in-memory authority, persisting the consumed
session ID and keeping only token hashes. R1c added exact-match central policy,
bound approvals, Ed25519-signed execution grants, a local grant gate, durable
job authorization, an authorized-only outbox, and a control-plane facade. R1d
added durable session registration and resume with rotating hashed tokens and a
bounded reconnect backoff. R1e added `GrantEnvelope` in `JobAssignment`, an
mTLS dispatch adapter over the durable control store, and assignment-boundary
verification. R1f added a versioned control API, dispatch plans from persisted
grants, and explicit terminal reconciliation without requeue. R1g added
tenant-bound API authentication with hashed tokens, mTLS, and failed-send
reconciliation in the transport adapter. R1h added one shared dispatch and
reconciliation coordinator used by both the control API and transport adapter.
R2 added a CA-side certificate lifecycle library, a
typed Unix-domain-socket helper protocol with server-side grant verification, a
mock backend, and a durable secret-free audit sink, plus deterministic
text/JSON redaction wired into the execution core. R2b added durable certificate
metadata and DER revocation/expiry verification at gRPC Open; R2c bound the
client certificate to the enrolled tenant/host/agent identity. R3 added an
allowlisted MCP remote-operation gateway, and R4 added bounded redacted
telemetry with synthetic-load tests. The agent runner closes the execution loop
(`serve`: mTLS connect, heartbeats, gate-verified execution, result reporting,
reconnect backoff, graceful shutdown), the operator console exposes
pending/plan/job/reconcile, and the playbook registry is enforced on submission
when configured. Still planned or partial: a production identity provider,
token rotation/revocation, CA and signing-key custody, external CRL/OCSP
enforcement, a distributed queue or cross-process job ownership, a deployed
executor service, distributed job/session ownership, a MySQL certificate table,
a real root helper with verified privilege separation, a deployed MCP service,
OpenTelemetry/Langfuse exporters, and production load testing.

The earlier Rust LSM-tree key-value engine is deferred and is not part of the
remote-operations claims. It is intentionally not mixed into the Java ingestion
service or the agent workspace.

## Day 3 through Day 6 architecture model

```text
                       +-------------------------------------------+
                       |             IngestionRuntime               |
                       |                                           |
HTTP request  -------> | HttpApi (JDK HttpServer)                  |
                       |   +--> body/Content-Type/timestamp checks  |
                       |   +--> EventValidator (422/400)             |
                       |   +--> EventPayload (deep copy)             |
                       |   +--> Redis Lua limiter                    |
                       |          allowed | 429 | 503 fail-closed   |
                       |   +--> EventAdmissionService                |
                       |             |                             |
                       |   BoundedEventQueue (non-blocking offer)    |
                       |             |                             |
                       |             v                             |
                       |   fixed platform worker pool                |
                       |       CompositeEventProcessor               |
                       |       +--> JdbcEventProcessor --> MySQL     |
                       |       +--> KafkaEventProcessor --> raw topic|
                       |                                           |
                       |   KafkaConsumerLoop (sole owner thread)     |
                       |       +--> poll/pause/resume/seek/commit    |
                       |       +--> BoundedWorkerDispatcher          |
                       |              +--> ConsumerRecordProcessor   |
                       |                   +--> JdbcEventProcessor   |
                       |                   +--> retry/DLQ producer   |
                       |                                           |
                       | shutdown: HTTP -> executor -> drain ->      |
                       |   consumer wakeup/drain/commit -> dispatcher|
                       |   -> handoff producer -> raw producer -> DB |
                       +-------------------------------------------+
```

Day 3 through Day 6 components:

- `HttpApi`: existing routes/statuses plus `429` rate-limited and `503` limiter-unavailable mapping.
- `RedisSlidingWindowRateLimiter`: one Lua script; Redis `TIME` is the clock; one sorted-set key per event `source`.
- `EventAdmissionService` / `BoundedEventQueue`: unchanged Day 2 admission semantics. The limiter runs before this path.
- `JdbcEventProcessor`: worker-side event insert behind `EventProcessor`; idempotent duplicate handling and bounded retries for transient SQL states.
- `Database`: one owned HikariCP pool plus Flyway migrations.
- `JdbcEventRepository`: `events` PK idempotency and read-back.
- `JdbcIncidentRepository`: read/list plus package-private fenced write primitives. There is no public version-only transition.
- `JdbcIncidentWriter`: owns the epoch registration and the transaction containing the protected update and audit row.
- `TrustedIncidentEpochProvider`: the explicit trusted seam for resolving an ownership epoch. No lease-backed implementation is shipped.
- `ResilientIncidentWriter` / `IncidentCircuitBreaker`: Resilience4j wrapper around every incident write; business exceptions are ignored, dependency failures are counted.
- `KafkaProducerWrapper`: one shared idempotent producer for the process; keyed by `source`, JSON value from the existing `EventPayload`, asynchronous completion.
- `KafkaEventProcessor`: waits for the producer future on the worker thread; failure/timeout becomes a worker failure, never success.
- `CompositeEventProcessor`: MySQL write first, Kafka publish second when both are enabled; the two operations are not atomic.
- `KafkaConfig`: environment-driven bootstrap servers, topic, client id, and bounded publish/close timeouts.
- `KafkaConsumerConfig`: environment-driven consumer group, raw/retry/DLQ topics, poll/commit/rebalance/shutdown bounds, and topic-separation validation.
- `KafkaConsumerLoop`: sole owner thread for `subscribe`, `poll`, `pause`, `resume`, `seek`, `commit`, and `close`; commits explicit next offsets only after a safe completion.
- `BoundedWorkerDispatcher`: fixed consumer workers behind a bounded dispatch queue; workers never touch the consumer.
- `ConsumerRecordProcessor`: worker-side decode/persist/handoff policy; waits for retry/DLQ broker acknowledgement before declaring a record safe.
- `EventDecoder`: byte-size ceiling, raw JSON decode, existing schema validation, and permanent-vs-transient classification.
- `KafkaHandoffPublisher` / `HandoffRecordFactory`: separate raw-byte retry/DLQ producer, stable `x-handoff-id`, bounded sanitized headers, and Base64 DLQ envelope.
- `PartitionOffsetFrontier`: per-partition contiguous next-offset accounting, including out-of-order completion tests.
- `ConsumerMetrics` / `ConsumerMetricsSnapshot`: process-local consumer counters and gauges exposed through `/healthz`.
- `Day3Resources`: lifecycle owner for the pool, Redis client, raw producer, handoff producer, and consumer; closed only after workers drain and the consumer owner stops.
- `IngestionRuntime`: unchanged bounded shutdown ordering plus dependency close at the end; `/healthz` includes the breaker and consumer snapshots but is not a Kafka readiness probe.

Day 4 incident write path (internal; no public incident route):

```text
Database.incidentWriter()
  -> ResilientIncidentWriter                    [process-local breaker]
       CLOSED / HALF_OPEN -> JdbcIncidentWriter [one InnoDB transaction]
            -> UPDATE incidents
               WHERE incident_id = ? AND epoch = ? AND version = ?
            -> INSERT incident_audit_logs
            -> COMMIT (or ROLLBACK on any rejection/failure)
       OPEN -> IncidentCircuitOpenException; JDBC is not called
```

`epoch` and `version` remain independent: epoch is the ownership fencing token
and moves only forward; version is the row revision and increments on successful
protected updates. A version increment is not proof of leadership. There is no
distributed epoch issuer in this repository.

The Day 2 in-memory request path remains documented in [docs/ARCHITECTURE.md#day-02-ingestion](docs/ARCHITECTURE.md#day-02-ingestion).

## Remote-agent model (Day 13–15 and R1–R4)

```text
node-agent modes
  -> one-shot diagnostic
       -> OperationRequest -> request-id/operation/version/argument checks
       -> LocalPolicy (R0 allowlist) -> bounded Diagnostics -> timeout
       -> 64 KiB result bound -> OperationResult JSON
  -> status --config
       -> strict versioned AgentConfig -> redacted summary (offline)

  -> serve --config
       -> AgentRunner over mTLS
       -> AgentHello (single-use enrollment token, capabilities)
       -> ServerHello -> heartbeat task at the server cadence
       -> JobAssignment
            -> agent-gate: envelope schema, grant signature, issuer,
               tenant/host/environment/agent binding, operation/version,
               parameter hash, playbook version, expiry, approval, nonce
            -> bounded runtime execution (local allowlist still runs)
            -> JobResult (bounded, redacted payload)
            -> journal terminal state + durable control-store result
       -> reconnect with bounded exponential backoff and jitter
       -> graceful Ctrl-C/SIGTERM

control-plane (R1/R2)
  -> agent-control: append-only JSONL + exclusive lock + sync_data
       hosts, agents, enrollment hashes, sessions, jobs, grants,
       dispatch records, reconciliation records
  -> agent-authorization: exact-match policy, bound approval,
       Ed25519 grant, nonce replay cache
  -> agent-dispatch: prepare -> mark dispatched -> send -> reconcile
  -> agent-control-api: control.v1 gRPC (tenant bearer + optional mTLS)
  -> agent-transport: mTLS assignment stream, certificate binding,
       revocation/expiry check at Open
  -> agent-pki: CA lifecycle, durable metadata, DER verification, CRL
  -> agent-helper: typed Unix socket, peer UID, grant re-verification,
       durable secret-free audit
```

The agent is unprivileged and exposes only R0 read-only diagnostics. It has no
shell, SQL, path, URL, tenant, or command argument. Local policy is enforced
independently of any future central policy. Unknown operation names are rejected
without fuzzy matching. Denied, invalid, unsupported, timed-out, and failed
requests never become empty success.

The journal is a single append-only JSON Lines file with one exclusive advisory
lock. It persists immutable intent and a monotonic state machine. A duplicate
assignment with the same intent returns `AlreadyAssigned`; a conflicting intent
returns `Conflict`. Reopening after a crash leaves `running` records in place
until `recover_running` marks them `unknown_outcome`. `begin_retry` refuses a
non-idempotent job, and replay rejects such a transition. The journal stores
machine error codes, never raw exception text. It has no outbox, replication,
cross-process transaction, or result payload.

Enrollment tokens are 256-bit OS-random secrets with an `enr_` prefix. The
authority stores only their SHA-256 hashes and binds each grant to tenant, host,
environment, and a capability set. Consumption is single-use. A binding or
capability mismatch does not consume the token, so an agent can retry a
legitimate grant. The token is carried only inside the mTLS stream and is not
logged.

The v1 transport is a bidirectional tonic gRPC stream over rustls with a pinned
CA and required client certificates. Protobuf envelopes carry an explicit
protocol version and a 1 MiB encode/decode bound. Session records are durable in
the control store (R1d); the live stream handle is in memory.
Heartbeats require strictly increasing sequence numbers. Assignment nonces are
single-use per session and assignment expiry is checked against the control-plane
clock with a 60-second future-skew allowance. A timeout or explicit unknown
outcome is journaled as `unknown_outcome`.

R1a adds the first durable control-plane boundary. `agent-control` stores
tenant-scoped hosts, agents, enrollment hashes, and jobs in one append-only JSON
Lines file with an exclusive lock. Each mutation is appended and `sync_data`d
before the in-memory projection changes. Replay truncates only a torn tail and
fails closed on a corrupt complete record or an unsupported schema version. The
store exposes `pending_jobs(tenant)` as a restart retry set; R1c/R1h later added
the outbox and shared dispatch coordinator on top of it.

R1b makes the transport's enrollment authority pluggable. `AgentSession` accepts
any `EnrollmentConsumer`; `TransportService::with_control_store` selects the
durable store, records the consumed session ID, and persists only the token
hash. At that point session state was still in memory and assignments were
journal-only; R1d later added durable session resume, and R1h/R2c later mirrored
accepted results into the control store and bound certificates to the session
identity.

The Rust remote-operations track is implemented as local libraries and a
loopback-tested service: durable control store and session records,
certificate metadata with revocation checks, central policy, approvals, signed
grants, shared dispatch, a versioned authenticated API, an MCP gateway, a
runner/serve loop, and redacted telemetry. It is not a deployed control plane:
the services bind only in tests, no root helper is installed, and there is no
production identity provider or CA/signing-key custody. The timeout bounds the
caller but cannot cancel an already-running blocking thread; future operations
must use a real cancellation or subprocess-kill path.

## Correctness invariants

1. **No unbounded admission**: the queue has a fixed capacity and `offer` never waits.
2. **No admission after `STOPPING`**: shutdown takes the write lock; admissions that already hold the read lock either finish their offer before STOPPING is published or are rejected. In-flight admission cannot be “half-accepted.”
3. **Admission counters are consistent**: every snapshot satisfies
   `offered = accepted + rejected`.
4. **202 is not durability**: `QUEUED` means the event is in the process-local bounded queue. It does not mean MySQL committed or Kafka acknowledged, and a crash loses queued events.
5. **Body ceiling is real**: bytes are counted while reading; `Content-Length` is only a fast-path check. Chunked requests are covered.
6. **Payload is not retained by reference**: `JsonNode` is mutable, so the record deep-copies on ingest and on access.
7. **Shutdown is bounded**: HTTP grace, executor cleanup, worker drain, and forced cleanup all have time limits.
8. **Payload contents are not logged**: logs use IDs and metadata; `toString` omits payload values.
9. **Failed processing does not kill the worker**: an `EventProcessor` exception increments `failedCount`; the worker continues.
10. **Forced stop is visible**: if the drain deadline expires, the final state is `FORCED_STOP` and remaining queued events are reported.
11. **Loopback by default**: the unauthenticated HTTP listener binds to `127.0.0.1`; exposing another interface requires an explicit configuration change.
12. **Durable event identity**: `events.event_id` is the primary key. A duplicate insert is an idempotent duplicate, not a second row.
13. **Fenced incident protection**: incident updates require the stored epoch and expected version to match. Zero affected rows is a stale-epoch/optimistic conflict, never success.
14. **Registration is forward-only**: a lower epoch cannot replace a higher stored epoch; the same epoch is explicitly idempotent.
15. **Incident transaction discipline**: a successful protected update and its audit row commit together. A rejected update or failed audit insert rolls the whole transaction back. No external call runs inside that transaction.
16. **Breaker classification**: only dependency failures count against the incident write breaker. Stale epoch, optimistic conflict, not found, and invalid input are ignored. OPEN rejects without invoking JDBC; there is no success fallback or retry.
17. **Transaction discipline**: production event writes are single auto-commit statements. No transaction is held open across HTTP/LLM calls.
18. **Limiter atomicity**: prune/count/duplicate-check/add/expire is one Lua script. Concurrent instances sharing the same key cannot exceed quota, and application host time is not used.
19. **Dependency failure is explicit**: Redis failure is fail-closed by default; fail-open is opt-in, logged, and counted in `rateLimiterDegraded`. MySQL event failure is counted as a worker failure after bounded retries, not returned as a successful durable write. Kafka send failure or acknowledgement timeout is also counted as a worker failure, not success.
20. **Kafka idempotence is scoped**: `enable.idempotence=true` covers supported producer retries within the producer session. It does not deduplicate repeated business events, and it does not make the MySQL insert and Kafka publish atomic.
21. **Consumer ownership is single-threaded**: only the owner thread calls the Kafka consumer. Workers return outcomes; they never poll, seek, pause, resume, commit, or close.
22. **Consumer commits are explicit and contiguous**: auto-commit is disabled. The owner commits the next offset only after a database success or an acknowledged retry/DLQ handoff, and a higher completion cannot advance past an unfinished lower offset.
23. **Consumer replay is idempotent at the database**: DB success followed by commit failure replays; `events.event_id` returns `DUPLICATE` and keeps one row.
24. **Handoff identity is stable**: `x-handoff-id` is `originTopic:partition:offset:attempt`. An acknowledged handoff followed by a commit failure may duplicate the handoff, but the identity is stable for a future deduplicating re-drive.
25. **Handoff precedes commit**: a retry/DLQ publish failure or acknowledgement timeout never commits the source offset. The affected partition is paused/blocked until restart or rebalance.
26. **Permanent and transient failures are separated**: malformed/validation failures go to the DLQ; dependency failures go to the retry handoff; retry exhaustion goes to the DLQ.
27. **Consumer shutdown is bounded**: `wakeup()` wakes the owner; drain, commit, dispatcher close, and consumer close have configured deadlines. Late worker completions are fenced by assignment epoch and cannot advance a new assignment.
28. **Consumer replay is not exactly-once**: the consumer provides at-least-once processing. There is no outbox, Kafka transaction, or cross-system atomic commit.

## Technology decisions

| Area | Decision | Status | Reason |
|---|---|---|---|
| Language/runtime | Java 21 | Implemented | Records, pattern switches, virtual threads, modern HTTP client in tests |
| Build | Maven multi-module | Implemented | Standard, reproducible, simple CI story |
| HTTP | JDK `com.sun.net.httpserver.HttpServer` | Implemented | Minimal, explicit, low-overhead learning stack; overrides the brief's Tomcat default |
| JSON | Jackson 2.23 + JSR-310 | Implemented | Mature tree model, strict configuration, ISO-8601 `Instant` support |
| Validation | Explicit validator + two-step parse | Implemented | Clear 400 vs 422 distinction and field-level errors |
| Queue | `ArrayBlockingQueue` | Implemented | Bounded, non-blocking `offer`, simple to reason about |
| Workers | Fixed platform-thread pool | Implemented | Processing concurrency is explicitly capped |
| HTTP concurrency | Virtual-thread-per-task executor | Implemented | I/O-like request handling without a large platform pool |
| Logging | SLF4J + Logback | Implemented | Standard, no framework lifecycle; structured key=value context for Day 3 paths |
| Tests | JUnit 5 + AssertJ | Implemented | Fast unit tests, real HTTP/MySQL/Redis integration tests, deterministic latches |
| Durable state | MySQL 8.0/InnoDB + Flyway | Implemented Day 3 | Durable event/incident rows and a tracked schema |
| Connection pool | HikariCP | Implemented Day 3 | Bounded, configurable JDBC pool owned by the runtime |
| Incident resilience | Resilience4j 2.4 circuit breaker | Implemented Day 4 | Count-based failures/slow calls; no Spring or framework migration |
| Admission limiter | Redis 7 + Lua | Implemented Day 3 | Atomic sliding window for the existing `/events` path |
| Durable stream | Kafka producer/consumer 3.9.0 | Implemented Day 5/6 | Idempotent publishing to `events.raw.v1`; bounded consumer with manual next-offset commits and retry/DLQ handoff. Retry re-drive, outbox, and queue survival remain planned |
| Processing | Flink 2.0 DataStream | Implemented Day 7 | Five-minute event-time anomaly windows, RocksDB checkpoints, `incidents.v1` alerts |
| Lakehouse | Iceberg 1.11 + Trino 476, local REST catalog + MinIO | Implemented Day 8 | Append-only alert table, checkpoint-committed snapshots, `$files`/`$snapshots` and historical reads; Paimon not implemented |
| Retrieval | Qdrant | Implemented Day 11 | Tenant-scoped dense + BM25/RRF runbook evidence; lexical hash embedding by default |
| AI | Groq + offline mock fallback | Implemented Day 11/12; hosted unverified | RAG/ReAct investigation and read-only Platform MCP; hosted calls require credentials |
| Rust remote agent | Rust 1.99 + Tokio + tonic/prost + JSONL journal/control store | Implemented through R4 plus service observability (R0 diagnostics, journal, mTLS transport, control store, enrollment, policy, grants, dispatch, API, MCP, runner, telemetry, bounded service inventory) | Durable job/session state, signed grants verified before execution, certificate-bound sessions, a serve loop, and redacted telemetry; real root helper, KMS custody, and external CRL/OCSP not implemented |

### The Spring Boot override

The original Day 2 brief expected Spring Boot/MVC/Tomcat. The user selected a minimal Java 21 + Maven + JDK `HttpServer` implementation instead. This is a deliberate architectural choice, not an accidental omission:

- The learning objective is admission/shutdown concurrency and bounded overload handling, not framework configuration.
- A smaller stack makes lifecycle ordering and thread ownership explicit and reviewable.
- It demonstrates Java 21 features directly (records, virtual threads, JDK HTTP server).
- The cost is that this is not a production HTTP edge: no TLS, no HTTP/2, no framework ecosystem, and more manual plumbing.

The decision should remain visible in review. If the platform later needs a hardened edge, the HTTP adapter can be replaced while keeping the queue/lifecycle/worker model.

## Scope discipline

Day 3 through Day 6 intentionally did **not** include:

- Kafka transactions, an outbox, a retry re-drive consumer, a delay scheduler, tiered retry topics, or exactly-once delivery. The Day 6 consumer writes a durable retry/DLQ handoff; it does not automatically re-drive it.
- Flink, Iceberg, Paimon, Trino, Qdrant, MongoDB, Cassandra, Kubernetes, or a frontend. Day 7/8 later added the Flink detection job and the Iceberg/Trino lakehouse slice; Paimon, Qdrant, MongoDB, Cassandra, Kubernetes, and the frontend remain future work.
- A durable admission queue, replication, failover, or crash-survival of accepted HTTP events. Broker-record replay is implemented; queue admission is still process-local.
- A public incident API or incident-event relationship.
- Raft, leader election, a distributed lock, or a production distributed epoch issuer.
- Authentication, authorization, TLS, or authenticated tenant identity. The limiter uses the client-supplied event `source`; it is not a security boundary.
- Redis deduplication as an authoritative persistence gate or cross-system atomicity.
- LLM calls, MCP tools, or a production-grade metrics/tracing stack.

`incident_audit_logs` now exists because Day 4 requires a transactional side
effect that rolls back with a rejected update. It is not a general audit search
API.

MySQL, Redis, and Kafka are single local containers on loopback. Their Compose limits are local-development bounds. Kafka replication factor 1 is not HA. See [docs/project-status.md](docs/project-status.md).

The post-capstone work adds a durable control-plane store, mTLS transport,
enrollment and session resume, central policy, approvals, signed grants, a
shared dispatcher, a versioned control API, an MCP gateway, and durable
certificate metadata. This is still not a deployed control plane: the gRPC
services bind only in tests and the `node-agent` CLI is not installed as a
service. There is no installed privileged helper, CA key custody, external
CRL/OCSP enforcement, or production identity provider. The journal and control
store are local files with exclusive locks, not distributed job stores.
systemd units are syntax-checked templates only.

## Performance philosophy

Performance claims are measured, not asserted:

- The service uses virtual threads for HTTP request handling and a bounded platform-thread pool for processing.
- The Day 2 benchmark compares both concurrency models on blocking `Thread.sleep` work.
- Results are reported with percentiles, CPU, approximate heap delta, and caveats.
- The benchmark shows an advantage for virtual threads on sleep-based work; it does **not** claim virtual threads are universally faster. CPU-bound work is different.
- A future service-level load test must measure HTTP throughput, queue saturation, p99 latency, and forced-stop behavior separately.

## Event contract

Accepted JSON shape:

```json
{
  "eventId": "evt-101",
  "eventType": "payment.failed",
  "timestamp": "2026-11-16T12:00:00Z",
  "source": "checkout-api",
  "payload": {"amount": 42, "currency": "USD"}
}
```

Rules:

- All five fields are required.
- Unknown fields are rejected.
- `eventId`, `eventType`, and `source` are non-blank strings up to 128 characters.
- `timestamp` must be an ISO-8601 instant.
- `payload` may be any JSON value except JSON `null`; it is bounded by serialized bytes and nesting depth.
- Duplicate JSON keys are not detected; Jackson's last value wins. HTTP admission does not deduplicate; MySQL worker inserts are idempotent by `eventId` through the primary key. Kafka publishing does not add business-event deduplication; repeated HTTP events can produce repeated Kafka records. The Day 6 consumer deduplicates at the same MySQL `eventId` boundary, but a repeated HTTP event can still produce a repeated Kafka record and a duplicate DB outcome.

This contract is intentionally strict and preserved from Day 2. Schema evolution, retry re-drive, and handoff dedupe semantics remain future work; the MySQL event ID is the durable consumer-side guard. Kafka's idempotent producer is not a business dedupe layer.

## Next model steps

1. Build the retry re-drive path: a bounded consumer for `events.retry.v1`, a documented delay policy, republish with incremented `x-retry-count`, and dedupe based on `x-handoff-id`. Do not claim automated recovery before this exists.
2. Decide whether an outbox replaces the direct MySQL write; keep `202` as queue admission until the queue itself can survive a process restart.
3. Decide the real epoch issuer/lease authority before any multi-node incident writer exists; the current epoch column is enforcement, not issuance.
4. Add service-level load tests and real metrics for the DB/Redis/Kafka paths, including consumer lag, pause time, and breaker-state transitions under sustained failure.
5. Connect incident correlation and AI investigation only after the evidence path is trustworthy; add public incident APIs only with their contract.
6. Finish the deployed-boundary work that remains: a production identity provider and token revocation, CA/signing-key custody, external CRL/OCSP, and a distributed owner for job and session state.
7. Install and verify the privileged helper under real systemd privilege separation before adding any privileged operation; never let the unprivileged agent or MCP layer become a root shell.
8. Add external telemetry exporters (OpenTelemetry/Langfuse) and sustained-load/fault-injection tests.
9. Keep the earlier Rust LSM project deferred and separate from the remote-operations claims.
