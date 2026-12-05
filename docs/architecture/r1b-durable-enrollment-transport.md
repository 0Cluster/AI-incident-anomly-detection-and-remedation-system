# R1b — Durable Enrollment in the mTLS Transport

**Status:** Implemented and tested on loopback as a historical increment. The
transport consumes enrollment grants through the durable `agent-control` store
instead of the in-memory authority. It is still not a deployed control plane.
Later increments added session resume (R1d), central policy/approvals/grants and
an outbox (R1c), certificate lifecycle, a helper protocol, and redaction (R2).
This document keeps the R1b snapshot; see the R1c/R1d/R1e/R2 documents for the newer
boundaries. Live outbox-to-transport dispatch, a control-plane API, a real
privileged helper, and MCP remote-operation tools remain unimplemented.

## 1. Why this increment

R1a added a durable, tenant-scoped store for hosts, agents, enrollment hashes, and
jobs, but the Day 15 transport still used `EnrollmentAuthority` in memory. A
restart of the transport therefore lost every unconsumed token and every
consumed-token record, even though the control store could persist them. The
master specification requires state to be durable and enrollment tokens to be
stored only as hashes. R1b closes that specific gap.

## 2. What changed

### 2.1 Enrollment is authority-agnostic

`agent-enrollment` now exposes:

```rust
pub trait EnrollmentConsumer {
    fn consume(
        &mut self,
        token: &str,
        binding: &EnrollmentBinding,
        session_id: &str,
        now_ms: u64,
    ) -> Result<EnrollmentIdentity, EnrollmentError>;
}
```

Both implementations exist:

- `EnrollmentAuthority` keeps the Day 15 in-memory behavior and ignores the
  session ID because it stores no session field.
- `ControlStore` writes the consumption durably and records the session ID on
  the grant.

`AgentSession::establish` is generic over `EnrollmentConsumer`, so the session
state machine does not know which authority is in use.

### 2.2 Transport enrollment source

`agent-transport` adds:

```rust
pub enum EnrollmentSource {
    Memory(EnrollmentAuthority),
    Durable(ControlStore),
}

impl TransportService {
    pub fn new(authority: EnrollmentAuthority, journal: Journal) -> Self;
    pub fn with_control_store(store: ControlStore, journal: Journal) -> Self;
    pub fn enrollment_is_durable(&self) -> bool;
}
```

`TransportService::new` preserves the Day 15 in-memory path. The durable path
requires the host and agent to be registered in the control store before a token
can be issued. `issue_enrollment` now takes the agent ID and returns a
`PublishedEnrollment` carrying the once-only secret and the persisted hash.

Issuance with the durable source maps control-store failures into enrollment
errors so the transport exposes a single machine-code surface:

| Control-store failure | Enrollment error |
|---|---|
| unknown/mismatched binding | `BindingMismatch` |
| unknown token | `UnknownToken` |
| already consumed | `AlreadyConsumed` |
| expired | `Expired` |
| missing capability | `CapabilityNotGranted` |
| invalid field | `InvalidField` |
| I/O, lock, corruption, unsupported schema | `Unavailable` |

## 3. Consumption path

```text
agent stream hello
  -> protocol version check
  -> AgentSession::establish
       -> EnrollmentConsumer::consume(token, binding, session_id, now)
            memory: in-memory records
            durable: ControlStore::consume_enrollment
                      -> validate grant, binding, capabilities
                      -> append EnrollmentConsumed
                      -> flush + sync_data
                      -> record consumed_at and session_id
  -> session inserted only after a successful consume
```

Properties:

- Only the SHA-256 token hash reaches the append-only log.
- The plaintext token is returned once and is redacted from `Debug`.
- A binding or capability mismatch does not consume the token.
- Reuse returns `enrollment_already_consumed`.
- The consumed session ID is durable and can be audited later.
- The consumed grant survives a transport restart because it lives in the
  control store.

## 4. What is deliberately not wired

- **Job state.** `assign`, `mark_running`, and result handling still use the
  local `agent-journal` only. R1b does not dual-write jobs into the control
  store, so there is no cross-store consistency claim.
- **Sessions.** Connected sessions remain an in-memory map. Restarting the
  transport still requires a new enrollment token; session resume is a future
  increment.
- **Policy, approvals, grants, outbox.** A job can still be assigned without a
  policy decision, approval, or signed grant. The control store records
  enrollment and job state, but it does not authorize execution.
- **Certificates.** The stored Ed25519 public key is still shape-only. The test
  PKI is generated in-process and is not a certificate authority.

## 5. Verification

Environment: Rust 1.99.0, Cargo 1.99.0, Linux, loopback TLS, temporary files.

```text
cargo fmt --all -- --check: PASS
cargo clippy --workspace --all-targets -- -D warnings: PASS
cargo test --workspace: 104 passed, 0 failed

transport 8
control 16
```

The three new transport tests:

1. `durable_enrollment_is_hashed_and_single_use_over_the_wire`
   - registers host and agent in a durable store;
   - issues a token with `with_control_store`;
   - asserts the raw control log contains the hash but not the secret or the
     `enr_` prefix;
   - completes a real loopback mTLS hello;
   - checks the consumed event and session ID appear in the raw log;
   - asserts a second connection with the same token is denied.
2. `durable_enrollment_requires_a_registered_agent`
   - asserts issuance fails with `InvalidField("agent_id")` for an unregistered
     agent.
3. `published_enrollment_debug_redacts_the_secret`
   - asserts the once-only secret never appears in `Debug` output.

The five original in-memory transport tests still pass unchanged.

## 6. Remaining risks

- The control store is a single local file behind one exclusive advisory lock.
  It is not a database, a replication layer, or an outbox.
- There is no log compaction, rotation, quota, or archival policy.
- Tenant isolation is logical, not cryptographic; the file has no encryption at
  rest and is not tamper-proof against a local privileged attacker.
- A successful enrollment does not itself prove the client certificate identity
  matches the agent ID; that binding is still a future design item.
- Durable consumption performs the control-store append and `sync_data` while
  holding the transport's enrollment mutex, on the async connection task. That
  is acceptable for a loopback library and test slice, but a production server
  should move blocking file I/O off the async executor and shard or queue
  enrollment writes.
- No throughput, latency, crash-injection, or long-running measurement was run.

## 7. Later increments

1. ~~Persist and restore session identity and connection metadata without
   reusing the enrollment token.~~ Done in R1d.
2. Integrate control-store job state with the journal, or define a single owner
   for job state, before claiming a consistent job lifecycle. Still open.
3. ~~Add central policy evaluation with a versioned policy record.~~ Done in
   R1c.
4. ~~Add approval binding and Ed25519-signed execution grants over tenant, host,
   agent, operation, version, parameter hash, policy version, playbook version,
   expiry, and nonce.~~ Done in R1c.
5. ~~Add an outbox dispatcher that sends only after the durable grant is
   recorded.~~ Done in R1c as a synchronous library; live transport dispatch is
   still open.
6. ~~Add certificate issuance/rotation/revocation and a TLS-version decision.~~
   Partially done in R2; durable records and live TLS enforcement are open.
