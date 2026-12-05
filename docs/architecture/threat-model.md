# Threat Model

**Scope:** the Rust remote-operations track, the AI investigation workflow, the
Java operations facade, and their local integration. The ingestion/lakehouse
path is covered by its own historical docs.

**Status:** This is a living design document. Controls marked *implemented* are
covered by tests in this repository. Controls marked *missing* are not claimed.

## 1. Trust boundaries

```text
operator / approver            untrusted input, authenticated at the API
    |
control API (bearer + mTLS)    trusted after authentication
    |
policy + signed grant         trusted only when signature and binding verify
    |
unprivileged agent            untrusted by the helper
    |
privileged helper             independent verifier, no network, local allowlist
    |
managed host                  untrusted output; treated as evidence, never instructions
```

The AI service is never an approval authority and never holds a signing key.
The MCP gateway is an allowlisted adapter, not an executor.

## 2. Threats and controls

| Threat | Controls implemented | Residual risk / missing |
|---|---|---|
| Unauthorized enrollment | Single-use hashed tokens, binding checks, expiry, durable consume-only-on-success | No production identity provider; token delivery is operator responsibility |
| Agent impersonation | mTLS client certificate, CA record verification at gRPC Open, certificate-to-enrolled-tenant/host/agent binding | Certificate theft is not detected; no OCSP/CRL distribution to peers |
| Cross-tenant access | Tenant-scoped store keys, bearer token bound to one tenant, per-RPC body/tenant comparison, tenant-scoped audit queries | One local file holds all tenants; no database row-level isolation |
| Replayed grants | Single-use nonce cache, short TTL, exact binding, replay tests | Cache is per-process; a restart forgets seen nonces until the grant expires |
| Modified parameters | Canonical parameter hash verified before execution; grant binds the hash | Canonicalisation is v1 JSON-object only |
| Forged grant | Ed25519 signature over canonical binding, trusted key ID | Signing key custody is in-process; no KMS/HSM or rotation |
| Approval bypass | Separate approval port, separation of duties, exact digest, policy effect, AI has no approval tool | Approver identity in the Java facade comes from a header in local mode |
| AI-generated command injection | Typed operation registry, diagnostics allowlist, no shell/SQL/path tool, playbook registry | The CLI does not yet consume assignments through the gate |
| Prompt injection in diagnostics | Tool output marked untrusted, instruction-like lines filtered, evidence typed, no tool output can become policy or approval | Best-effort text filtering, not a complete classifier |
| Secret leakage into prompts/traces | Redaction in the execution core, MCP results, workflow traces, and telemetry; audit summaries omit args/output | Best-effort pattern redaction; novel formats can pass |
| Privilege escalation via agent | Agent runs unprivileged (`ops-agent`), `NoNewPrivileges`, systemd sandbox template, helper is the only elevated path | The real root helper is not implemented or verified |
| Helper as a root shell | Typed bounded protocol, peer UID check, independent grant verification, local allowlist, no network | Backend is an in-process mock; no seccomp/landlock profile is active |
| Replayed / duplicated jobs | Durable dispatch before send, no blind retry, `unknown_outcome`, idempotent intent digest, explicit reconciliation | At-least-once outbox can duplicate a Kafka message; consumer dedupe is not implemented |
| Audit modification | Append-only fsynced logs for control, journal, PKI metadata, helper audit, telemetry | No tamper-evident hash chain or external anchoring |
| Unbounded resource use | Bounded queues, channels, message sizes, output limits, timeouts, registry caps | No production load test or memory measurement |
| Compromised agent | Helper independently verifies grants and parameters; control plane records every dispatch | A compromised agent can still send results it fabricates; result verification is procedural, not cryptographic |

## 3. Explicit non-claims

- No claim of exactly-once delivery across MySQL, Kafka, gRPC, and a remote
  host. Each boundary documents at-least-once or at-most-once behaviour.
- No claim that a successful command resolved an incident. Verification is
  separate evidence.
- No claim that the AI's diagnosis is correct.
- No claim of production privilege separation: the root helper, CRL
  enforcement, KMS custody, and a deployed control plane are not implemented.
- No claim of production authentication: bearer tokens and headers are local
  slices.

## 4. Attack surface inventory

- HTTP: ingestion API, operations REST facade, AI analyst endpoints.
- gRPC: agent transport (mTLS), control API (bearer + optional mTLS).
- Kafka: ingestion and outbox topics.
- Unix socket: helper protocol.
- Files: control store, journal, PKI metadata, helper audit, telemetry export.
- External: hosted LLM and Qdrant (not exercised offline).

## 5. Security test coverage

Implemented tests include: revoked/expired/unknown certificates, wrong
certificate-to-agent binding, replayed grants and session tokens, tampered
grants, parameter mismatch, self-approval, policy denial, uncertain sends not
retried, outbox at-least-once replay, prompt-injection filtering, tenant
mismatch, and redaction of secrets in results, traces, telemetry, and helper
audit records.
