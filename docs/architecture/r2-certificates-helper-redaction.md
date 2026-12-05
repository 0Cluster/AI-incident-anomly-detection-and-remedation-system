# R2 — Certificate Lifecycle, Helper Boundary, and Redaction

**Status:** Partially implemented; this document keeps the R2 snapshot. R2b
later added durable certificate metadata and gRPC revocation enforcement.
Certificate issuance/rotation/revocation and a typed helper protocol exist as tested libraries. The real privileged helper
binary, root privilege separation, installed Unix-socket service, durable
certificate records, CA key custody, CRL enforcement in the TLS verifier, and
end-to-end TLS-1.3-only transport are **not implemented or not verified**.

This document separates the implemented library slices from the blocked
deployment work.

## 1. Certificate authority library (`agent-pki`)

Implemented:

- generate an in-memory self-signed CA for bootstrap/tests;
- load a CA from PEM certificate and private key;
- issue a leaf certificate bound to tenant, host, agent, SAN, and use
  (`client` or `server`);
- random unique serial numbers and SHA-256 fingerprints;
- rotation that issues a new leaf and revokes the old serial as `superseded`;
- idempotent revocation with a reason code, rejecting a conflicting reason;
- signed CRL generation containing every revoked serial;
- `tls13_server_config`, which requires a client certificate from the supplied
  CA and builds a TLS-1.3-only rustls server configuration.

Records contain no private key and no PEM. An issued leaf private key is
returned once and `Debug` redacts both PEM fields.

Not implemented:

- durable certificate records or a certificate table;
- CA private-key custody (KMS/HSM, file permissions, rotation);
- CRL/OCSP enforcement in the transport verifier;
- certificate renewal automation, EST/ACME, or revocation propagation;
- binding the mTLS client certificate identity to the agent ID;
- using the generated TLS-1.3 configuration in `agent-transport`. The transport
  still builds its Day 15 tonic TLS configuration; a TLS-version decision for
  the live transport is therefore **not enforced end-to-end**.

Tests: 5. They parse issued certificates and a CRL with `x509-parser`, verify
serial/fingerprint/SAN/validity, exercise rotation and revocation, and build a
TLS-1.3 server config. The private key is never asserted into a record.

## 2. Typed helper boundary (`agent-helper`)

Implemented library behavior:

- a versioned, length-prefixed JSON request/response frame over a Unix-domain
  socket, bounded to 256 KiB;
- peer-UID check with `SO_PEERCRED` before reading the frame;
- server-side re-verification of the Ed25519 grant, approval, binding, expiry,
  nonce, and canonical parameter hash;
- the backend is invoked only after authorization succeeds;
- a typed `HelperBackend` execution and post-execution `verify` hook;
- a `HelperAudit` summary that omits arguments, output, grants, and approvals;
- validation that a `Completed` response carries a result and that error codes
  are bounded machine strings.

Tests: 7, over a real Unix socket with a mock backend:

- a valid grant executes once and reports verification;
- a parameter mismatch is denied before the backend runs;
- a replayed grant is denied on the second use;
- a wrong peer UID is rejected;
- an oversized frame is rejected without dispatch;
- a backend error is reported as denied;
- response validation rejects `Completed` without a result.

Not implemented / not verified:

- no root/setuid helper binary is shipped or installed;
- no real privilege separation can be verified in this environment;
- the backend is an in-process trait; no R1+ privileged operation exists;
- no systemd unit, socket activation, seccomp/landlock profile, or sandbox;
- the returned audit can now be persisted to a durable, fsynced JSONL sink
  (`FileAuditSink`) containing only the secret-free summary;
- no broker/client reconnect, concurrency, or timeout test beyond the socket
  read/write timeout.

## 3. Redaction (`agent-redaction`)

Implemented:

- deterministic redaction of PEM private key blocks;
- `Bearer <token>` credentials;
- sensitive `key=value` and `key: value` pairs, including quoted values and
  header-style `Authorization: Bearer ...`;
- common token prefixes (`sk-`, `ghp_`, `xoxb-`, `AKIA`, ...);
- three-segment JWT-looking values;
- recursive JSON redaction by sensitive key and by string value;
- a 64 KiB input bound: oversized input is replaced wholesale with
  `[REDACTED_OVERSIZED_INPUT]` so a partial scan cannot leak a half-secret;
- a JSON nesting bound.

The execution core (`agent-core`) now redacts collected diagnostics before the
output-size check and before the value can reach a result payload, prompt,
trace, or log.

Tests: 10 in `agent-redaction`, plus one `agent-core` test proving a fake
diagnostic's `password` and `token=` fields are redacted before return.

Not implemented:

- redaction is best-effort, not a security boundary; novel formats can pass;
- no entropy-based detection, language-model prompt firewall, or data-loss
  prevention;
- no trace/log exporter is wired to the redactor;
- no audit of redaction counts or alerting on repeated secret exposure;
- no fuzzing or adversarial corpus was run.

## 4. Phase status

| Area | State |
|---|---|
| CA-side issue/rotate/revoke/CRL library | Implemented, tested |
| Durable certificate records and CA key custody | Not implemented |
| TLS 1.3-only enforcement in the live transport | Not implemented |
| Typed helper protocol and local grant check | Implemented, tested with mock backend |
| Real root helper / privilege separation | Not implemented; not verifiable here |
| Redaction library and core execution wiring | Implemented, tested |
| Redaction in exported telemetry | Not implemented |
| MCP remote-operation tools | Not implemented (R3) |
| OpenTelemetry / Langfuse / load and failure tests | Not implemented (R4) |
