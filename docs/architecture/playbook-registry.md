# Playbook Registry

**Status:** Implemented and tested as a Rust library (`agent-playbook`). It is
not yet wired into grant issuance or the control-plane API: the grant binds a
`playbook_version`, but no control-plane call currently consults this registry.
That integration gap is explicit below.

## 1. Contract

A playbook is a predefined operational procedure, not an AI-authored command:

```text
playbook_id, version, description, supported_os,
required_capabilities, operation_id, operation_version,
risk_class (R0..R4), approval_required,
timeout_ms, max_output_bytes, idempotent,
verification_steps, recovery_procedure, parameter_hash
```

`PublishedPlaybook` adds the schema version, the SHA-256 content hash, the
publisher key ID, and the Ed25519 signature over the content-hash bytes.

## 2. Properties

- **Immutable versions.** Republishing `(playbook_id, version)` is accepted only
  when content hash and signature are byte-identical. Any change returns
  `playbook_immutable_version` and requires a new version.
- **Signed content.** The registry trusts explicit publisher keys. An unknown
  publisher is rejected, and a signature is verified over the content hash, so
  a signature cannot be moved to different content.
- **Registered operations only.** `operation_id` must parse in
  `agent-protocol`, and `operation_version` must equal its registered version.
  An AI cannot invent an operation.
- **Risk rules.** R3/R4 require `approval_required = true`; R0 cannot require
  approval. Timeout is capped at 5 minutes and output at 64 KiB.
- **Bounded selection.** `select` checks the exact canonical parameter hash and
  requires the session's granted capabilities to cover the playbook. It returns
  a `PlaybookSelection` with risk, approval requirement, content hash, timeout,
  and output bound.

No playbook contains a shell command, an executable body, or an LLM prompt.

## 3. Tests

```text
agent-playbook   5 tests
```

Covered: signed publish and selection; immutable-version idempotency and
conflict; tampered content, bad signature, and untrusted publisher; unknown
operation, wrong operation version, approval/risk mismatch, zero timeout;
parameter-hash and capability mismatch; unknown version.

## 4. Not implemented

- Wiring the registry into `agent-control-plane::submit` or grant issuance so a
  job cannot name an unpublished playbook version.
- A durable playbook table or signed distribution mechanism.
- Playbook content addressed by the grant itself (the grant binds only the
  numeric `playbook_version`).
- Integration with the Java operations service or MCP gateway.
- An operator UI for publishing or retiring playbooks.

The publisher signing key is supplied in-process for tests; production key
custody is not implemented.
