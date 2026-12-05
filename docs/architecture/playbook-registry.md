# Playbook Registry

**Status:** Implemented and tested as a Rust library (`agent-playbook`) and
wired into `agent-control-plane::submit` when a registry is configured. The
control API does not yet construct a control plane with a registry, and the
grant binds only the numeric `playbook_version`, not the playbook content hash.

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

## 4. Control-plane integration

`ControlPlane::with_playbook_registry` enables an exact check before a grant is
issued: the operation, operation version, playbook version, and parameter hash
must resolve to exactly one published playbook. Ambiguity is an error. If the
playbook declares `approval_required`, submission without an approval is
rejected even when the policy set would allow it. A test proves an unpublished
playbook version is rejected and leaves no job behind.

## 5. Not implemented

- Constructing the control API or transport with a playbook registry.
- Binding the playbook content hash into the signed grant.
- A durable playbook table or signed distribution mechanism.
- Playbook content addressed by the grant itself (the grant binds only the
  numeric `playbook_version`).
- Integration with the Java operations service or MCP gateway.
- An operator UI for publishing or retiring playbooks.

The publisher signing key is supplied in-process for tests; production key
custody is not implemented.
