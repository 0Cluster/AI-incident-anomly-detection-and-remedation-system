# R1g — API Authentication, mTLS, and Reconciled Dispatch

**Status:** Implemented and tested on loopback; this document keeps the R1g
snapshot. R1h later moved planning, dispatch-state ordering, and failure policy
into one shared `agent-dispatch` coordinator used by both adapters. The control API now has
tenant-bound bearer authentication, token hashes only at rest, an optional
mTLS server configuration, and tenant checks on every RPC. The transport
dispatch adapter records dispatch before destination/send failures and can
optionally terminate a failed send as `unknown_outcome`. It is still not a
deployed control plane: no tenant identity provider, KMS, token rotation, CRL
enforcement, or operator workflow is implemented.

## 1. Token authentication

`agent-control-api::ApiAuth` is a tonic interceptor:

- tokens are `ctl_` + 64 characters and are provisioned as
  `(tenant, plaintext token)` pairs;
- only SHA-256 token hashes are retained, keyed to one tenant;
- the plaintext is never stored and is redacted from `Debug`;
- `Authorization: Bearer <token>` is required on every RPC;
- the interceptor injects `AuthenticatedTenant` into request extensions;
- every handler compares that tenant with the `tenant_id` in the request body;
  a mismatch is `PermissionDenied`, an unknown or missing token is
  `Unauthenticated`.

This is an API credential check, not a production identity provider. There is
no refresh, revocation list, rate limit, or audit of token use.

## 2. Transport security

`server_tls_config(certificate, private_key, client_ca)` builds a tonic server
configuration that requires a client certificate signed by the supplied CA.
The loopback test proves:

- a client with a CA-signed certificate can call the API over mTLS;
- a client without a certificate cannot establish a channel.

The caller supplies certificate material. There is no ACME/EST, durable CA
store, CRL/OCSP enforcement, or binding between the API client certificate and
the bearer token's tenant.

## 3. Reconciled dispatch

`agent-transport` now records dispatch **before** destination checks and the
send, matching `agent-outbox` ordering:

```text
persist grant + match job + build envelope
  -> mark dispatched
  -> check session tenant/host/agent
  -> assign over mTLS
  -> on failure: report SendFailed, never retry
```

`DispatchFailurePolicy` controls post-dispatch failures:

- `LeaveDispatched` (default) — the job stays `dispatched` for an explicit
  operator decision;
- `MarkUnknownOutcome` — the adapter terminates the job as `unknown_outcome`
  with reason `transport_send_failed`.

`TransportService::reconcile_job`, `reconciliations`, and `control_job` expose
explicit resolution and durable reads from the control store. Explicit
reconciliation is one-shot and idempotent; there is no requeue and no automatic
host-outcome probe.

Pre-dispatch failures (missing authorization, mismatched job, expired grant,
envelope error) do not change job state and are reported without any
reconciliation record.

## 4. Tests

```text
agent-control-api   5 tests (2 new: token binding, mTLS)
agent-transport    13 tests (1 new: reconciled dispatch)
Full workspace    190 passed, 0 failed
```

New coverage:

- missing/unknown tokens are rejected; a valid tenant-A token cannot act on
  tenant B; token hashes never appear in `Debug`;
- mTLS allows a CA-signed client and rejects a certificate-less client;
- a failed send leaves the job `dispatched` under the default policy;
- explicit `unknown_outcome` reconciliation is terminal and idempotent;
- with `MarkUnknownOutcome`, a failed send terminates the job and records
  `transport_send_failed`.

## 5. Remaining risks

- Bearer tokens and client certificates are independent credentials; a stolen
  token plus any valid client certificate is accepted.
- No token rotation, revocation, expiry, or rate limiting.
- mTLS certificate revocation is not enforced; a CA-signed certificate from a
  revoked leaf is still accepted.
- `MarkUnknownOutcome` is conservative but may terminate a job that was in
  fact delivered. It never claims success.
- Automatic reconciliation applies to every post-dispatch failure, including
  an unknown session; operators cannot distinguish those cases in the job
  record beyond the shared reason code.
- API audit events are not exported; only control-store reconciliation records
  are durable.
- No load, fault-injection, or long-running service test was run.
