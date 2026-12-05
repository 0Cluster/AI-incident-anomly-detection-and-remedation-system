# R2b — Durable Certificate Records and Revocation Enforcement

**Status:** Implemented and tested on loopback. Certificate metadata is now
append-only and fsynced, revocation survives reopen, and the mTLS transport can
require every presented client certificate to be known, unrevoked, and inside
its validity window. CA private-key custody, ACME/EST, and certificate-to-agent
identity binding remain unimplemented.

## 1. Durable metadata store

`agent-pki::CertificateStore` is one append-only JSON Lines file with an
exclusive advisory lock. It persists only:

```text
Issued(serial, tenant, host, agent, SAN, use, fingerprint, CA fingerprint,
       issued/expiry)
Revoked(serial, revoked_at, reason)
```

No private key, PEM, or certificate body is written. Replay validates schema
version, sequence, unique serials, and conflicting revocations; a torn tail is
truncated and a corrupt complete line fails closed. `sync_data` runs before an
in-memory projection changes.

`CertificateAuthority::with_store` replays records into the authority. `issue`
and `revoke` append first, then update memory. A rotated certificate revokes the
old serial as `superseded`, and that revocation is durable.

## 2. Revocation / CRL enforcement

`CertificateAuthority::verify_der(presented_der, now_ms)`:

1. parses the presented DER certificate;
2. derives its serial and fingerprint;
3. requires an issued record from this CA with a matching fingerprint;
4. rejects a revoked serial with `pki_certificate_revoked`;
5. rejects a certificate outside its validity window with
   `pki_certificate_expired`.

This is the authoritative record check that a signed CRL represents for peers.
The existing `revocation_list` still generates a signed CRL from the same
record set for distribution; there is no CRL distribution point, OCSP responder,
or external peer-side enforcement in this increment.

`TransportService::with_certificate_authority(authority)` applies the check in
the gRPC `Open` method before a stream is created. A missing client certificate
is `Unauthenticated(client_certificate_required)`; a revoked one is
`Unauthenticated(pki_certificate_revoked)`. This is in addition to rustls chain
validation, not a replacement for it.

## 3. What is still not implemented

- CA private-key custody (KMS/HSM, file permissions, rotation);
- loading a CA from PEM together with its durable store in one step;
- ACME/EST enrollment or renewal automation;
- binding the client certificate identity to the enrollment/session agent ID;
- CRL/OCSP consumption by external peers or the rustls verifier itself;
- a certificate renewal scheduler or expiry alerting;
- a UI for certificate inventory or revocation.

The TLS-1.3-only `tls13_server_config` helper still exists in `agent-pki`, but
the live `agent-transport` TLS configuration remains the Day 15 tonic/rustls
configuration. TLS-version pinning is not enforced end-to-end.

## 4. Tests

```text
agent-pki         7 tests (2 new: durable reopen, verify DER)
agent-transport  15 tests (2 new: known and revoked certificate over mTLS)
Full workspace  199 passed, 0 failed
```

Coverage includes:

- issued and revoked records survive closing and reopening the store;
- a known DER certificate verifies; an unknown CA's certificate, an expired
  one, and a revoked one are rejected with stable codes;
- a CA-signed client certificate can open a session;
- a revoked client certificate is rejected at `Open` with
  `pki_certificate_revoked`.

R2c later bound the presented client certificate to the enrolled tenant, host,
and agent identity: a certificate issued for a different agent is denied at the
session boundary with `certificate_binding_mismatch`, and non-client certificate
use is denied at `Open`. The full workspace suite is **207 passed, 0 failed**
(transport 16).

## 5. Remaining risks

- Revocation is enforced against the CA's local record set at the gRPC layer.
  If two control-plane processes use different stores, their views differ.
- A certificate revoked after a stream is open does not close that stream;
  reconnection is required for the new decision to apply.
- The store holds metadata only; losing it loses issuance history even if the
  CA key survives.
- No concurrency stress test or long-running store-growth measurement was run.
