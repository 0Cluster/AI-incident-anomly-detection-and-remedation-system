//! Certificate issuance, rotation, and revocation for the agent control plane.
//!
//! This crate owns the CA-side certificate lifecycle only. It does not serve
//! TLS, store private keys in the control store, or install a root helper.
//! Issued leaf private keys are returned once to the caller and never retained.
//!
//! Security properties:
//!
//! - every issued certificate gets a random, unique serial number;
//! - rotation issues a new leaf and revokes the previous serial as superseded;
//! - revocation is explicit and produces a signed CRL;
//! - an unknown, revoked, or expired serial cannot be treated as valid;
//! - only certificate fingerprints, serials, and bindings are retained.
//!
//! The in-memory registry is a library slice. Durable certificate records,
//! CA key custody, ACME/EST integration, and mandatory CRL enforcement in the
//! TLS verifier are not implemented.

use std::collections::BTreeMap;

use getrandom::fill;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateRevocationListParams, DnType,
    ExtendedKeyUsagePurpose, IsCa, Issuer, KeyIdMethod, KeyPair, KeyUsagePurpose, RevocationReason,
    RevokedCertParams, SerialNumber,
};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

pub const PKI_SCHEMA_VERSION: u32 = 1;
pub const MIN_CERT_TTL_MS: u64 = 60_000;
pub const MAX_CERT_TTL_MS: u64 = 30 * 24 * 60 * 60 * 1_000;
pub const MAX_CERTIFICATES: usize = 10_000;
pub const MAX_SAN_CHARS: usize = 253;
pub const CRL_VALIDITY_MS: u64 = 24 * 60 * 60 * 1_000;

/// Intended use of an issued leaf certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CertificateUse {
    Client,
    Server,
}

impl CertificateUse {
    const fn usages(self) -> [ExtendedKeyUsagePurpose; 1] {
        match self {
            Self::Client => [ExtendedKeyUsagePurpose::ClientAuth],
            Self::Server => [ExtendedKeyUsagePurpose::ServerAuth],
        }
    }
}

/// Stable revocation reason codes, mapped to the X.509 enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevocationReasonCode {
    Unspecified,
    KeyCompromise,
    Superseded,
    CessationOfOperation,
    PrivilegeWithdrawn,
}

impl RevocationReasonCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unspecified => "unspecified",
            Self::KeyCompromise => "key_compromise",
            Self::Superseded => "superseded",
            Self::CessationOfOperation => "cessation_of_operation",
            Self::PrivilegeWithdrawn => "privilege_withdrawn",
        }
    }

    const fn to_rcgen(self) -> RevocationReason {
        match self {
            Self::Unspecified => RevocationReason::Unspecified,
            Self::KeyCompromise => RevocationReason::KeyCompromise,
            Self::Superseded => RevocationReason::Superseded,
            Self::CessationOfOperation => RevocationReason::CessationOfOperation,
            Self::PrivilegeWithdrawn => RevocationReason::PrivilegeWithdrawn,
        }
    }
}

/// Durable-friendly metadata for one issued certificate. It contains no private
/// key and no PEM material.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertificateRecord {
    pub tenant_id: String,
    pub host_id: String,
    pub agent_id: String,
    pub subject_alt_name: String,
    pub use_case: CertificateUse,
    pub serial_hex: String,
    pub fingerprint_sha256: String,
    pub ca_fingerprint_sha256: String,
    pub issued_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub revoked_at_unix_ms: Option<u64>,
    pub revocation_reason: Option<RevocationReasonCode>,
}

impl CertificateRecord {
    pub fn is_revoked(&self) -> bool {
        self.revoked_at_unix_ms.is_some()
    }

    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_unix_ms
    }

    pub fn is_valid(&self, now_ms: u64) -> bool {
        !self.is_revoked() && !self.is_expired(now_ms) && now_ms >= self.issued_at_unix_ms
    }
}

/// A once-returned leaf certificate and its private key.
pub struct IssuedCertificate {
    pub record: CertificateRecord,
    certificate_pem: String,
    private_key_pem: String,
}

impl std::fmt::Debug for IssuedCertificate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IssuedCertificate")
            .field("record", &self.record)
            .field("certificate_pem", &"<redacted>")
            .field("private_key_pem", &"<redacted>")
            .finish()
    }
}

impl IssuedCertificate {
    pub fn certificate_pem(&self) -> &str {
        &self.certificate_pem
    }

    /// The leaf private key. Callers must deliver it directly to the agent and
    /// never log or persist it in the control store.
    pub fn expose_private_key_pem(&self) -> &str {
        &self.private_key_pem
    }

    pub fn fingerprint_sha256(&self) -> &str {
        &self.record.fingerprint_sha256
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PkiError {
    #[error("certificate authority could not be loaded or created: {0}")]
    Authority(String),
    #[error("certificate could not be issued: {0}")]
    Issuance(String),
    #[error("revocation list could not be signed: {0}")]
    RevocationList(String),
    #[error("invalid PKI field: {0}")]
    InvalidField(&'static str),
    #[error("certificate TTL {0} ms is outside the allowed range")]
    TtlOutOfRange(u64),
    #[error("certificate serial `{0}` is unknown")]
    UnknownCertificate(String),
    #[error("certificate serial `{0}` does not belong to the requested binding")]
    BindingMismatch(String),
    #[error("certificate registry is full")]
    RegistryFull,
    #[error("secure randomness is unavailable")]
    Randomness,
    #[error("TLS configuration is invalid: {0}")]
    Tls(String),
}

impl PkiError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Authority(_) => "pki_authority_invalid",
            Self::Issuance(_) => "pki_issuance_failed",
            Self::RevocationList(_) => "pki_crl_failed",
            Self::InvalidField(_) => "pki_invalid_field",
            Self::TtlOutOfRange(_) => "pki_ttl_out_of_range",
            Self::UnknownCertificate(_) => "pki_unknown_certificate",
            Self::BindingMismatch(_) => "pki_binding_mismatch",
            Self::RegistryFull => "pki_registry_full",
            Self::Randomness => "pki_randomness_unavailable",
            Self::Tls(_) => "pki_tls_invalid",
        }
    }
}

/// CA-side certificate lifecycle.
pub struct CertificateAuthority {
    issuer: Issuer<'static, KeyPair>,
    ca_certificate_pem: String,
    ca_fingerprint_sha256: String,
    records: BTreeMap<String, CertificateRecord>,
    crl_number: u64,
}

impl std::fmt::Debug for CertificateAuthority {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CertificateAuthority")
            .field("ca_fingerprint_sha256", &self.ca_fingerprint_sha256)
            .field("certificate_count", &self.records.len())
            .field("crl_number", &self.crl_number)
            .finish()
    }
}

impl CertificateAuthority {
    /// Create a fresh self-signed CA. This is for local bootstrap and tests; a
    /// production deployment should load a separately custodied CA.
    pub fn generate(common_name: &str) -> Result<Self, PkiError> {
        validate_san(common_name)?;
        let key = KeyPair::generate().map_err(|error| PkiError::Authority(error.to_string()))?;
        let mut params = CertificateParams::new(Vec::<String>::new())
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::CrlSign,
        ];
        let certificate = params
            .self_signed(&key)
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        let ca_certificate_pem = certificate.pem();
        let ca_fingerprint_sha256 = sha256_hex(certificate.der());
        let issuer = Issuer::new(params, key);
        Ok(Self {
            issuer,
            ca_certificate_pem,
            ca_fingerprint_sha256,
            records: BTreeMap::new(),
            crl_number: 1,
        })
    }

    /// Load a CA from PEM. The CA certificate and key must match.
    pub fn from_pem(ca_certificate_pem: &str, ca_private_key_pem: &str) -> Result<Self, PkiError> {
        let key = KeyPair::from_pem(ca_private_key_pem)
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        let issuer = Issuer::from_ca_cert_pem(ca_certificate_pem, key)
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        let parsed = pem::parse(ca_certificate_pem)
            .map_err(|_| PkiError::Authority("could not parse CA certificate PEM".to_owned()))?;
        let ca_fingerprint_sha256 = sha256_hex(parsed.contents());
        Ok(Self {
            issuer,
            ca_certificate_pem: ca_certificate_pem.to_owned(),
            ca_fingerprint_sha256,
            records: BTreeMap::new(),
            crl_number: 1,
        })
    }

    pub fn ca_certificate_pem(&self) -> &str {
        &self.ca_certificate_pem
    }

    pub fn ca_fingerprint_sha256(&self) -> &str {
        &self.ca_fingerprint_sha256
    }

    pub fn certificate_count(&self) -> usize {
        self.records.len()
    }

    pub fn record(&self, serial_hex: &str) -> Option<&CertificateRecord> {
        self.records.get(serial_hex)
    }

    /// Issue a leaf certificate bound to one tenant, host, and agent.
    #[allow(clippy::too_many_arguments)]
    pub fn issue(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        subject_alt_name: &str,
        use_case: CertificateUse,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<IssuedCertificate, PkiError> {
        validate_binding(tenant_id, host_id, agent_id)?;
        validate_san(subject_alt_name)?;
        validate_ttl(ttl_ms)?;
        if now_ms == 0 {
            return Err(PkiError::InvalidField("now_ms"));
        }
        if self.records.len() >= MAX_CERTIFICATES {
            return Err(PkiError::RegistryFull);
        }

        let (serial_bytes, serial_hex) = unique_serial(&self.records)?;
        let key = KeyPair::generate().map_err(|error| PkiError::Issuance(error.to_string()))?;
        let mut params = CertificateParams::new(vec![subject_alt_name.to_owned()])
            .map_err(|error| PkiError::Issuance(error.to_string()))?;
        params
            .distinguished_name
            .push(DnType::CommonName, format!("{tenant_id}:{agent_id}"));
        params.serial_number = Some(SerialNumber::from_slice(&serial_bytes));
        params.not_before = to_time(now_ms)?;
        params.not_after = to_time(now_ms.saturating_add(ttl_ms))?;
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyEncipherment,
        ];
        params.extended_key_usages = use_case.usages().to_vec();
        params.use_authority_key_identifier_extension = true;

        let certificate = params
            .signed_by(&key, &self.issuer)
            .map_err(|error| PkiError::Issuance(error.to_string()))?;
        let certificate_pem = certificate.pem();
        let fingerprint_sha256 = sha256_hex(certificate.der());
        let record = CertificateRecord {
            tenant_id: tenant_id.to_owned(),
            host_id: host_id.to_owned(),
            agent_id: agent_id.to_owned(),
            subject_alt_name: subject_alt_name.to_owned(),
            use_case,
            serial_hex: serial_hex.clone(),
            fingerprint_sha256,
            ca_fingerprint_sha256: self.ca_fingerprint_sha256.clone(),
            issued_at_unix_ms: now_ms,
            expires_at_unix_ms: now_ms.saturating_add(ttl_ms),
            revoked_at_unix_ms: None,
            revocation_reason: None,
        };
        self.records.insert(serial_hex, record.clone());
        Ok(IssuedCertificate {
            record,
            certificate_pem,
            private_key_pem: key.serialize_pem(),
        })
    }

    /// Issue a replacement certificate and revoke the old serial as superseded.
    #[allow(clippy::too_many_arguments)]
    pub fn rotate(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        previous_serial_hex: &str,
        subject_alt_name: &str,
        use_case: CertificateUse,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<IssuedCertificate, PkiError> {
        let previous = self
            .records
            .get(previous_serial_hex)
            .ok_or_else(|| PkiError::UnknownCertificate(previous_serial_hex.to_owned()))?;
        if previous.tenant_id != tenant_id
            || previous.host_id != host_id
            || previous.agent_id != agent_id
        {
            return Err(PkiError::BindingMismatch(previous_serial_hex.to_owned()));
        }
        if previous.is_revoked() {
            return Err(PkiError::BindingMismatch(previous_serial_hex.to_owned()));
        }
        let issued = self.issue(
            tenant_id,
            host_id,
            agent_id,
            subject_alt_name,
            use_case,
            ttl_ms,
            now_ms,
        )?;
        self.revoke(
            previous_serial_hex,
            RevocationReasonCode::Superseded,
            now_ms,
        )?;
        Ok(issued)
    }

    /// Revoke a serial. Revoking an already-revoked serial is idempotent only if
    /// the reason matches; a different reason is rejected.
    pub fn revoke(
        &mut self,
        serial_hex: &str,
        reason: RevocationReasonCode,
        now_ms: u64,
    ) -> Result<&CertificateRecord, PkiError> {
        if now_ms == 0 {
            return Err(PkiError::InvalidField("now_ms"));
        }
        let record = self
            .records
            .get_mut(serial_hex)
            .ok_or_else(|| PkiError::UnknownCertificate(serial_hex.to_owned()))?;
        if let Some(existing) = record.revocation_reason {
            if existing == reason {
                return Ok(record);
            }
            return Err(PkiError::BindingMismatch(serial_hex.to_owned()));
        }
        if now_ms < record.issued_at_unix_ms {
            return Err(PkiError::InvalidField("revoked_at_unix_ms"));
        }
        record.revoked_at_unix_ms = Some(now_ms);
        record.revocation_reason = Some(reason);
        Ok(record)
    }

    /// Build and sign a CRL containing every revoked certificate.
    pub fn revocation_list(&mut self, now_ms: u64) -> Result<String, PkiError> {
        if now_ms == 0 {
            return Err(PkiError::InvalidField("now_ms"));
        }
        let revoked_certs = self
            .records
            .values()
            .filter(|record| record.revoked_at_unix_ms.is_some())
            .map(|record| {
                let revoked_at = record
                    .revoked_at_unix_ms
                    .ok_or(PkiError::InvalidField("revoked_at_unix_ms"))?;
                let reason = record
                    .revocation_reason
                    .ok_or(PkiError::InvalidField("revocation_reason"))?;
                let serial = SerialNumber::from_slice(&decode_hex(&record.serial_hex)?);
                Ok(RevokedCertParams {
                    serial_number: serial,
                    revocation_time: to_time(revoked_at)?,
                    reason_code: Some(reason.to_rcgen()),
                    invalidity_date: None,
                })
            })
            .collect::<Result<Vec<_>, PkiError>>()?;
        let this_update = to_time(now_ms)?;
        let next_update = to_time(now_ms.saturating_add(CRL_VALIDITY_MS))?;
        let params = CertificateRevocationListParams {
            this_update,
            next_update,
            crl_number: SerialNumber::from(self.crl_number),
            issuing_distribution_point: None,
            revoked_certs,
            key_identifier_method: KeyIdMethod::Sha256,
        };
        let crl = params
            .signed_by(&self.issuer)
            .map_err(|error| PkiError::RevocationList(error.to_string()))?;
        self.crl_number = self.crl_number.wrapping_add(1).max(1);
        crl.pem()
            .map_err(|error| PkiError::RevocationList(error.to_string()))
    }
}

/// Build a rustls server configuration pinned to TLS 1.3 only and requiring a
/// client certificate from the supplied CA.
#[allow(deprecated)]
pub fn tls13_server_config(
    server_certificate_pem: &[u8],
    server_private_key_pem: &[u8],
    client_ca_pem: &[u8],
) -> Result<rustls::ServerConfig, PkiError> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let certificate = parse_certificate_der(server_certificate_pem)?;
    let private_key = parse_private_key_der(server_private_key_pem)?;
    let mut roots = rustls::RootCertStore::empty();
    for parsed in pem::parse_many(client_ca_pem)
        .map_err(|_| PkiError::Tls("could not parse client CA PEM".to_owned()))?
    {
        roots
            .add(rustls::pki_types::CertificateDer::from(
                parsed.contents().to_vec(),
            ))
            .map_err(|error| PkiError::Tls(error.to_string()))?;
    }
    let verifier = rustls::server::WebPkiClientVerifier::builder(std::sync::Arc::new(roots))
        .build()
        .map_err(|error| PkiError::Tls(error.to_string()))?;
    rustls::ServerConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![certificate], private_key)
        .map_err(|error| PkiError::Tls(error.to_string()))
}

fn parse_certificate_der(
    pem_bytes: &[u8],
) -> Result<rustls::pki_types::CertificateDer<'static>, PkiError> {
    let text = std::str::from_utf8(pem_bytes)
        .map_err(|_| PkiError::Tls("certificate PEM is not UTF-8".to_owned()))?;
    let parsed = pem::parse(text)
        .map_err(|_| PkiError::Tls("could not parse certificate PEM".to_owned()))?;
    Ok(rustls::pki_types::CertificateDer::from(
        parsed.contents().to_vec(),
    ))
}

fn parse_private_key_der(
    pem_bytes: &[u8],
) -> Result<rustls::pki_types::PrivateKeyDer<'static>, PkiError> {
    let text = std::str::from_utf8(pem_bytes)
        .map_err(|_| PkiError::Tls("private key PEM is not UTF-8".to_owned()))?;
    let parsed = pem::parse(text)
        .map_err(|_| PkiError::Tls("could not parse private key PEM".to_owned()))?;
    Ok(rustls::pki_types::PrivateKeyDer::Pkcs8(
        rustls::pki_types::PrivatePkcs8KeyDer::from(parsed.contents().to_vec()),
    ))
}

fn validate_binding(tenant_id: &str, host_id: &str, agent_id: &str) -> Result<(), PkiError> {
    for (value, field) in [
        (tenant_id, "tenant_id"),
        (host_id, "host_id"),
        (agent_id, "agent_id"),
    ] {
        if value.trim().is_empty()
            || value.chars().count() > 128
            || value.chars().any(char::is_control)
        {
            return Err(PkiError::InvalidField(field));
        }
    }
    Ok(())
}

fn validate_san(value: &str) -> Result<(), PkiError> {
    if value.trim().is_empty()
        || value.chars().count() > MAX_SAN_CHARS
        || value.chars().any(char::is_control)
        || value.contains('/')
    {
        return Err(PkiError::InvalidField("subject_alt_name"));
    }
    Ok(())
}

fn validate_ttl(ttl_ms: u64) -> Result<(), PkiError> {
    if !(MIN_CERT_TTL_MS..=MAX_CERT_TTL_MS).contains(&ttl_ms) {
        return Err(PkiError::TtlOutOfRange(ttl_ms));
    }
    Ok(())
}

fn unique_serial(
    records: &BTreeMap<String, CertificateRecord>,
) -> Result<(Vec<u8>, String), PkiError> {
    for _ in 0..16 {
        let mut bytes = [0u8; 16];
        fill(&mut bytes).map_err(|_| PkiError::Randomness)?;
        bytes[0] &= 0x7f;
        if bytes.iter().all(|byte| *byte == 0) {
            continue;
        }
        let hex = hex(&bytes);
        if !records.contains_key(&hex) {
            return Ok((bytes.to_vec(), hex));
        }
    }
    Err(PkiError::Randomness)
}

fn to_time(unix_ms: u64) -> Result<OffsetDateTime, PkiError> {
    let seconds =
        i64::try_from(unix_ms / 1_000).map_err(|_| PkiError::InvalidField("timestamp"))?;
    OffsetDateTime::from_unix_timestamp(seconds).map_err(|_| PkiError::InvalidField("timestamp"))
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut output, "{byte:02x}").expect("writing to a String cannot fail");
    }
    output
}

fn decode_hex(value: &str) -> Result<Vec<u8>, PkiError> {
    if !value.len().is_multiple_of(2)
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(PkiError::InvalidField("serial_hex"));
    }
    let mut output = Vec::with_capacity(value.len() / 2);
    for index in (0..value.len()).step_by(2) {
        let byte = u8::from_str_radix(&value[index..index + 2], 16)
            .map_err(|_| PkiError::InvalidField("serial_hex"))?;
        output.push(byte);
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use x509_parser::prelude::*;

    const NOW: u64 = 1_700_000_000_000;
    const TTL: u64 = 24 * 60 * 60 * 1_000;

    fn authority() -> CertificateAuthority {
        CertificateAuthority::generate("agent-test-ca").expect("ca")
    }

    fn issue(authority: &mut CertificateAuthority, san: &str) -> IssuedCertificate {
        authority
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                san,
                CertificateUse::Client,
                TTL,
                NOW,
            )
            .expect("issue")
    }

    fn parse_der(pem_text: &str) -> Vec<u8> {
        ::pem::parse(pem_text).expect("pem").contents().to_vec()
    }

    #[test]
    fn issued_certificate_parses_and_matches_the_record() {
        let mut authority = authority();
        let issued = issue(&mut authority, "agent-1");
        let der = parse_der(issued.certificate_pem());
        let (_, certificate) = parse_x509_certificate(&der).expect("x509");
        assert_eq!(
            certificate.raw_serial_as_string().replace(':', ""),
            issued.record.serial_hex
        );
        assert_eq!(sha256_hex(&der), issued.record.fingerprint_sha256);
        assert!(
            certificate
                .subject()
                .to_string()
                .contains("tenant-a:agent-1")
        );
        let san = certificate
            .subject_alternative_name()
            .expect("san extension")
            .expect("san");
        assert!(!san.value.general_names.is_empty());
        assert_eq!(
            certificate.validity().not_before.timestamp() as u64,
            NOW / 1_000
        );
        assert_eq!(
            certificate.validity().not_after.timestamp() as u64,
            (NOW + TTL) / 1_000
        );
        assert!(issued.record.is_valid(NOW + 1));
        assert!(authority.record(&issued.record.serial_hex).is_some());
        let debug = format!("{issued:?}");
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("BEGIN PRIVATE KEY"));
    }

    #[test]
    fn rotation_issues_a_new_leaf_and_revokes_the_old_serial() {
        let mut authority = authority();
        let first = issue(&mut authority, "agent-1");
        let second = authority
            .rotate(
                "tenant-a",
                "host-1",
                "agent-1",
                &first.record.serial_hex,
                "agent-1",
                CertificateUse::Client,
                TTL,
                NOW + 1_000,
            )
            .expect("rotate");
        assert_ne!(first.record.serial_hex, second.record.serial_hex);
        let old = authority
            .record(&first.record.serial_hex)
            .expect("old record");
        assert!(old.is_revoked());
        assert_eq!(
            old.revocation_reason,
            Some(RevocationReasonCode::Superseded)
        );
        assert!(!old.is_valid(NOW + 2_000));
        assert!(second.record.is_valid(NOW + 2_000));

        let error = authority
            .rotate(
                "tenant-b",
                "host-1",
                "agent-1",
                &second.record.serial_hex,
                "agent-1",
                CertificateUse::Client,
                TTL,
                NOW + 3_000,
            )
            .expect_err("binding mismatch");
        assert!(matches!(error, PkiError::BindingMismatch(_)));
    }

    #[test]
    fn revocation_is_explicit_and_crl_lists_the_serial() {
        let mut authority = authority();
        let issued = issue(&mut authority, "agent-1");
        authority
            .revoke(
                &issued.record.serial_hex,
                RevocationReasonCode::KeyCompromise,
                NOW + 1_000,
            )
            .expect("revoke");
        let again = authority
            .revoke(
                &issued.record.serial_hex,
                RevocationReasonCode::KeyCompromise,
                NOW + 2_000,
            )
            .expect("idempotent revoke");
        assert_eq!(again.revoked_at_unix_ms, Some(NOW + 1_000));
        let conflict = authority
            .revoke(
                &issued.record.serial_hex,
                RevocationReasonCode::Superseded,
                NOW + 3_000,
            )
            .expect_err("different reason");
        assert!(matches!(conflict, PkiError::BindingMismatch(_)));

        let crl_pem = authority.revocation_list(NOW + 4_000).expect("crl");
        let crl_der = parse_der(&crl_pem);
        let (_, crl) = parse_x509_crl(&crl_der).expect("parse crl");
        let revoked: Vec<String> = crl
            .iter_revoked_certificates()
            .map(|entry| entry.raw_serial_as_string().replace(':', ""))
            .collect();
        assert_eq!(revoked, vec![issued.record.serial_hex.clone()]);
    }

    #[test]
    fn unknown_and_expired_certificates_are_not_valid() {
        let mut authority = authority();
        let issued = issue(&mut authority, "agent-1");
        assert!(issued.record.is_valid(NOW + 1));
        assert!(!issued.record.is_valid(NOW + TTL));
        let error = authority
            .revoke("deadbeef", RevocationReasonCode::Unspecified, NOW + 1)
            .expect_err("unknown");
        assert!(matches!(error, PkiError::UnknownCertificate(_)));

        let error = authority
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "agent-1",
                CertificateUse::Client,
                1,
                NOW,
            )
            .expect_err("ttl");
        assert!(matches!(error, PkiError::TtlOutOfRange(1)));
    }

    #[test]
    fn loaded_ca_can_issue_and_tls13_config_builds() {
        let ca = authority();
        let mut loaded = CertificateAuthority::from_pem(
            ca.ca_certificate_pem(),
            &ca.issuer.key().serialize_pem(),
        )
        .expect("load ca");
        let server = loaded
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "localhost",
                CertificateUse::Server,
                TTL,
                NOW,
            )
            .expect("server cert");
        let config = tls13_server_config(
            server.certificate_pem().as_bytes(),
            server.expose_private_key_pem().as_bytes(),
            ca.ca_certificate_pem().as_bytes(),
        )
        .expect("tls config");
        assert!(
            std::sync::Arc::new(config)
                .clone()
                .alpn_protocols
                .is_empty()
        );
    }
}
