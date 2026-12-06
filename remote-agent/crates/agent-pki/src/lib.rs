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
//! The in-memory registry is a library slice. A client-side `CrlCache` verifies
//! fetched CRLs against the pinned CA and applies an explicit staleness policy.
//! Durable certificate records, CA key custody, ACME/EST integration, and
//! mandatory CRL enforcement inside the TLS verifier are not implemented.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read as _, Seek, SeekFrom, Write};

pub mod ocsp;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use getrandom::fill;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateRevocationListParams, DnType,
    ExtendedKeyUsagePurpose, IsCa, Issuer, KeyIdMethod, KeyPair, KeyUsagePurpose, RevocationReason,
    RevokedCertParams, SerialNumber,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use x509_parser::prelude::{FromDer, X509Certificate};

pub const PKI_SCHEMA_VERSION: u32 = 1;
pub const MIN_CERT_TTL_MS: u64 = 60_000;
pub const MAX_CERT_TTL_MS: u64 = 30 * 24 * 60 * 60 * 1_000;
pub const MAX_CERTIFICATES: usize = 10_000;
pub const MAX_SAN_CHARS: usize = 253;
pub const CRL_VALIDITY_MS: u64 = 24 * 60 * 60 * 1_000;
pub const MAX_CRL_BYTES: usize = 1024 * 1024;
pub const MAX_CRL_ENTRIES: usize = 100_000;
pub const MIN_CRL_REFRESH_INTERVAL_MS: u64 = 5_000;

/// Intended use of an issued leaf certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    /// DER bytes of the issued certificate, for verifier checks.
    pub fn certificate_der(&self) -> Result<Vec<u8>, PkiError> {
        let parsed = pem::parse(&self.certificate_pem)
            .map_err(|error| PkiError::Issuance(error.to_string()))?;
        Ok(parsed.contents().to_vec())
    }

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
    #[error("certificate serial `{0}` is revoked")]
    CertificateRevoked(String),
    #[error("certificate serial `{0}` is expired")]
    CertificateExpired(String),
    #[error("certificate fingerprint does not match the issued record")]
    FingerprintMismatch,
    #[error("revocation list is invalid: {0}")]
    InvalidRevocationList(String),
    #[error("revocation list is stale")]
    StaleRevocationList,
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
            Self::CertificateRevoked(_) => "pki_certificate_revoked",
            Self::CertificateExpired(_) => "pki_certificate_expired",
            Self::FingerprintMismatch => "pki_fingerprint_mismatch",
            Self::InvalidRevocationList(_) => "pki_crl_invalid",
            Self::StaleRevocationList => "pki_crl_stale",
        }
    }
}

const STORE_SCHEMA_VERSION: u32 = 1;
const STORE_MAX_RECORDS: u64 = 100_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RevocationRecord {
    serial_hex: String,
    revoked_at_unix_ms: u64,
    reason: RevocationReasonCode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum StoreEvent {
    Issued(Box<CertificateRecord>),
    Revoked(RevocationRecord),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoreEntry {
    schema_version: u32,
    seq: u64,
    recorded_at_unix_ms: u64,
    event: StoreEvent,
}

/// Append-only, fsynced metadata store for issued certificates. No private key
/// or PEM is persisted. A torn tail is truncated; a corrupt complete line or
/// unsupported schema fails closed.
pub struct CertificateStore {
    file: File,
    path: PathBuf,
    records: BTreeMap<String, CertificateRecord>,
    next_seq: u64,
}

impl std::fmt::Debug for CertificateStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CertificateStore")
            .field("path", &self.path)
            .field("record_count", &self.records.len())
            .finish()
    }
}

impl CertificateStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, PkiError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        // SAFETY: `flock` only inspects the valid descriptor and retains no pointer.
        let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if result != 0 {
            return Err(PkiError::Authority(
                "certificate store is locked".to_owned(),
            ));
        }

        let mut records = BTreeMap::new();
        let mut next_seq = 0u64;
        let mut reader = BufReader::new(
            file.try_clone()
                .map_err(|error| PkiError::Authority(error.to_string()))?,
        );
        loop {
            let mut line = String::new();
            let read = reader
                .read_line(&mut line)
                .map_err(|error| PkiError::Authority(error.to_string()))?;
            if read == 0 {
                break;
            }
            if !line.ends_with('\n') {
                let position = reader
                    .stream_position()
                    .map_err(|error| PkiError::Authority(error.to_string()))?;
                file.set_len(position.saturating_sub(read as u64))
                    .map_err(|error| PkiError::Authority(error.to_string()))?;
                break;
            }
            let entry: StoreEntry = serde_json::from_str(&line)
                .map_err(|error| PkiError::Authority(format!("corrupt record: {error}")))?;
            if entry.schema_version != STORE_SCHEMA_VERSION {
                return Err(PkiError::Authority("unsupported store schema".to_owned()));
            }
            if entry.seq != next_seq {
                return Err(PkiError::Authority("store sequence mismatch".to_owned()));
            }
            match entry.event {
                StoreEvent::Issued(record) => {
                    validate_record(&record)?;
                    if records.insert(record.serial_hex.clone(), *record).is_some() {
                        return Err(PkiError::Authority("duplicate serial".to_owned()));
                    }
                }
                StoreEvent::Revoked(revocation) => {
                    let record = records.get_mut(&revocation.serial_hex).ok_or_else(|| {
                        PkiError::Authority("revoked serial is unknown".to_owned())
                    })?;
                    if let Some(existing) = record.revocation_reason {
                        if existing != revocation.reason {
                            return Err(PkiError::Authority("conflicting revocation".to_owned()));
                        }
                    } else {
                        record.revoked_at_unix_ms = Some(revocation.revoked_at_unix_ms);
                        record.revocation_reason = Some(revocation.reason);
                    }
                }
            }
            next_seq += 1;
        }
        file.seek(SeekFrom::End(0))
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        Ok(Self {
            file,
            path,
            records,
            next_seq,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn record(&self, serial_hex: &str) -> Option<&CertificateRecord> {
        self.records.get(serial_hex)
    }

    pub fn records(&self) -> impl Iterator<Item = &CertificateRecord> {
        self.records.values()
    }

    pub fn record_count(&self) -> usize {
        self.records.len()
    }

    pub fn issue(&mut self, record: CertificateRecord) -> Result<(), PkiError> {
        validate_record(&record)?;
        if self.records.contains_key(&record.serial_hex) {
            return Err(PkiError::Authority("duplicate serial".to_owned()));
        }
        self.append(
            StoreEvent::Issued(Box::new(record.clone())),
            record.issued_at_unix_ms,
        )?;
        self.records.insert(record.serial_hex.clone(), record);
        Ok(())
    }

    pub fn revoke(
        &mut self,
        serial_hex: &str,
        reason: RevocationReasonCode,
        now_ms: u64,
    ) -> Result<(), PkiError> {
        if now_ms == 0 {
            return Err(PkiError::InvalidField("now_ms"));
        }
        let record = self
            .records
            .get_mut(serial_hex)
            .ok_or_else(|| PkiError::UnknownCertificate(serial_hex.to_owned()))?;
        if let Some(existing) = record.revocation_reason {
            if existing == reason {
                return Ok(());
            }
            return Err(PkiError::BindingMismatch(serial_hex.to_owned()));
        }
        record.revoked_at_unix_ms = Some(now_ms);
        record.revocation_reason = Some(reason);
        self.append(
            StoreEvent::Revoked(RevocationRecord {
                serial_hex: serial_hex.to_owned(),
                revoked_at_unix_ms: now_ms,
                reason,
            }),
            now_ms,
        )?;
        Ok(())
    }

    fn append(&mut self, event: StoreEvent, now_ms: u64) -> Result<(), PkiError> {
        if self.next_seq >= STORE_MAX_RECORDS {
            return Err(PkiError::Authority("store is full".to_owned()));
        }
        let entry = StoreEntry {
            schema_version: STORE_SCHEMA_VERSION,
            seq: self.next_seq,
            recorded_at_unix_ms: now_ms,
            event,
        };
        let mut line =
            serde_json::to_vec(&entry).map_err(|error| PkiError::Authority(error.to_string()))?;
        if line.len() > 256 * 1024 {
            return Err(PkiError::Authority("record too large".to_owned()));
        }
        line.push(b'\n');
        self.file
            .seek(SeekFrom::End(0))
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        self.file
            .write_all(&line)
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        self.file
            .flush()
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        self.file
            .sync_data()
            .map_err(|error| PkiError::Authority(error.to_string()))?;
        self.next_seq += 1;
        Ok(())
    }
}

fn is_lower_hex(value: &str) -> bool {
    value.len().is_multiple_of(2)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn validate_record(record: &CertificateRecord) -> Result<(), PkiError> {
    validate_binding(&record.tenant_id, &record.host_id, &record.agent_id)?;
    validate_san(&record.subject_alt_name)?;
    if record.serial_hex.len() != 32 || !is_lower_hex(&record.serial_hex) {
        return Err(PkiError::InvalidField("serial_hex"));
    }
    if record.fingerprint_sha256.len() != 64 || !is_lower_hex(&record.fingerprint_sha256) {
        return Err(PkiError::InvalidField("fingerprint_sha256"));
    }
    if record.issued_at_unix_ms == 0 || record.expires_at_unix_ms <= record.issued_at_unix_ms {
        return Err(PkiError::InvalidField("certificate_times"));
    }
    Ok(())
}

/// CA-side certificate lifecycle.
pub struct CertificateAuthority {
    issuer: Issuer<'static, KeyPair>,
    ca_certificate_pem: String,
    ca_private_key_pem: Option<String>,
    ca_fingerprint_sha256: String,
    records: BTreeMap<String, CertificateRecord>,
    crl_number: u64,
    store: Option<CertificateStore>,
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
        let ca_private_key_pem = key.serialize_pem();
        let ca_fingerprint_sha256 = sha256_hex(certificate.der());
        let issuer = Issuer::new(params, key);
        Ok(Self {
            issuer,
            ca_certificate_pem,
            ca_private_key_pem: Some(ca_private_key_pem),
            ca_fingerprint_sha256,
            records: BTreeMap::new(),
            crl_number: 1,
            store: None,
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
            ca_private_key_pem: Some(ca_private_key_pem.to_owned()),
            ca_fingerprint_sha256,
            records: BTreeMap::new(),
            crl_number: 1,
            store: None,
        })
    }

    pub fn ca_certificate_pem(&self) -> &str {
        &self.ca_certificate_pem
    }

    /// The CA private key PEM, for custody by a key store. Never log this.
    pub fn ca_private_key_pem(&self) -> Option<&str> {
        self.ca_private_key_pem.as_deref()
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

    /// Attach a durable metadata store and replay issued/revoked records.
    pub fn with_store(mut self, store: CertificateStore) -> Result<Self, PkiError> {
        self.records = store
            .records()
            .map(|record| (record.serial_hex.clone(), record.clone()))
            .collect();
        self.crl_number = self.records.len() as u64 + 1;
        self.store = Some(store);
        Ok(self)
    }

    /// Verify a presented DER certificate against the authoritative records:
    /// issued by this CA, unrevoked, and inside its validity window.
    pub fn verify_der(&self, der: &[u8], now_ms: u64) -> Result<CertificateRecord, PkiError> {
        let (_, certificate) = X509Certificate::from_der(der)
            .map_err(|_| PkiError::InvalidField("certificate_der"))?;
        let serial_bytes = certificate.tbs_certificate.serial.to_bytes_be();
        let serial_hex = hex_encode(&serial_bytes);
        let record = self
            .records
            .get(&serial_hex)
            .ok_or_else(|| PkiError::UnknownCertificate(serial_hex.clone()))?;
        if sha256_hex(der) != record.fingerprint_sha256 {
            return Err(PkiError::FingerprintMismatch);
        }
        if record.ca_fingerprint_sha256 != self.ca_fingerprint_sha256 {
            return Err(PkiError::BindingMismatch(serial_hex));
        }
        if record.revoked_at_unix_ms.is_some() {
            return Err(PkiError::CertificateRevoked(serial_hex));
        }
        if now_ms >= record.expires_at_unix_ms || now_ms < record.issued_at_unix_ms {
            return Err(PkiError::CertificateExpired(serial_hex));
        }
        Ok(record.clone())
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
        self.records.insert(serial_hex.clone(), record.clone());
        if let Some(store) = self.store.as_mut() {
            store.issue(record.clone())?;
        }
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
        let previous = self
            .records
            .get(serial_hex)
            .ok_or_else(|| PkiError::UnknownCertificate(serial_hex.to_owned()))?
            .clone();
        if let Some(existing) = previous.revocation_reason {
            if existing == reason {
                return Ok(self.records.get(serial_hex).expect("record"));
            }
            return Err(PkiError::BindingMismatch(serial_hex.to_owned()));
        }
        if now_ms < previous.issued_at_unix_ms {
            return Err(PkiError::InvalidField("revoked_at_unix_ms"));
        }
        if let Some(store) = self.store.as_mut() {
            store.revoke(serial_hex, reason, now_ms)?;
        }
        let record = self
            .records
            .get_mut(serial_hex)
            .ok_or_else(|| PkiError::UnknownCertificate(serial_hex.to_owned()))?;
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

/// Result of a revocation check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevocationStatus {
    Good,
    Revoked,
}

/// What to do when a refresh fails and a cached CRL exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrlStalenessPolicy {
    /// Refuse the check unless a fresh, verified CRL is available.
    FailClosed,
    /// Use the cached CRL until `next_update + max_stale_ms`.
    UseStaleWithinLimit,
}

/// Fetches a CRL. Implementations must bound the response.
pub trait CrlFetcher: Send + Sync {
    fn fetch(&self) -> Result<Vec<u8>, PkiError>;
}

#[derive(Debug, Clone)]
struct CachedCrl {
    revoked: BTreeSet<String>,
    this_update_ms: u64,
    next_update_ms: u64,
    fetched_at_ms: u64,
}

/// Client-side CRL cache with signature verification against a pinned CA.
///
/// The CRL signature is verified with the CA certificate supplied at
/// construction; a CRL from any other issuer is rejected. The cache has a
/// bounded entry count, a TTL, a minimum refresh interval, and an explicit
/// staleness policy. `FailClosed` is the intended default.
pub struct CrlCache {
    ca_certificate_der: Vec<u8>,
    fetcher: Arc<dyn CrlFetcher>,
    ttl_ms: u64,
    max_stale_ms: u64,
    policy: CrlStalenessPolicy,
    cached: Option<CachedCrl>,
    last_attempt_ms: Option<u64>,
}

impl fmt::Debug for CrlCache {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CrlCache")
            .field("ttl_ms", &self.ttl_ms)
            .field("max_stale_ms", &self.max_stale_ms)
            .field("policy", &self.policy)
            .field(
                "cached_entries",
                &self.cached.as_ref().map(|crl| crl.revoked.len()),
            )
            .field("ca", &"<pinned>")
            .finish()
    }
}

impl CrlCache {
    /// Build a cache pinned to `ca_certificate_pem`.
    pub fn new(
        ca_certificate_pem: &str,
        fetcher: Arc<dyn CrlFetcher>,
        ttl_ms: u64,
        max_stale_ms: u64,
        policy: CrlStalenessPolicy,
    ) -> Result<Self, PkiError> {
        if !(1_000..=CRL_VALIDITY_MS).contains(&ttl_ms) {
            return Err(PkiError::InvalidField("crl_ttl_ms"));
        }
        if max_stale_ms > 7 * CRL_VALIDITY_MS {
            return Err(PkiError::InvalidField("crl_max_stale_ms"));
        }
        let ca_der = pem::parse(ca_certificate_pem)
            .map_err(|_| PkiError::Authority("could not parse CA PEM".to_owned()))?
            .into_contents();
        X509Certificate::from_der(&ca_der)
            .map_err(|_| PkiError::Authority("could not parse CA certificate".to_owned()))?;
        Ok(Self {
            ca_certificate_der: ca_der,
            fetcher,
            ttl_ms,
            max_stale_ms,
            policy,
            cached: None,
            last_attempt_ms: None,
        })
    }

    /// Check one certificate serial (hex) at `now_ms`.
    pub fn check(&mut self, serial_hex: &str, now_ms: u64) -> Result<RevocationStatus, PkiError> {
        let serial = canonical_serial(serial_hex)?;
        self.ensure_fresh(now_ms)?;
        let cached = self.cached.as_ref().ok_or(PkiError::StaleRevocationList)?;
        Ok(if cached.revoked.contains(&serial) {
            RevocationStatus::Revoked
        } else {
            RevocationStatus::Good
        })
    }

    /// Number of revoked entries in the cache (diagnostics).
    pub fn crl_entries(&self) -> usize {
        self.cached
            .as_ref()
            .map(|crl| crl.revoked.len())
            .unwrap_or(0)
    }

    fn ensure_fresh(&mut self, now_ms: u64) -> Result<(), PkiError> {
        if let Some(cached) = &self.cached {
            let fresh = now_ms < cached.fetched_at_ms.saturating_add(self.ttl_ms)
                && now_ms < cached.next_update_ms
                && now_ms.saturating_add(300_000) >= cached.this_update_ms;
            if fresh {
                return Ok(());
            }
        }
        if let Some(last) = self.last_attempt_ms
            && now_ms < last.saturating_add(MIN_CRL_REFRESH_INTERVAL_MS)
            && self.cached.is_some()
        {
            return self.stale_result(now_ms);
        }
        self.last_attempt_ms = Some(now_ms);
        match self.fetch_and_parse(now_ms) {
            Ok(cached) => {
                self.cached = Some(cached);
                Ok(())
            }
            Err(error) => match self.stale_result(now_ms) {
                Ok(()) => Ok(()),
                Err(_) => Err(error),
            },
        }
    }

    fn stale_result(&self, now_ms: u64) -> Result<(), PkiError> {
        if self.policy == CrlStalenessPolicy::UseStaleWithinLimit
            && let Some(cached) = &self.cached
            && now_ms <= cached.next_update_ms.saturating_add(self.max_stale_ms)
        {
            return Ok(());
        }
        Err(PkiError::StaleRevocationList)
    }

    fn fetch_and_parse(&self, now_ms: u64) -> Result<CachedCrl, PkiError> {
        let mut bytes = self.fetcher.fetch()?;
        if bytes.is_empty() || bytes.len() > MAX_CRL_BYTES {
            return Err(PkiError::InvalidRevocationList("size".to_owned()));
        }
        if bytes.starts_with(b"-----BEGIN") {
            bytes = pem::parse(&bytes)
                .map_err(|_| PkiError::InvalidRevocationList("pem".to_owned()))?
                .into_contents();
        }
        let (_, crl) = x509_parser::revocation_list::CertificateRevocationList::from_der(&bytes)
            .map_err(|_| PkiError::InvalidRevocationList("der".to_owned()))?;
        let (_, ca) = X509Certificate::from_der(&self.ca_certificate_der)
            .map_err(|_| PkiError::Authority("could not parse CA certificate".to_owned()))?;
        crl.verify_signature(ca.public_key())
            .map_err(|_| PkiError::InvalidRevocationList("signature".to_owned()))?;
        let this_update_ms = timestamp_ms(&crl.last_update())?;
        let next_update = crl
            .next_update()
            .ok_or_else(|| PkiError::InvalidRevocationList("next_update".to_owned()))?;
        let next_update_ms = timestamp_ms(&next_update)?;
        if next_update_ms <= this_update_ms || now_ms >= next_update_ms {
            return Err(PkiError::InvalidRevocationList("expired".to_owned()));
        }
        let mut revoked = BTreeSet::new();
        for entry in crl.iter_revoked_certificates() {
            if revoked.len() >= MAX_CRL_ENTRIES {
                return Err(PkiError::InvalidRevocationList("entries".to_owned()));
            }
            revoked.insert(canonical_serial(
                &entry.raw_serial_as_string().replace(':', ""),
            )?);
        }
        Ok(CachedCrl {
            revoked,
            this_update_ms,
            next_update_ms,
            fetched_at_ms: now_ms,
        })
    }
}

impl CrlCache {
    /// Check against the cached CRL only, never fetching. Used inside a TLS
    /// handshake where blocking network I/O is unacceptable. A missing,
    /// expired, or TTL-stale cache is an error; the caller decides whether
    /// that is fatal.
    pub fn check_cached(
        &self,
        serial_hex: &str,
        now_ms: u64,
    ) -> Result<RevocationStatus, PkiError> {
        let serial = canonical_serial(serial_hex)?;
        let cached = self.cached.as_ref().ok_or(PkiError::StaleRevocationList)?;
        if now_ms >= cached.next_update_ms
            || now_ms >= cached.fetched_at_ms.saturating_add(self.ttl_ms)
        {
            return Err(PkiError::StaleRevocationList);
        }
        Ok(if cached.revoked.contains(&serial) {
            RevocationStatus::Revoked
        } else {
            RevocationStatus::Good
        })
    }
}

/// Bounded HTTPS CRL fetcher with connect/read timeouts.
#[derive(Debug, Clone)]
pub struct HttpCrlFetcher {
    url: String,
    max_bytes: usize,
    timeout: std::time::Duration,
}

impl HttpCrlFetcher {
    pub fn new(url: impl Into<String>) -> Result<Self, PkiError> {
        let url = url.into();
        if url.is_empty()
            || url.len() > 512
            || !(url.starts_with("https://") || url.starts_with("http://"))
            || url.chars().any(char::is_control)
        {
            return Err(PkiError::InvalidField("crl_url"));
        }
        Ok(Self {
            url,
            max_bytes: MAX_CRL_BYTES,
            timeout: std::time::Duration::from_secs(5),
        })
    }

    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = timeout.min(std::time::Duration::from_secs(30));
        self
    }
}

impl CrlFetcher for HttpCrlFetcher {
    fn fetch(&self) -> Result<Vec<u8>, PkiError> {
        use std::io::Read as _;
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(self.timeout)
            .timeout_read(self.timeout)
            .build();
        let response = agent
            .get(&self.url)
            .call()
            .map_err(|_| PkiError::InvalidRevocationList("fetch".to_owned()))?;
        let mut bytes = Vec::new();
        response
            .into_reader()
            .take((self.max_bytes + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| PkiError::InvalidRevocationList("fetch".to_owned()))?;
        if bytes.is_empty() || bytes.len() > self.max_bytes {
            return Err(PkiError::InvalidRevocationList("size".to_owned()));
        }
        Ok(bytes)
    }
}

/// Supplies a CRL to the distribution endpoint. Implementations must bound
/// their work; the server bounds the response size.
pub trait CrlSource: Send + Sync {
    fn crl(&self, now_ms: u64) -> Result<Vec<u8>, PkiError>;
}

/// Bounded HTTP endpoint that distributes a signed CRL.
///
/// It serves only `GET /crl.pem`, `GET /crl.der`, and `GET /healthz`; the
/// request is capped at [`CRL_MAX_REQUEST_BYTES`], responses at
/// [`MAX_CRL_BYTES`], and each connection has a read/write timeout. It is a
/// local component: deployments must put it behind their own TLS terminator
/// if the CRL must be confidential (a CRL is normally public).
pub struct CrlHttpServer {
    address: SocketAddr,
    shutdown: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

const CRL_MAX_REQUEST_BYTES: usize = 8 * 1024;
const CRL_SOCKET_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

impl CrlHttpServer {
    /// Bind and serve on a background thread. Port `0` selects an ephemeral port.
    pub fn start(address: SocketAddr, source: Arc<dyn CrlSource>) -> std::io::Result<Self> {
        let listener = TcpListener::bind(address)?;
        listener.set_nonblocking(true)?;
        let local = listener.local_addr()?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = shutdown.clone();
        let thread = std::thread::Builder::new()
            .name("crl-endpoint".to_owned())
            .spawn(move || crl_serve(listener, source, flag))?;
        Ok(Self {
            address: local,
            shutdown,
            thread: Some(thread),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Stop accepting connections and join the worker.
    pub fn stop(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for CrlHttpServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }
}

fn crl_serve(listener: TcpListener, source: Arc<dyn CrlSource>, shutdown: Arc<AtomicBool>) {
    while !shutdown.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => crl_handle(stream, source.as_ref()),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(_) => break,
        }
    }
}

fn crl_handle(mut stream: TcpStream, source: &dyn CrlSource) {
    let _ = stream.set_read_timeout(Some(CRL_SOCKET_TIMEOUT));
    let _ = stream.set_write_timeout(Some(CRL_SOCKET_TIMEOUT));
    let mut buffer = Vec::with_capacity(1_024);
    let mut chunk = [0u8; 1_024];
    loop {
        let read = match stream.read(&mut chunk) {
            Ok(read) => read,
            Err(_) => return,
        };
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.len() > CRL_MAX_REQUEST_BYTES {
            let _ = crl_respond(
                &mut stream,
                413,
                "Payload Too Large",
                "text/plain",
                b"too large\n",
            );
            return;
        }
        if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let request = String::from_utf8_lossy(&buffer);
    let mut parts = request.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    if method != "GET" {
        let _ = crl_respond(
            &mut stream,
            405,
            "Method Not Allowed",
            "text/plain",
            b"method not allowed\n",
        );
        return;
    }
    match path {
        "/crl.pem" | "/crl.der" => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_millis() as u64)
                .unwrap_or(0);
            let document = match source.crl(now) {
                Ok(document) if !document.is_empty() && document.len() <= MAX_CRL_BYTES => document,
                _ => {
                    let _ = crl_respond(
                        &mut stream,
                        503,
                        "Service Unavailable",
                        "text/plain",
                        b"crl unavailable\n",
                    );
                    return;
                }
            };
            let (bytes, content_type) = if path == "/crl.der" {
                match to_der(&document) {
                    Some(der) => (der, "application/pkix-crl"),
                    None => {
                        let _ = crl_respond(
                            &mut stream,
                            503,
                            "Service Unavailable",
                            "text/plain",
                            b"crl unavailable\n",
                        );
                        return;
                    }
                }
            } else {
                (document, "application/x-pem-file")
            };
            let _ = crl_respond(&mut stream, 200, "OK", content_type, &bytes);
        }
        "/healthz" => {
            let _ = crl_respond(&mut stream, 200, "OK", "text/plain", b"ok\n");
        }
        _ => {
            let _ = crl_respond(&mut stream, 404, "Not Found", "text/plain", b"not found\n");
        }
    }
}

fn to_der(document: &[u8]) -> Option<Vec<u8>> {
    if document.starts_with(b"-----BEGIN") {
        pem::parse(document)
            .ok()
            .map(|parsed| parsed.into_contents())
    } else {
        Some(document.to_vec())
    }
}

fn crl_respond(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

/// How the TLS verifier treats an unavailable or stale CRL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevocationEnforcement {
    /// Reject the connection unless a fresh, verified CRL is cached.
    FailClosed,
    /// Accept the certificate but never when the CRL says it is revoked.
    BestEffort,
}

/// rustls client-certificate verifier with a CRL check after chain validation.
///
/// The inner verifier performs normal WebPKI validation (trust anchor,
/// signature, validity, EKU). Only then is the leaf serial checked against the
/// cached CRL. The CRL is never fetched during the handshake; a background task
/// owns refreshing it.
pub struct CrlCheckingClientVerifier {
    inner: std::sync::Arc<dyn rustls::server::danger::ClientCertVerifier>,
    cache: std::sync::Arc<std::sync::Mutex<CrlCache>>,
    enforcement: RevocationEnforcement,
}

impl std::fmt::Debug for CrlCheckingClientVerifier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CrlCheckingClientVerifier")
            .field("inner", &self.inner)
            .field("cache", &self.cache.lock().map(|cache| cache.crl_entries()))
            .field("enforcement", &self.enforcement)
            .finish()
    }
}

impl CrlCheckingClientVerifier {
    pub fn new(
        inner: std::sync::Arc<dyn rustls::server::danger::ClientCertVerifier>,
        cache: std::sync::Arc<std::sync::Mutex<CrlCache>>,
        enforcement: RevocationEnforcement,
    ) -> Self {
        Self {
            inner,
            cache,
            enforcement,
        }
    }
}

impl rustls::server::danger::ClientCertVerifier for CrlCheckingClientVerifier {
    fn offer_client_auth(&self) -> bool {
        self.inner.offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        self.inner.client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        self.inner.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        let verified = self
            .inner
            .verify_client_cert(end_entity, intermediates, now)?;
        let (_, certificate) = X509Certificate::from_der(end_entity.as_ref()).map_err(|_| {
            rustls::Error::InvalidCertificate(rustls::CertificateError::BadEncoding)
        })?;
        let serial = canonical_serial_bytes(certificate.raw_serial()).map_err(|_| {
            rustls::Error::InvalidCertificate(rustls::CertificateError::BadEncoding)
        })?;
        let now_ms = now.as_secs().saturating_mul(1_000);
        let outcome = match self.cache.lock() {
            Ok(cache) => cache.check_cached(&serial, now_ms),
            Err(_) => Err(PkiError::StaleRevocationList),
        };
        match outcome {
            Ok(RevocationStatus::Good) => Ok(verified),
            Ok(RevocationStatus::Revoked) => Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::Revoked,
            )),
            Err(_) => match self.enforcement {
                RevocationEnforcement::FailClosed => Err(rustls::Error::InvalidCertificate(
                    rustls::CertificateError::UnknownRevocationStatus,
                )),
                RevocationEnforcement::BestEffort => Ok(verified),
            },
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// TLS 1.3 server configuration whose client-certificate verifier enforces a
/// cached CRL after normal WebPKI validation.
#[allow(deprecated)]
pub fn tls13_server_config_with_crl(
    server_certificate_pem: &[u8],
    server_private_key_pem: &[u8],
    client_ca_pem: &[u8],
    cache: std::sync::Arc<std::sync::Mutex<CrlCache>>,
    enforcement: RevocationEnforcement,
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
    let inner = rustls::server::WebPkiClientVerifier::builder(std::sync::Arc::new(roots))
        .build()
        .map_err(|error| PkiError::Tls(error.to_string()))?;
    let verifier = std::sync::Arc::new(CrlCheckingClientVerifier::new(inner, cache, enforcement));
    rustls::ServerConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![certificate], private_key)
        .map_err(|error| PkiError::Tls(error.to_string()))
}

fn timestamp_ms(value: &x509_parser::time::ASN1Time) -> Result<u64, PkiError> {
    let seconds = value.timestamp();
    if seconds <= 0 {
        return Err(PkiError::InvalidRevocationList("time".to_owned()));
    }
    Ok(seconds as u64 * 1_000)
}

fn canonical_serial(serial_hex: &str) -> Result<String, PkiError> {
    canonical_serial_bytes(&decode_hex(serial_hex)?)
}

fn canonical_serial_bytes(bytes: &[u8]) -> Result<String, PkiError> {
    let first = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len());
    let canonical = hex(&bytes[first..]);
    if canonical.is_empty() {
        return Err(PkiError::InvalidField("serial_hex"));
    }
    Ok(canonical)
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

fn hex_encode(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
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
        let issued = authority
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "agent-1",
                CertificateUse::Client,
                TTL * 2,
                NOW,
            )
            .expect("issue");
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

    fn temp_store_path(label: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "agent-pki-store-{label}-{}-{nanos}.jsonl",
            std::process::id()
        ))
    }

    #[test]
    fn issued_and_revoked_records_survive_a_store_reopen() {
        let path = temp_store_path("reopen");
        let serial = {
            let store = CertificateStore::open(&path).expect("store");
            let mut ca = CertificateAuthority::generate("agent-test-ca")
                .expect("ca")
                .with_store(store)
                .expect("with store");
            let issued = ca
                .issue(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    "agent-1",
                    CertificateUse::Client,
                    MIN_CERT_TTL_MS,
                    NOW,
                )
                .expect("issue");
            let serial = issued.record.serial_hex.clone();
            ca.revoke(&serial, RevocationReasonCode::KeyCompromise, NOW + 1)
                .expect("revoke");
            serial
        };
        let reopened = CertificateStore::open(&path).expect("reopen");
        let record = reopened.record(&serial).expect("record");
        assert_eq!(
            record.revocation_reason,
            Some(RevocationReasonCode::KeyCompromise)
        );
        assert_eq!(reopened.record_count(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn presented_certificates_are_checked_against_the_authoritative_records() {
        let path = temp_store_path("verify");
        let store = CertificateStore::open(&path).expect("store");
        let mut ca = CertificateAuthority::generate("agent-test-ca")
            .expect("ca")
            .with_store(store)
            .expect("with store");
        let issued = ca
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "agent-1",
                CertificateUse::Client,
                MIN_CERT_TTL_MS,
                NOW,
            )
            .expect("issue");
        let der = issued.certificate_der().expect("der");
        let serial = issued.record.serial_hex.clone();

        let valid = ca.verify_der(&der, NOW + 1).expect("valid");
        assert_eq!(valid.serial_hex, serial);
        assert_eq!(
            ca.verify_der(&der, NOW + MIN_CERT_TTL_MS)
                .unwrap_err()
                .code(),
            "pki_certificate_expired"
        );

        let mut other = CertificateAuthority::generate("other-ca").expect("other ca");
        let unknown = other
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "agent-1",
                CertificateUse::Client,
                MIN_CERT_TTL_MS,
                NOW,
            )
            .expect("issue");
        assert_eq!(
            ca.verify_der(&unknown.certificate_der().expect("der"), NOW + 1)
                .unwrap_err()
                .code(),
            "pki_unknown_certificate"
        );

        ca.revoke(&serial, RevocationReasonCode::PrivilegeWithdrawn, NOW + 2)
            .expect("revoke");
        assert_eq!(
            ca.verify_der(&der, NOW + 3).unwrap_err().code(),
            "pki_certificate_revoked"
        );
        let _ = std::fs::remove_file(&path);
    }

    enum FetchResponse {
        Ok(Vec<u8>),
        Fail,
    }

    struct FetchStub {
        responses: std::sync::Mutex<std::collections::VecDeque<FetchResponse>>,
        calls: std::sync::atomic::AtomicUsize,
    }

    impl FetchStub {
        fn serving(responses: impl IntoIterator<Item = FetchResponse>) -> Arc<Self> {
            Arc::new(Self {
                responses: std::sync::Mutex::new(responses.into_iter().collect()),
                calls: std::sync::atomic::AtomicUsize::new(0),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl CrlFetcher for FetchStub {
        fn fetch(&self) -> Result<Vec<u8>, PkiError> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut responses = self.responses.lock().expect("stub");
            match responses.pop_front() {
                Some(FetchResponse::Ok(bytes)) => Ok(bytes),
                Some(FetchResponse::Fail) | None => {
                    Err(PkiError::InvalidRevocationList("fetch".to_owned()))
                }
            }
        }
    }

    fn crl_cache(
        authority: &CertificateAuthority,
        fetcher: Arc<FetchStub>,
        policy: CrlStalenessPolicy,
        max_stale_ms: u64,
    ) -> CrlCache {
        CrlCache::new(
            authority.ca_certificate_pem(),
            fetcher,
            60_000,
            max_stale_ms,
            policy,
        )
        .expect("cache")
    }

    #[test]
    fn crl_cache_detects_revoked_serials_and_reuses_the_document() {
        let mut authority = authority();
        let revoked = issue(&mut authority, "agent-1");
        let good = issue(&mut authority, "agent-2");
        authority
            .revoke(
                &revoked.record.serial_hex,
                RevocationReasonCode::KeyCompromise,
                NOW + 1_000,
            )
            .expect("revoke");
        let crl = authority.revocation_list(NOW + 4_000).expect("crl");
        let fetcher = FetchStub::serving([FetchResponse::Ok(crl.into_bytes())]);
        let mut cache = crl_cache(
            &authority,
            fetcher.clone(),
            CrlStalenessPolicy::FailClosed,
            0,
        );

        assert_eq!(
            cache
                .check(&revoked.record.serial_hex, NOW + 5_000)
                .expect("check"),
            RevocationStatus::Revoked
        );
        assert_eq!(
            cache
                .check(&good.record.serial_hex, NOW + 5_000)
                .expect("check"),
            RevocationStatus::Good
        );
        assert_eq!(fetcher.calls(), 1);
        let debug = format!("{cache:?}");
        assert!(debug.contains("<pinned>"));
        assert!(!debug.contains(&revoked.record.serial_hex));
    }

    #[test]
    fn expired_tampered_and_wrong_ca_crls_are_rejected() {
        let mut authority = authority();
        let issued = authority
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "agent-1",
                CertificateUse::Client,
                TTL * 2,
                NOW,
            )
            .expect("issue");
        authority
            .revoke(
                &issued.record.serial_hex,
                RevocationReasonCode::KeyCompromise,
                NOW + 1_000,
            )
            .expect("revoke");
        let crl_pem = authority.revocation_list(NOW + 4_000).expect("crl");

        let fetcher = FetchStub::serving([FetchResponse::Ok(crl_pem.clone().into_bytes())]);
        let mut cache = crl_cache(&authority, fetcher, CrlStalenessPolicy::FailClosed, 0);
        assert!(matches!(
            cache.check(&issued.record.serial_hex, NOW + 4_000 + CRL_VALIDITY_MS),
            Err(PkiError::InvalidRevocationList(_))
        ));

        let mut tampered = parse_der(&crl_pem);
        let last = tampered.len() - 1;
        tampered[last] ^= 0xff;
        let fetcher = FetchStub::serving([FetchResponse::Ok(tampered)]);
        let mut cache = crl_cache(&authority, fetcher, CrlStalenessPolicy::FailClosed, 0);
        assert!(matches!(
            cache.check(&issued.record.serial_hex, NOW + 5_000),
            Err(PkiError::InvalidRevocationList(_))
        ));

        let other = CertificateAuthority::generate("other-test-ca").expect("ca");
        let fetcher = FetchStub::serving([FetchResponse::Ok(crl_pem.into_bytes())]);
        let mut cache = crl_cache(&other, fetcher, CrlStalenessPolicy::FailClosed, 0);
        assert!(matches!(
            cache.check(&issued.record.serial_hex, NOW + 5_000),
            Err(PkiError::InvalidRevocationList(_))
        ));
    }

    #[test]
    fn stale_crl_policy_is_explicit_and_bounded() {
        let mut authority = authority();
        let issued = authority
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "agent-1",
                CertificateUse::Client,
                TTL * 2,
                NOW,
            )
            .expect("issue");
        authority
            .revoke(
                &issued.record.serial_hex,
                RevocationReasonCode::KeyCompromise,
                NOW + 1_000,
            )
            .expect("revoke");
        let crl = authority.revocation_list(NOW + 4_000).expect("crl");

        let fetcher = FetchStub::serving([
            FetchResponse::Ok(crl.clone().into_bytes()),
            FetchResponse::Fail,
            FetchResponse::Fail,
        ]);
        let mut closed = crl_cache(
            &authority,
            fetcher.clone(),
            CrlStalenessPolicy::FailClosed,
            0,
        );
        assert_eq!(
            closed
                .check(&issued.record.serial_hex, NOW + 5_000)
                .expect("check"),
            RevocationStatus::Revoked
        );
        assert!(
            closed
                .check(&issued.record.serial_hex, NOW + 70_000)
                .is_err()
        );

        let fetcher = FetchStub::serving([
            FetchResponse::Ok(crl.clone().into_bytes()),
            FetchResponse::Fail,
        ]);
        let mut stale = crl_cache(
            &authority,
            fetcher,
            CrlStalenessPolicy::UseStaleWithinLimit,
            60_000,
        );
        assert_eq!(
            stale
                .check(&issued.record.serial_hex, NOW + 5_000)
                .expect("check"),
            RevocationStatus::Revoked
        );
        assert_eq!(
            stale
                .check(&issued.record.serial_hex, NOW + 70_000)
                .expect("check"),
            RevocationStatus::Revoked
        );

        // Beyond next_update + max_stale the cached document is refused.
        let fetcher =
            FetchStub::serving([FetchResponse::Ok(crl.into_bytes()), FetchResponse::Fail]);
        let mut expired = crl_cache(
            &authority,
            fetcher,
            CrlStalenessPolicy::UseStaleWithinLimit,
            60_000,
        );
        assert!(
            expired
                .check(&issued.record.serial_hex, NOW + 5_000)
                .is_ok()
        );
        assert!(
            expired
                .check(
                    &issued.record.serial_hex,
                    NOW + 4_000 + CRL_VALIDITY_MS + 61_000
                )
                .is_err()
        );
    }

    #[test]
    fn oversized_and_invalid_crls_are_rejected() {
        let authority = authority();
        let fetcher = FetchStub::serving([FetchResponse::Ok(vec![0u8; MAX_CRL_BYTES + 1])]);
        let mut cache = crl_cache(&authority, fetcher, CrlStalenessPolicy::FailClosed, 0);
        assert!(cache.check("01", NOW + 5_000).is_err());

        let fetcher = FetchStub::serving([FetchResponse::Ok(b"not-a-crl".to_vec())]);
        let mut cache = crl_cache(&authority, fetcher, CrlStalenessPolicy::FailClosed, 0);
        assert!(cache.check("01", NOW + 5_000).is_err());
    }

    #[test]
    fn tls_verifier_enforces_a_cached_crl_after_chain_validation() {
        use rustls::server::danger::ClientCertVerifier as _;

        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut authority = authority();
        let issued = authority
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "agent-1",
                CertificateUse::Client,
                TTL * 2,
                NOW,
            )
            .expect("issue");
        authority
            .revoke(
                &issued.record.serial_hex,
                RevocationReasonCode::KeyCompromise,
                NOW + 1_000,
            )
            .expect("revoke");
        let crl = authority.revocation_list(NOW + 4_000).expect("crl");

        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from(parse_der(
                authority.ca_certificate_pem(),
            )))
            .expect("root");
        let inner = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .expect("inner verifier");
        let fetcher = FetchStub::serving([FetchResponse::Ok(crl.into_bytes())]);
        let mut cache = crl_cache(
            &authority,
            fetcher.clone(),
            CrlStalenessPolicy::FailClosed,
            0,
        );
        cache
            .check(&issued.record.serial_hex, NOW + 5_000)
            .expect("warm cache");
        assert_eq!(fetcher.calls(), 1);

        let cache = Arc::new(std::sync::Mutex::new(cache));
        let verifier =
            CrlCheckingClientVerifier::new(inner, cache.clone(), RevocationEnforcement::FailClosed);
        let leaf = rustls::pki_types::CertificateDer::from(parse_der(issued.certificate_pem()));
        let now = rustls::pki_types::UnixTime::since_unix_epoch(std::time::Duration::from_millis(
            NOW + 5_000,
        ));
        let error = verifier
            .verify_client_cert(&leaf, &[], now)
            .expect_err("revoked");
        assert!(matches!(
            error,
            rustls::Error::InvalidCertificate(rustls::CertificateError::Revoked)
        ));
        // check_cached never fetches.
        assert_eq!(fetcher.calls(), 1);

        // Past next_update the cache is stale: fail closed by default.
        let late = rustls::pki_types::UnixTime::since_unix_epoch(std::time::Duration::from_millis(
            NOW + 4_000 + CRL_VALIDITY_MS + 1_000,
        ));
        let error = verifier
            .verify_client_cert(&leaf, &[], late)
            .expect_err("stale");
        assert!(matches!(
            error,
            rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownRevocationStatus)
        ));
        assert_eq!(fetcher.calls(), 1);
    }

    #[test]
    fn tls_verifier_accepts_a_good_certificate_and_can_be_best_effort() {
        use rustls::server::danger::ClientCertVerifier as _;

        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut authority = authority();
        let issued = authority
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "agent-1",
                CertificateUse::Client,
                TTL * 2,
                NOW,
            )
            .expect("issue");
        let crl = authority.revocation_list(NOW + 4_000).expect("crl");
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from(parse_der(
                authority.ca_certificate_pem(),
            )))
            .expect("root");
        let inner = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .expect("inner verifier");
        let fetcher = FetchStub::serving([FetchResponse::Ok(crl.into_bytes())]);
        let mut cache = crl_cache(&authority, fetcher, CrlStalenessPolicy::FailClosed, 0);
        cache
            .check(&issued.record.serial_hex, NOW + 5_000)
            .expect("warm");
        let cache = Arc::new(std::sync::Mutex::new(cache));
        let leaf = rustls::pki_types::CertificateDer::from(parse_der(issued.certificate_pem()));
        let now = rustls::pki_types::UnixTime::since_unix_epoch(std::time::Duration::from_millis(
            NOW + 5_000,
        ));

        let strict = CrlCheckingClientVerifier::new(
            inner.clone(),
            cache.clone(),
            RevocationEnforcement::FailClosed,
        );
        assert!(strict.verify_client_cert(&leaf, &[], now).is_ok());

        let late = rustls::pki_types::UnixTime::since_unix_epoch(std::time::Duration::from_millis(
            NOW + 4_000 + CRL_VALIDITY_MS + 1_000,
        ));
        assert!(strict.verify_client_cert(&leaf, &[], late).is_err());
        let lenient =
            CrlCheckingClientVerifier::new(inner, cache, RevocationEnforcement::BestEffort);
        assert!(lenient.verify_client_cert(&leaf, &[], late).is_ok());
    }

    #[test]
    fn http_crl_fetcher_is_bounded() {
        use std::io::{Read, Write};
        let mut authority = authority();
        let chunk = authority
            .revocation_list(NOW + 4_000)
            .expect("crl")
            .into_bytes();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let shutdown = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = shutdown.clone();
        let body = chunk.clone();
        let thread = std::thread::spawn(move || {
            while !flag.load(std::sync::atomic::Ordering::SeqCst) {
                let Ok((mut stream, _)) = listener.accept() else {
                    continue;
                };
                let mut buffer = [0u8; 1024];
                let _ = stream.read(&mut buffer);
                let _ = stream.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                );
                let _ = stream.write_all(&body);
            }
        });
        let fetcher = HttpCrlFetcher::new(format!("http://{address}/crl.pem")).expect("fetcher");
        assert_eq!(fetcher.fetch().expect("fetch"), chunk);
        shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = std::net::TcpStream::connect(address);
        let _ = thread.join();

        assert!(matches!(
            HttpCrlFetcher::new("file:///etc/passwd"),
            Err(PkiError::InvalidField("crl_url"))
        ));
        let unreachable = HttpCrlFetcher::new("http://127.0.0.1:1/crl.pem")
            .expect("fetcher")
            .with_timeout(std::time::Duration::from_millis(200));
        assert!(unreachable.fetch().is_err());
    }

    struct AuthoritySource(std::sync::Mutex<CertificateAuthority>);

    impl CrlSource for AuthoritySource {
        fn crl(&self, now_ms: u64) -> Result<Vec<u8>, PkiError> {
            let mut authority = self.0.lock().expect("authority");
            authority
                .revocation_list(now_ms)
                .map(|pem| pem.into_bytes())
        }
    }

    fn http_get(address: std::net::SocketAddr, path: &str) -> Vec<u8> {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(address).expect("connect");
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .expect("timeout");
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
            .expect("write");
        let mut response = Vec::new();
        stream.read_to_end(&mut response).expect("read");
        response
    }

    fn text(response: &[u8]) -> String {
        String::from_utf8_lossy(response).into_owned()
    }

    #[test]
    fn crl_http_endpoint_serves_pem_and_der_that_the_fetcher_accepts() {
        let mut authority = authority();
        let issued = issue(&mut authority, "agent-1");
        authority
            .revoke(
                &issued.record.serial_hex,
                RevocationReasonCode::KeyCompromise,
                NOW + 1_000,
            )
            .expect("revoke");
        let ca_pem = authority.ca_certificate_pem().to_owned();
        let server = CrlHttpServer::start(
            "127.0.0.1:0".parse().expect("addr"),
            Arc::new(AuthoritySource(std::sync::Mutex::new(authority))),
        )
        .expect("server");
        let address = server.local_addr();

        let pem_response = text(&http_get(address, "/crl.pem"));
        assert!(pem_response.starts_with("HTTP/1.1 200 OK"));
        assert!(pem_response.contains("-----BEGIN X509 CRL-----"));
        let der_response = http_get(address, "/crl.der");
        assert!(text(&der_response).starts_with("HTTP/1.1 200 OK"));
        assert!(text(&http_get(address, "/healthz")).starts_with("HTTP/1.1 200 OK"));
        assert!(text(&http_get(address, "/secret")).starts_with("HTTP/1.1 404 Not Found"));

        let fetcher = HttpCrlFetcher::new(format!("http://{address}/crl.pem")).expect("fetcher");
        let mut cache = CrlCache::new(
            &ca_pem,
            Arc::new(fetcher),
            60_000,
            0,
            CrlStalenessPolicy::FailClosed,
        )
        .expect("cache");
        assert_eq!(
            cache
                .check(&issued.record.serial_hex, NOW + 5_000)
                .expect("check"),
            RevocationStatus::Revoked
        );
        server.stop();
    }
}
