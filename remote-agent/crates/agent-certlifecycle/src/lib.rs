//! Certificate expiry tracking and jittered renewal for the node agent.
//!
//! The scheduler is caller-driven and pure with respect to time: the caller
//! supplies `now_ms`. It decides when the current leaf should be renewed,
//! obtains a replacement through a [`RenewalClient`], validates the result,
//! and keeps the old identity when anything fails.
//!
//! This crate does not speak ACME or EST, does not install a certificate, and
//! does not touch a TLS session. A renewal takes effect on the next reconnect;
//! existing sessions are deliberately not dropped. The resume token is bound
//! to the agent identity, not to the certificate.

pub mod acme;
pub mod est;

use std::fmt;

use rcgen::KeyPair;
use x509_parser::prelude::{FromDer, X509Certificate};

/// Minimum renewal lead time.
pub const MIN_RENEW_BEFORE_MS: u64 = 60_000;
/// Maximum renewal lead time (30 days).
pub const MAX_RENEW_BEFORE_MS: u64 = 30 * 24 * 60 * 60 * 1_000;
/// Maximum jitter applied to the renewal time.
pub const MAX_JITTER_PERCENT: u8 = 20;
/// Default first retry delay after a failed renewal.
pub const DEFAULT_RETRY_MS: u64 = 30_000;
/// Maximum retry delay.
pub const MAX_RETRY_MS: u64 = 60 * 60 * 1_000;
/// Maximum accepted certificate or key PEM size.
pub const MAX_PEM_BYTES: usize = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum RenewalError {
    #[error("certificate material is invalid: {0}")]
    InvalidMaterial(&'static str),
    #[error("certificate source failed: {0}")]
    Source(String),
    #[error("renewal failed: {0}")]
    Client(String),
    #[error("renewed certificate was rejected: {0}")]
    Rejected(&'static str),
}

impl RenewalError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidMaterial(_) => "certificate_material_invalid",
            Self::Source(_) => "certificate_source_failed",
            Self::Client(_) => "certificate_renewal_failed",
            Self::Rejected(_) => "certificate_renewal_rejected",
        }
    }
}

/// One leaf identity: certificate chain PEM plus its private key.
#[derive(Clone)]
pub struct CertificateIdentity {
    certificate_pem: String,
    private_key_pem: String,
    serial_hex: String,
    not_after_unix_ms: u64,
}

impl CertificateIdentity {
    /// Parse the leaf certificate and key, extracting serial and expiry.
    pub fn parse(
        certificate_pem: impl Into<String>,
        private_key_pem: impl Into<String>,
    ) -> Result<Self, RenewalError> {
        let certificate_pem = certificate_pem.into();
        let private_key_pem = private_key_pem.into();
        if certificate_pem.is_empty()
            || certificate_pem.len() > MAX_PEM_BYTES
            || private_key_pem.is_empty()
            || private_key_pem.len() > MAX_PEM_BYTES
        {
            return Err(RenewalError::InvalidMaterial("size"));
        }
        let parsed = ::pem::parse(&certificate_pem)
            .map_err(|_| RenewalError::InvalidMaterial("certificate_pem"))?;
        let (_, certificate) = X509Certificate::from_der(parsed.contents())
            .map_err(|_| RenewalError::InvalidMaterial("certificate_der"))?;
        let not_after = certificate.validity().not_after.timestamp();
        if not_after <= 0 {
            return Err(RenewalError::InvalidMaterial("not_after"));
        }
        let serial_hex = canonical_serial(certificate.raw_serial())?;
        // The key must at least be a parseable private key; a full
        // certificate/key match is verified by the TLS stack on reconnect.
        KeyPair::from_pem(&private_key_pem)
            .map_err(|_| RenewalError::InvalidMaterial("private_key_pem"))?;
        Ok(Self {
            certificate_pem,
            private_key_pem,
            serial_hex,
            not_after_unix_ms: not_after as u64 * 1_000,
        })
    }

    pub fn certificate_pem(&self) -> &str {
        &self.certificate_pem
    }

    pub fn private_key_pem(&self) -> &str {
        &self.private_key_pem
    }

    pub fn serial_hex(&self) -> &str {
        &self.serial_hex
    }

    pub fn not_after_unix_ms(&self) -> u64 {
        self.not_after_unix_ms
    }

    pub fn is_valid_at(&self, now_ms: u64) -> bool {
        now_ms < self.not_after_unix_ms
    }
}

impl fmt::Debug for CertificateIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CertificateIdentity")
            .field("serial_hex", &self.serial_hex)
            .field("not_after_unix_ms", &self.not_after_unix_ms)
            .field("certificate", &"<redacted>")
            .field("private_key", &"<redacted>")
            .finish()
    }
}

/// Supplies the current identity.
pub trait CertificateSource: Send + Sync {
    fn current(&self) -> Result<CertificateIdentity, RenewalError>;
}

/// Obtains a replacement identity. Implementations may use ACME or EST.
pub trait RenewalClient: Send + Sync {
    fn renew(
        &self,
        current: &CertificateIdentity,
        now_ms: u64,
    ) -> Result<CertificateIdentity, RenewalError>;
}

/// Bounded renewal policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RenewalPolicy {
    renew_before_ms: u64,
    jitter_percent: u8,
    retry_ms: u64,
    max_retry_ms: u64,
}

impl RenewalPolicy {
    /// Build a policy. `renew_before_ms` must lie in `[1 min, 30 days]`.
    pub fn new(
        renew_before_ms: u64,
        jitter_percent: u8,
        retry_ms: u64,
        max_retry_ms: u64,
    ) -> Result<Self, RenewalError> {
        if !(MIN_RENEW_BEFORE_MS..=MAX_RENEW_BEFORE_MS).contains(&renew_before_ms) {
            return Err(RenewalError::Rejected("renew_before_ms"));
        }
        if jitter_percent > MAX_JITTER_PERCENT {
            return Err(RenewalError::Rejected("jitter_percent"));
        }
        if retry_ms == 0 || retry_ms > max_retry_ms || max_retry_ms > MAX_RETRY_MS {
            return Err(RenewalError::Rejected("retry_ms"));
        }
        Ok(Self {
            renew_before_ms,
            jitter_percent,
            retry_ms,
            max_retry_ms,
        })
    }

    pub fn renew_before_ms(&self) -> u64 {
        self.renew_before_ms
    }

    pub fn jitter_percent(&self) -> u8 {
        self.jitter_percent
    }
}

impl Default for RenewalPolicy {
    fn default() -> Self {
        Self {
            renew_before_ms: 24 * 60 * 60 * 1_000,
            jitter_percent: 10,
            retry_ms: DEFAULT_RETRY_MS,
            max_retry_ms: MAX_RETRY_MS,
        }
    }
}

/// Caller-driven renewal state machine with bounded exponential backoff.
pub struct RenewalScheduler<S: CertificateSource, C: RenewalClient> {
    policy: RenewalPolicy,
    source: S,
    client: C,
    jitter_seed: u64,
    retry_at_ms: Option<u64>,
    retry_delay_ms: u64,
}

impl<S: CertificateSource, C: RenewalClient> RenewalScheduler<S, C> {
    pub fn new(policy: RenewalPolicy, source: S, client: C, jitter_seed: u64) -> Self {
        Self {
            retry_delay_ms: policy.retry_ms,
            policy,
            source,
            client,
            jitter_seed,
            retry_at_ms: None,
        }
    }

    /// Current identity from the source.
    pub fn current(&self) -> Result<CertificateIdentity, RenewalError> {
        self.source.current()
    }

    /// Time at which this identity becomes due, including deterministic jitter.
    pub fn due_at_ms(&self, identity: &CertificateIdentity) -> u64 {
        let jitter_window = (self.policy.renew_before_ms / 100)
            .saturating_mul(u64::from(self.policy.jitter_percent));
        let jitter = if jitter_window == 0 {
            0
        } else {
            mix(self.jitter_seed ^ parse_serial_seed(&identity.serial_hex)) % jitter_window
        };
        identity
            .not_after_unix_ms
            .saturating_sub(self.policy.renew_before_ms)
            .saturating_add(jitter)
    }

    /// Whether a renewal is due at `now_ms`, respecting a pending retry.
    pub fn should_renew(&self, now_ms: u64) -> Result<bool, RenewalError> {
        if let Some(retry_at) = self.retry_at_ms
            && now_ms < retry_at
        {
            return Ok(false);
        }
        let identity = self.source.current()?;
        // An expired or nearly expired certificate is always due; clock skew
        // must not postpone renewal.
        Ok(now_ms >= self.due_at_ms(&identity) || !identity.is_valid_at(now_ms))
    }

    /// Renew when due. Returns the new identity on success, `None` when not due.
    ///
    /// On any failure the previous identity remains current and the next
    /// attempt is delayed by bounded exponential backoff.
    pub fn renew_if_due(
        &mut self,
        now_ms: u64,
    ) -> Result<Option<CertificateIdentity>, RenewalError> {
        if !self.should_renew(now_ms)? {
            return Ok(None);
        }
        let current = self.source.current()?;
        match self.client.renew(&current, now_ms) {
            Ok(renewed) => {
                validate_renewal(&current, &renewed, now_ms)?;
                self.retry_at_ms = None;
                self.retry_delay_ms = self.policy.retry_ms;
                Ok(Some(renewed))
            }
            Err(error) => {
                let delay = self.retry_delay_ms;
                self.retry_at_ms = Some(now_ms.saturating_add(delay));
                self.retry_delay_ms = delay.saturating_mul(2).min(self.policy.max_retry_ms);
                Err(error)
            }
        }
    }

    /// Current bounded retry delay (diagnostics).
    pub fn retry_delay_ms(&self) -> u64 {
        self.retry_delay_ms
    }
}

fn validate_renewal(
    current: &CertificateIdentity,
    renewed: &CertificateIdentity,
    now_ms: u64,
) -> Result<(), RenewalError> {
    if renewed.serial_hex == current.serial_hex {
        return Err(RenewalError::Rejected("serial_reused"));
    }
    if !renewed.is_valid_at(now_ms) {
        return Err(RenewalError::Rejected("not_yet_valid"));
    }
    if renewed.not_after_unix_ms <= current.not_after_unix_ms {
        return Err(RenewalError::Rejected("expiry_not_extended"));
    }
    Ok(())
}

fn canonical_serial(serial: &[u8]) -> Result<String, RenewalError> {
    let first = serial
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(serial.len());
    let mut output = String::with_capacity((serial.len() - first) * 2);
    for byte in &serial[first..] {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    if output.is_empty() {
        return Err(RenewalError::InvalidMaterial("serial"));
    }
    Ok(output)
}

fn parse_serial_seed(serial_hex: &str) -> u64 {
    let mut seed = 0xcbf2_9ce4_8422_2325u64;
    for byte in serial_hex.bytes() {
        seed ^= u64::from(byte);
        seed = seed.wrapping_mul(0x100_0000_01b3);
    }
    seed
}

/// SplitMix64 finalizer: deterministic, well-distributed jitter.
fn mix(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests;
