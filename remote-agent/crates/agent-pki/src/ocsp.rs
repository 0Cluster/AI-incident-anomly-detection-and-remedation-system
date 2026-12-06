//! Minimal OCSP (RFC 6960) client with local-fixture-testable parsing.
//!
//! The client sends one bounded OCSP request for one certificate/issuer pair,
//! verifies the response signature against the pinned issuer certificate,
//! checks the response's CertID against the request, and applies an explicit
//! freshness window. It does not support delegated responder certificates or
//! request nonces; a deployment needing them must extend this module.

use std::io::Read as _;
use std::time::Duration;

use ring::signature::UnparsedPublicKey;
use sha2::{Digest as _, Sha256};
use x509_parser::prelude::{FromDer as _, X509Certificate};

pub const MAX_OCSP_RESPONSE_BYTES: usize = 256 * 1024;
pub const MAX_OCSP_REQUEST_BYTES: usize = 64 * 1024;
pub const MAX_URL_CHARS: usize = 512;
pub const DEFAULT_OCSP_TIMEOUT_MS: u64 = 5_000;

const OID_SHA256: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x02, 0x01];
const OID_BASIC_RESPONSE: &[u8] = &[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x30, 0x01, 0x01];
const OID_ECDSA_SHA256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02];
const OID_RSA_SHA256: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0b];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OcspStatus {
    Good,
    Revoked,
    Unknown,
}

impl OcspStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Good => "good",
            Self::Revoked => "revoked",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OcspError {
    #[error("OCSP configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("OCSP request failed: {0}")]
    Transport(String),
    #[error("OCSP response is invalid: {0}")]
    InvalidResponse(&'static str),
    #[error("OCSP response is out of bounds")]
    Bounded,
    #[error("OCSP signature is invalid")]
    Signature,
    #[error("OCSP status {0} is not successful")]
    ResponseStatus(u8),
    #[error("OCSP response is stale")]
    Stale,
}

impl OcspError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidConfig(_) => "ocsp_config_invalid",
            Self::Transport(_) => "ocsp_transport_failed",
            Self::InvalidResponse(_) => "ocsp_response_invalid",
            Self::Bounded => "ocsp_field_too_large",
            Self::Signature => "ocsp_signature_invalid",
            Self::ResponseStatus(_) => "ocsp_status_error",
            Self::Stale => "ocsp_stale",
        }
    }
}

/// Bounded HTTP OCSP responder fetcher.
#[derive(Debug, Clone)]
pub struct HttpOcspFetcher {
    url: String,
    timeout: Duration,
}

impl HttpOcspFetcher {
    pub fn new(url: impl Into<String>) -> Result<Self, OcspError> {
        let url = url.into();
        if url.is_empty()
            || url.len() > MAX_URL_CHARS
            || url.chars().any(char::is_control)
            || !(url.starts_with("http://") || url.starts_with("https://"))
        {
            return Err(OcspError::InvalidConfig("url"));
        }
        Ok(Self {
            url,
            timeout: Duration::from_millis(DEFAULT_OCSP_TIMEOUT_MS),
        })
    }

    /// Configured responder URL, for diagnostics.
    pub fn endpoint(&self) -> &str {
        &self.url
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.min(Duration::from_secs(30));
        self
    }
}

/// HTTP POST abstraction used by [`OcspClient`].
pub trait OcspTransport: Send + Sync {
    fn post(&self, url: &str, body: &[u8]) -> Result<Vec<u8>, OcspError>;
}

impl OcspTransport for HttpOcspFetcher {
    fn post(&self, url: &str, body: &[u8]) -> Result<Vec<u8>, OcspError> {
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(self.timeout)
            .timeout_read(self.timeout)
            .build();
        let response = agent
            .post(url)
            .set("Content-Type", "application/ocsp-request")
            .send_bytes(body)
            .map_err(|error| OcspError::Transport(error.to_string().chars().take(200).collect()))?;
        let mut bytes = Vec::new();
        response
            .into_reader()
            .take((MAX_OCSP_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|error| OcspError::Transport(error.to_string()))?;
        if bytes.is_empty() || bytes.len() > MAX_OCSP_RESPONSE_BYTES {
            return Err(OcspError::Bounded);
        }
        Ok(bytes)
    }
}

/// Verified OCSP result with bounded freshness timestamps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OcspResult {
    pub status: OcspStatus,
    pub this_update_unix_ms: u64,
    pub next_update_unix_ms: u64,
}

/// OCSP CertID built with SHA-256 hashes from the issuer and leaf serial.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OcspRequest {
    pub name_hash: Vec<u8>,
    pub key_hash: Vec<u8>,
    pub serial: Vec<u8>,
}

impl OcspRequest {
    pub fn new(serial: &[u8], issuer: &X509Certificate<'_>) -> Result<Self, OcspError> {
        let serial = leading_zero(serial);
        if serial.is_empty() || serial.len() > 32 || issuer.subject().as_raw().is_empty() {
            return Err(OcspError::InvalidResponse("cert_id"));
        }
        let name_hash = Sha256::digest(issuer.subject().as_raw()).to_vec();
        let key_hash =
            Sha256::digest(issuer.public_key().subject_public_key.data.as_ref()).to_vec();
        Ok(Self {
            name_hash,
            key_hash,
            serial,
        })
    }

    fn encode(&self) -> Vec<u8> {
        let algorithm = seq(&[der(0x06, OID_SHA256), der(0x05, &[])]);
        let cert_id = seq(&[
            algorithm,
            der(0x04, &self.name_hash),
            der(0x04, &self.key_hash),
            der(0x02, &self.serial),
        ]);
        seq(&[seq(&[seq(&[seq(&[cert_id])])])])
    }
}

/// One request/response OCSP check against a pinned issuer certificate.
#[derive(Clone)]
pub struct OcspClient<T: OcspTransport> {
    transport: T,
}

impl<T: OcspTransport> OcspClient<T> {
    pub fn new(transport: T) -> Self {
        Self { transport }
    }

    pub fn check(
        &self,
        url: &str,
        certificate_pem: &str,
        issuer_pem: &str,
        now_ms: u64,
    ) -> Result<OcspResult, OcspError> {
        let cert_der = to_der(certificate_pem)?;
        let issuer_der = to_der(issuer_pem)?;
        let (_, cert) = X509Certificate::from_der(&cert_der)
            .map_err(|_| OcspError::InvalidResponse("certificate_der"))?;
        let (_, issuer) = X509Certificate::from_der(&issuer_der)
            .map_err(|_| OcspError::InvalidResponse("issuer_der"))?;
        let request = OcspRequest::new(cert.raw_serial(), &issuer)?;
        let encoded = request.encode();
        if encoded.len() > MAX_OCSP_REQUEST_BYTES {
            return Err(OcspError::Bounded);
        }
        let body = self.transport.post(url, &encoded)?;
        let result = parse_response(
            &body,
            &request,
            issuer.public_key().subject_public_key.data.as_ref(),
            now_ms,
        )?;
        Ok(result)
    }
}

fn to_der(pem_text: &str) -> Result<Vec<u8>, OcspError> {
    if pem_text.is_empty() || pem_text.len() > MAX_OCSP_REQUEST_BYTES {
        return Err(OcspError::Bounded);
    }
    let block = pem::parse(pem_text).map_err(|_| OcspError::InvalidResponse("pem"))?;
    Ok(block.into_contents())
}

fn leading_zero(bytes: &[u8]) -> Vec<u8> {
    let first = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len());
    let value = &bytes[first..];
    if value.is_empty() {
        return Vec::new();
    }
    if value[0] & 0x80 != 0 {
        let mut out = vec![0u8];
        out.extend_from_slice(value);
        out
    } else {
        value.to_vec()
    }
}

fn parse_response(
    bytes: &[u8],
    expected: &OcspRequest,
    issuer_spki: &[u8],
    now_ms: u64,
) -> Result<OcspResult, OcspError> {
    let (tag, response, rest) = tlv(bytes).ok_or(OcspError::InvalidResponse("outer"))?;
    if tag != 0x30 || !rest.is_empty() {
        return Err(OcspError::InvalidResponse("outer"));
    }
    let (_, status_node, after_status) =
        tlv(response).ok_or(OcspError::InvalidResponse("status"))?;
    let status = status_node
        .first()
        .copied()
        .ok_or(OcspError::InvalidResponse("status"))?;
    if status != 0 {
        return Err(OcspError::ResponseStatus(status));
    }
    let (tag, extra, rest) =
        tlv(after_status).ok_or(OcspError::InvalidResponse("response_bytes"))?;
    if tag != 0xa0 || !rest.is_empty() {
        return Err(OcspError::InvalidResponse("response_bytes"));
    }
    let (tag, response_bytes, rest) =
        tlv(extra).ok_or(OcspError::InvalidResponse("response_bytes"))?;
    if tag != 0x30 || !rest.is_empty() {
        return Err(OcspError::InvalidResponse("response_bytes"));
    }
    let (_, oid, after_oid) = tlv(response_bytes).ok_or(OcspError::InvalidResponse("oid"))?;
    if oid != OID_BASIC_RESPONSE {
        return Err(OcspError::InvalidResponse("oid"));
    }
    let (tag, encoded, rest) = tlv(after_oid).ok_or(OcspError::InvalidResponse("basic"))?;
    if tag != 0x04 || !rest.is_empty() {
        return Err(OcspError::InvalidResponse("basic"));
    }
    let (tag, basic, rest) = tlv(encoded).ok_or(OcspError::InvalidResponse("basic"))?;
    if tag != 0x30 || !rest.is_empty() {
        return Err(OcspError::InvalidResponse("basic"));
    }
    let (tag, tbs, after_tbs) = tlv(basic).ok_or(OcspError::InvalidResponse("tbs"))?;
    if tag != 0x30 {
        return Err(OcspError::InvalidResponse("tbs"));
    }
    // The signature covers the complete TLV (tag + length + content), not just
    // the content slice returned by `tlv`.
    let tbs_signed = &basic[..basic.len() - after_tbs.len()];
    let (tag, algorithm, after_algorithm) =
        tlv(after_tbs).ok_or(OcspError::InvalidResponse("algorithm"))?;
    if tag != 0x30 {
        return Err(OcspError::InvalidResponse("algorithm"));
    }
    let (_, sig_oid, _) = tlv(algorithm).ok_or(OcspError::InvalidResponse("algorithm"))?;
    let (tag, bit_string, rest) =
        tlv(after_algorithm).ok_or(OcspError::InvalidResponse("signature"))?;
    if tag != 0x03 || !rest.is_empty() || bit_string.first() != Some(&0) {
        return Err(OcspError::InvalidResponse("signature"));
    }
    let signature = &bit_string[1..];
    let verified = if sig_oid == OID_ECDSA_SHA256 {
        UnparsedPublicKey::new(&ring::signature::ECDSA_P256_SHA256_ASN1, issuer_spki)
            .verify(tbs_signed, signature)
    } else if sig_oid == OID_RSA_SHA256 {
        UnparsedPublicKey::new(&ring::signature::RSA_PKCS1_2048_8192_SHA256, issuer_spki)
            .verify(tbs_signed, signature)
    } else {
        return Err(OcspError::InvalidResponse("algorithm"));
    };
    verified.map_err(|_| OcspError::Signature)?;

    let (_, responses, _) = tlv(tbs).ok_or(OcspError::InvalidResponse("responses"))?;
    let (tag, single, rest) = tlv(responses).ok_or(OcspError::InvalidResponse("single"))?;
    if tag != 0x30 || !rest.is_empty() {
        return Err(OcspError::InvalidResponse("single"));
    }
    let (tag, cert_id, after_id) = tlv(single).ok_or(OcspError::InvalidResponse("cert_id"))?;
    if tag != 0x30 {
        return Err(OcspError::InvalidResponse("cert_id"));
    }
    if !cert_id_matches(cert_id, expected) {
        return Err(OcspError::InvalidResponse("cert_id_mismatch"));
    }
    let (tag, cert_status, after_status) =
        tlv(after_id).ok_or(OcspError::InvalidResponse("cert_status"))?;
    let status = match tag {
        0x80 => OcspStatus::Good,
        0xa1 => OcspStatus::Revoked,
        0x82 => OcspStatus::Unknown,
        _ => return Err(OcspError::InvalidResponse("cert_status")),
    };
    if status == OcspStatus::Revoked && cert_status.is_empty() {
        return Err(OcspError::InvalidResponse("revoked_time"));
    }
    let (_, this_bytes, after_this) =
        tlv(after_status).ok_or(OcspError::InvalidResponse("this_update"))?;
    let this_update = parse_generalized_time(this_bytes)?;
    let mut next_update = this_update.saturating_add(3_600_000);
    if !after_this.is_empty() {
        let (tag, next_bytes, _) =
            tlv(after_this).ok_or(OcspError::InvalidResponse("next_update"))?;
        if tag == 0xa0 {
            let (_, time_bytes, _) =
                tlv(next_bytes).ok_or(OcspError::InvalidResponse("next_update"))?;
            next_update = parse_generalized_time(time_bytes)?;
        }
    }
    if now_ms < this_update || now_ms >= next_update {
        return Err(OcspError::Stale);
    }
    Ok(OcspResult {
        status,
        this_update_unix_ms: this_update,
        next_update_unix_ms: next_update,
    })
}

fn cert_id_matches(encoded: &[u8], expected: &OcspRequest) -> bool {
    let (_, alg, rest) = match tlv(encoded) {
        Some(value) => value,
        None => return false,
    };
    let (_, alg_oid, _) = match tlv(alg) {
        Some(value) => value,
        None => return false,
    };
    if alg_oid != OID_SHA256 {
        return false;
    }
    let (tag, name_hash, rest) = match tlv(rest) {
        Some(value) => value,
        None => return false,
    };
    let (tag2, key_hash, rest) = match tlv(rest) {
        Some(value) => value,
        None => return false,
    };
    let (tag3, serial, _) = match tlv(rest) {
        Some(value) => value,
        None => return false,
    };
    tag == 0x04
        && tag2 == 0x04
        && tag3 == 0x02
        && name_hash == expected.name_hash
        && key_hash == expected.key_hash
        && serial == expected.serial
}

fn parse_generalized_time(bytes: &[u8]) -> Result<u64, OcspError> {
    if bytes.len() != 15 || bytes[14] != b'Z' {
        return Err(OcspError::InvalidResponse("time"));
    }
    let text = std::str::from_utf8(bytes).map_err(|_| OcspError::InvalidResponse("time"))?;
    let number = |from: usize, to: usize| -> Result<u32, OcspError> {
        text[from..to]
            .parse::<u32>()
            .map_err(|_| OcspError::InvalidResponse("time"))
    };
    let year = number(0, 4)? as i32;
    let month = number(4, 6)?;
    let day = number(6, 8)?;
    let hour = number(8, 10)?;
    let minute = number(10, 12)?;
    let second = number(12, 14)?;
    let date = time::Date::from_calendar_date(
        year,
        time::Month::try_from(month as u8).map_err(|_| OcspError::InvalidResponse("time"))?,
        day as u8,
    )
    .map_err(|_| OcspError::InvalidResponse("time"))?;
    let time = time::Time::from_hms(hour as u8, minute as u8, second as u8)
        .map_err(|_| OcspError::InvalidResponse("time"))?;
    let seconds = date.with_time(time).assume_utc().unix_timestamp().max(0) as u64;
    Ok(seconds.saturating_mul(1_000))
}

/// Single-byte tag TLV reader that rejects indefinite lengths.
fn tlv(bytes: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let tag = *bytes.first()?;
    let first = *bytes.get(1)?;
    if first < 0x80 {
        let length = first as usize;
        let start = 2usize;
        let end = start.checked_add(length)?;
        Some((tag, bytes.get(start..end)?, bytes.get(end..)?))
    } else {
        let count = (first & 0x7f) as usize;
        if count == 0 || count > 4 {
            return None;
        }
        let mut length = 0usize;
        for byte in bytes.get(2..2 + count)? {
            length = length.checked_mul(256)?.checked_add(*byte as usize)?;
        }
        let start = 2usize + count;
        let end = start.checked_add(length)?;
        Some((tag, bytes.get(start..end)?, bytes.get(end..)?))
    }
}

fn der(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut output = vec![tag];
    let length = content.len();
    if length < 0x80 {
        output.push(length as u8);
    } else if length <= 0xff {
        output.extend_from_slice(&[0x81, length as u8]);
    } else {
        output.extend_from_slice(&[0x82, (length >> 8) as u8, length as u8]);
    }
    output.extend_from_slice(content);
    output
}

fn seq(parts: &[Vec<u8>]) -> Vec<u8> {
    der(0x30, &parts.concat())
}

/// Bounded OCSP cache with a caller-controlled failure policy.
pub struct OcspCache<T: OcspTransport> {
    client: OcspClient<T>,
    url: String,
    certificate_pem: String,
    issuer_pem: String,
    cached: Option<OcspResult>,
    max_stale_ms: u64,
    policy: crate::RevocationEnforcement,
    last_attempt_ms: Option<u64>,
}

impl<T: OcspTransport> std::fmt::Debug for OcspCache<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OcspCache")
            .field("url", &self.url)
            .field("status", &self.cached.map(|result| result.status.as_str()))
            .field(
                "expires_at_unix_ms",
                &self.cached.map(|result| result.next_update_unix_ms),
            )
            .field("policy", &self.policy)
            .finish()
    }
}

impl<T: OcspTransport> OcspCache<T> {
    pub const MIN_REFRESH_INTERVAL_MS: u64 = 5_000;
    pub const MAX_STALE_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

    pub fn new(
        client: OcspClient<T>,
        url: impl Into<String>,
        certificate_pem: impl Into<String>,
        issuer_pem: impl Into<String>,
        max_stale_ms: u64,
        policy: crate::RevocationEnforcement,
    ) -> Result<Self, OcspError> {
        let url = url.into();
        if url.is_empty() || url.len() > MAX_URL_CHARS {
            return Err(OcspError::InvalidConfig("url"));
        }
        if max_stale_ms > Self::MAX_STALE_MS {
            return Err(OcspError::InvalidConfig("max_stale_ms"));
        }
        Ok(Self {
            client,
            url,
            certificate_pem: certificate_pem.into(),
            issuer_pem: issuer_pem.into(),
            cached: None,
            max_stale_ms,
            policy,
            last_attempt_ms: None,
        })
    }

    /// Check freshness from the cache only, for use inside a handshake.
    pub fn check_cached(&self, now_ms: u64) -> Result<OcspStatus, OcspError> {
        let cached = self.cached.ok_or(OcspError::Stale)?;
        if now_ms >= cached.next_update_unix_ms {
            return Err(OcspError::Stale);
        }
        Ok(cached.status)
    }

    /// Refresh at most once per minimum interval, then apply the policy.
    pub fn check(&mut self, now_ms: u64) -> Result<OcspStatus, OcspError> {
        let fresh = self
            .cached
            .is_some_and(|result| now_ms < result.next_update_unix_ms);
        if fresh {
            return Ok(self.cached.expect("fresh").status);
        }
        if let Some(last) = self.last_attempt_ms
            && now_ms.saturating_sub(last) < Self::MIN_REFRESH_INTERVAL_MS
        {
            return self.stale_or_error(now_ms);
        }
        self.last_attempt_ms = Some(now_ms);
        match self
            .client
            .check(&self.url, &self.certificate_pem, &self.issuer_pem, now_ms)
        {
            Ok(result) => {
                self.cached = Some(result);
                Ok(result.status)
            }
            Err(error) => self.stale_or_error(now_ms).or(Err(error)),
        }
    }

    fn stale_or_error(&self, now_ms: u64) -> Result<OcspStatus, OcspError> {
        if self.policy == crate::RevocationEnforcement::BestEffort
            && let Some(cached) = self.cached
            && now_ms <= cached.next_update_unix_ms.saturating_add(self.max_stale_ms)
        {
            return Ok(cached.status);
        }
        Err(OcspError::Stale)
    }
}

#[cfg(test)]
mod tests;
