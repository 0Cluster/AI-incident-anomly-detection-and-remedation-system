//! A bounded EST (RFC 7030) client.
//!
//! EST returns certificates inside a PKCS#7 `certs-only` CMS structure. This
//! module deliberately carries its own small DER reader instead of a CMS
//! dependency: it walks only the fixed path
//! `ContentInfo ::= SEQUENCE { oid signedData, [0] SignedData }`,
//! `SignedData ::= SEQUENCE { ..., certificates [0] IMPLICIT SET OF Certificate, ... }`,
//! and hands each certificate to `x509-parser`.
//!
//! - input and output are capped by [`MAX_EST_RESPONSE_BYTES`];
//! - indefinite lengths, trailing garbage, and nesting beyond the fixed shape
//!   are rejected;
//! - at most [`MAX_EST_CERTIFICATES`] certificates are accepted;
//! - a CSR must be non-empty DER no larger than [`MAX_EST_CSR_BYTES`].
//!
//! It is not a TLS client: the transport owns mTLS, timeouts, and redirects.
//! `/simpleenroll` and `/simplereenroll` normally require client certificates.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

pub const MAX_EST_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_EST_CSR_BYTES: usize = 64 * 1024;
pub const MAX_EST_CERTIFICATES: usize = 16;
pub const MAX_EST_URL_CHARS: usize = 512;

const OID_SIGNED_DATA: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x07, 0x02];

#[derive(Debug, thiserror::Error)]
pub enum EstError {
    #[error("EST configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("EST transport failed: {0}")]
    Transport(String),
    #[error("EST server returned HTTP {0}")]
    Http(u16),
    #[error("EST response is invalid: {0}")]
    InvalidResponse(&'static str),
    #[error("EST response is out of bounds")]
    Bounded,
}

impl EstError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidConfig(_) => "est_config_invalid",
            Self::Transport(_) => "est_transport_failed",
            Self::Http(_) => "est_http_error",
            Self::InvalidResponse(_) => "est_response_invalid",
            Self::Bounded => "est_field_too_large",
        }
    }
}

/// One bounded HTTP exchange.
#[derive(Debug, Clone)]
pub struct EstResponse {
    pub status: u16,
    /// Lowercase header names.
    pub headers: std::collections::BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl EstResponse {
    pub fn content_type(&self) -> Option<&str> {
        self.headers.get("content-type").map(String::as_str)
    }
}

/// Minimal HTTP abstraction; implementations apply mTLS and timeouts.
pub trait EstTransport: Send + Sync {
    fn request(
        &self,
        method: &str,
        url: &str,
        headers: &[(&str, String)],
        body: &[u8],
    ) -> Result<EstResponse, EstError>;
}

/// EST client over one transport.
pub struct EstClient<T: EstTransport> {
    transport: T,
    max_response_bytes: usize,
}

impl<T: EstTransport> std::fmt::Debug for EstClient<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EstClient")
            .field("max_response_bytes", &self.max_response_bytes)
            .finish()
    }
}

impl<T: EstTransport> EstClient<T> {
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            max_response_bytes: MAX_EST_RESPONSE_BYTES,
        }
    }

    pub fn with_max_response_bytes(mut self, max: usize) -> Result<Self, EstError> {
        if !(1_024..=MAX_EST_RESPONSE_BYTES).contains(&max) {
            return Err(EstError::InvalidConfig("max_response_bytes"));
        }
        self.max_response_bytes = max;
        Ok(self)
    }

    /// Fetch `/cacerts` and return the CA certificates it advertises.
    pub fn ca_certificates(&self, cacerts_url: &str) -> Result<Vec<Vec<u8>>, EstError> {
        validate_url(cacerts_url)?;
        let response = self.transport.request("GET", cacerts_url, &[], &[])?;
        self.certificates(response)
    }

    /// Submit a CSR to `/simpleenroll`.
    pub fn enroll(&self, enroll_url: &str, csr_der: &[u8]) -> Result<Vec<Vec<u8>>, EstError> {
        self.submit(enroll_url, csr_der)
    }

    /// Submit a CSR to `/simplereenroll` (the transport supplies mTLS).
    pub fn reenroll(&self, reenroll_url: &str, csr_der: &[u8]) -> Result<Vec<Vec<u8>>, EstError> {
        self.submit(reenroll_url, csr_der)
    }

    fn submit(&self, url: &str, csr_der: &[u8]) -> Result<Vec<Vec<u8>>, EstError> {
        validate_url(url)?;
        if csr_der.is_empty() {
            return Err(EstError::InvalidConfig("csr"));
        }
        if csr_der.len() > MAX_EST_CSR_BYTES {
            return Err(EstError::Bounded);
        }
        // EST carries the CSR as base64 of the DER, not PEM.
        let body = STANDARD.encode(csr_der);
        let response = self.transport.request(
            "POST",
            url,
            &[
                ("content-type", "application/pkcs10".to_owned()),
                ("content-transfer-encoding", "base64".to_owned()),
            ],
            body.as_bytes(),
        )?;
        self.certificates(response)
    }

    fn certificates(&self, response: EstResponse) -> Result<Vec<Vec<u8>>, EstError> {
        if response.status != 200 && response.status != 201 && response.status != 202 {
            return Err(EstError::Http(response.status));
        }
        if response.body.is_empty() || response.body.len() > self.max_response_bytes {
            return Err(EstError::Bounded);
        }
        if let Some(content_type) = response.content_type()
            && !content_type.trim().starts_with("application/pkcs7-mime")
        {
            return Err(EstError::InvalidResponse("content_type"));
        }
        let certificates = parse_certs_only(&response.body)?;
        if certificates.is_empty() {
            return Err(EstError::InvalidResponse("no_certificates"));
        }
        Ok(certificates)
    }
}

/// One DER TLV: tag byte, content, and the remaining bytes.
fn tlv(bytes: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let tag = *bytes.first()?;
    // Only single-byte tags appear in the fixed PKCS#7 shape.
    if tag & 0x1f == 0x1f {
        return None;
    }
    let first = *bytes.get(1)?;
    if first < 0x80 {
        let length = first as usize;
        let start = 2usize;
        let end = start.checked_add(length)?;
        return Some((tag, bytes.get(start..end)?, bytes.get(end..)?));
    }
    let count = (first & 0x7f) as usize;
    // Indefinite length and absurd length encodings are rejected.
    if count == 0 || count > 4 {
        return None;
    }
    let mut length = 0usize;
    for index in 0..count {
        length = length
            .checked_mul(256)?
            .checked_add(*bytes.get(2 + index)? as usize)?;
    }
    let start = 2 + count;
    let end = start.checked_add(length)?;
    Some((tag, bytes.get(start..end)?, bytes.get(end..)?))
}

fn expect(bytes: &[u8], tag: u8) -> Result<(&[u8], &[u8]), EstError> {
    let (actual, content, rest) = tlv(bytes).ok_or(EstError::InvalidResponse("der_shape"))?;
    if actual != tag {
        return Err(EstError::InvalidResponse("der_tag"));
    }
    Ok((content, rest))
}

/// Extract certificates from a certs-only PKCS#7 ContentInfo.
pub fn parse_certs_only(bytes: &[u8]) -> Result<Vec<Vec<u8>>, EstError> {
    if bytes.is_empty() || bytes.len() > MAX_EST_RESPONSE_BYTES {
        return Err(EstError::Bounded);
    }
    let (content_info, trailing) = expect(bytes, 0x30)?;
    if !trailing.is_empty() {
        return Err(EstError::InvalidResponse("trailing_data"));
    }
    let (oid, after_oid) = expect(content_info, 0x06)?;
    if oid != OID_SIGNED_DATA {
        return Err(EstError::InvalidResponse("content_type_oid"));
    }
    let (explicit, after_explicit) = expect(after_oid, 0xa0)?;
    if !after_explicit.is_empty() {
        return Err(EstError::InvalidResponse("content_info"));
    }
    let (signed_data, trailing) = expect(explicit, 0x30)?;
    if !trailing.is_empty() {
        return Err(EstError::InvalidResponse("signed_data"));
    }

    // Walk the SignedData fields until the optional [0] certificates.
    let mut remaining = signed_data;
    loop {
        if remaining.is_empty() {
            return Err(EstError::InvalidResponse("no_certificates"));
        }
        let (tag, content, rest) =
            tlv(remaining).ok_or(EstError::InvalidResponse("signed_data_fields"))?;
        if tag == 0xa0 {
            return certificates_field(content);
        }
        remaining = rest;
    }
}

fn certificates_field(content: &[u8]) -> Result<Vec<Vec<u8>>, EstError> {
    let mut remaining = content;
    let mut certificates = Vec::new();
    while !remaining.is_empty() {
        if certificates.len() >= MAX_EST_CERTIFICATES {
            return Err(EstError::Bounded);
        }
        let start = remaining;
        let (tag, _, rest) = tlv(remaining).ok_or(EstError::InvalidResponse("certificate"))?;
        if tag != 0x30 {
            return Err(EstError::InvalidResponse("certificate_tag"));
        }
        let consumed = start.len() - rest.len();
        let der = &start[..consumed];
        x509_parser::prelude::parse_x509_certificate(der)
            .map_err(|_| EstError::InvalidResponse("certificate_der"))?;
        certificates.push(der.to_vec());
        remaining = rest;
    }
    Ok(certificates)
}

fn validate_url(value: &str) -> Result<(), EstError> {
    if value.is_empty()
        || value.len() > MAX_EST_URL_CHARS
        || value.chars().any(char::is_control)
        || !(value.starts_with("https://") || value.starts_with("http://"))
    {
        return Err(EstError::InvalidConfig("url"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
