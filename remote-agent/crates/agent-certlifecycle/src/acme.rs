//! A bounded ACME (RFC 8555) client.
//!
//! The client speaks HTTP through a caller-supplied [`AcmeTransport`], signs
//! requests with an ES256 account key using JWS, and drives one order from
//! creation to certificate download. It is intentionally not a general-purpose
//! HTTP client:
//!
//! - every response is capped by [`AcmeConfig::max_response_bytes`];
//! - polling is bounded by attempts and an interval;
//! - nonces are single-use and taken from the server;
//! - one `badNonce` retry is allowed, never an unbounded loop;
//! - identifiers, contacts, and the directory are validated and bounded.
//!
//! The account key is caller-owned (custody is elsewhere); this module never
//! persists it. HTTP-01 is the primary challenge: the client returns the key
//! authorization the caller must serve at the challenge path.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const MAX_DIRECTORY_BYTES: usize = 64 * 1024;
pub const MAX_IDENTIFIERS: usize = 10;
pub const MAX_CONTACTS: usize = 5;
pub const MAX_URL_CHARS: usize = 512;
pub const MAX_TOKEN_CHARS: usize = 256;
pub const MAX_POLL_ATTEMPTS: u32 = 120;
pub const MAX_POLL_INTERVAL_MS: u64 = 60_000;

static ORDER_COUNTER: AtomicU64 = AtomicU64::new(1);

/// One HTTP exchange, already bounded by the transport.
#[derive(Debug, Clone)]
pub struct AcmeResponse {
    pub status: u16,
    /// Lowercase header names.
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl AcmeResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    pub fn json(&self) -> Result<Value, AcmeError> {
        if self.body.len() > MAX_DIRECTORY_BYTES * 16 {
            return Err(AcmeError::Bounded("response_body"));
        }
        serde_json::from_slice(&self.body).map_err(|_| AcmeError::Protocol("invalid json"))
    }
}

/// Minimal HTTP abstraction. Implementations must apply timeouts and a size cap.
pub trait AcmeTransport: Send + Sync {
    fn request(
        &self,
        method: &str,
        url: &str,
        headers: &[(&str, String)],
        body: &[u8],
    ) -> Result<AcmeResponse, AcmeError>;
}

#[derive(Debug, thiserror::Error)]
pub enum AcmeError {
    #[error("ACME configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("ACME transport failed: {0}")]
    Transport(String),
    #[error("ACME server returned HTTP {status}: {problem}")]
    Http { status: u16, problem: String },
    #[error("ACME protocol error: {0}")]
    Protocol(&'static str),
    #[error("ACME field is out of bounds: {0}")]
    Bounded(&'static str),
    #[error("ACME cryptography failed")]
    Crypto,
    #[error("ACME order was rejected: {0}")]
    Rejected(String),
    #[error("ACME polling limit reached")]
    PollLimit,
}

impl AcmeError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidConfig(_) => "acme_config_invalid",
            Self::Transport(_) => "acme_transport_failed",
            Self::Http { .. } => "acme_http_error",
            Self::Protocol(_) => "acme_protocol_error",
            Self::Bounded(_) => "acme_field_too_large",
            Self::Crypto => "acme_crypto_failed",
            Self::Rejected(_) => "acme_order_rejected",
            Self::PollLimit => "acme_poll_limit",
        }
    }

    fn is_bad_nonce(&self) -> bool {
        matches!(self, Self::Http { problem, .. }
            if problem.contains("urn:ietf:params:acme:error:badNonce"))
    }
}

/// Bounded client configuration.
#[derive(Debug, Clone, Copy)]
pub struct AcmeConfig {
    max_response_bytes: usize,
    poll_interval_ms: u64,
    max_poll_attempts: u32,
}

impl AcmeConfig {
    pub fn new(
        max_response_bytes: usize,
        poll_interval_ms: u64,
        max_poll_attempts: u32,
    ) -> Result<Self, AcmeError> {
        if !(1_024..=4 * 1024 * 1024).contains(&max_response_bytes) {
            return Err(AcmeError::InvalidConfig("max_response_bytes"));
        }
        if poll_interval_ms > MAX_POLL_INTERVAL_MS {
            return Err(AcmeError::InvalidConfig("poll_interval_ms"));
        }
        if max_poll_attempts == 0 || max_poll_attempts > MAX_POLL_ATTEMPTS {
            return Err(AcmeError::InvalidConfig("max_poll_attempts"));
        }
        Ok(Self {
            max_response_bytes,
            poll_interval_ms,
            max_poll_attempts,
        })
    }

    pub fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    pub fn poll_interval_ms(&self) -> u64 {
        self.poll_interval_ms
    }

    pub fn max_poll_attempts(&self) -> u32 {
        self.max_poll_attempts
    }
}

impl Default for AcmeConfig {
    fn default() -> Self {
        Self {
            max_response_bytes: 1024 * 1024,
            poll_interval_ms: 1_000,
            max_poll_attempts: 30,
        }
    }
}

/// Directory endpoints discovered from the directory URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcmeDirectory {
    pub new_nonce: String,
    pub new_account: String,
    pub new_order: String,
    pub revoke_certificate: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcmeOrder {
    pub url: String,
    pub status: String,
    pub authorizations: Vec<String>,
    pub finalize: String,
    pub certificate: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcmeChallenge {
    pub kind: String,
    pub url: String,
    pub token: String,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcmeAuthorization {
    pub url: String,
    pub status: String,
    pub identifier: String,
    pub challenges: Vec<AcmeChallenge>,
}

/// ES256 account key from PKCS#8 DER.
pub struct AcmeAccountKey {
    pair: EcdsaKeyPair,
}

impl AcmeAccountKey {
    pub fn from_pkcs8(pkcs8: &[u8]) -> Result<Self, AcmeError> {
        let pair = EcdsaKeyPair::from_pkcs8(
            &ECDSA_P256_SHA256_FIXED_SIGNING,
            pkcs8,
            &SystemRandom::new(),
        )
        .map_err(|_| AcmeError::Crypto)?;
        Ok(Self { pair })
    }

    /// Generate a fresh key and return it with its PKCS#8 encoding for custody.
    pub fn generate() -> Result<(Self, Vec<u8>), AcmeError> {
        let rng = SystemRandom::new();
        let document = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
            .map_err(|_| AcmeError::Crypto)?;
        let bytes = document.as_ref().to_vec();
        Ok((Self::from_pkcs8(&bytes)?, bytes))
    }

    fn coordinates(&self) -> Result<([u8; 32], [u8; 32]), AcmeError> {
        let public = self.pair.public_key().as_ref();
        if public.len() != 65 || public[0] != 0x04 {
            return Err(AcmeError::Crypto);
        }
        let mut x = [0u8; 32];
        let mut y = [0u8; 32];
        x.copy_from_slice(&public[1..33]);
        y.copy_from_slice(&public[33..65]);
        Ok((x, y))
    }

    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, AcmeError> {
        self.pair
            .sign(&SystemRandom::new(), message)
            .map(|signature| signature.as_ref().to_vec())
            .map_err(|_| AcmeError::Crypto)
    }

    /// RFC 7638 JWK thumbprint of the account key.
    pub fn thumbprint(&self) -> Result<String, AcmeError> {
        let (x, y) = self.coordinates()?;
        let canonical = format!(
            "{{\"crv\":\"P-256\",\"kty\":\"EC\",\"x\":\"{}\",\"y\":\"{}\"}}",
            URL_SAFE_NO_PAD.encode(x),
            URL_SAFE_NO_PAD.encode(y)
        );
        Ok(URL_SAFE_NO_PAD.encode(Sha256::digest(canonical.as_bytes())))
    }

    fn jwk(&self) -> Result<Value, AcmeError> {
        let (x, y) = self.coordinates()?;
        Ok(json!({
            "crv": "P-256",
            "kty": "EC",
            "x": URL_SAFE_NO_PAD.encode(x),
            "y": URL_SAFE_NO_PAD.encode(y),
        }))
    }
}

impl fmt::Debug for AcmeAccountKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AcmeAccountKey(<redacted>)")
    }
}

/// One ACME account and order session.
pub struct AcmeClient<T: AcmeTransport> {
    transport: T,
    key: AcmeAccountKey,
    directory_url: String,
    directory: Option<AcmeDirectory>,
    kid: Option<String>,
    nonce: Option<String>,
    config: AcmeConfig,
}

impl<T: AcmeTransport> fmt::Debug for AcmeClient<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AcmeClient")
            .field("directory_url", &self.directory_url)
            .field("directory", &self.directory)
            .field("kid", &self.kid.as_ref().map(|_| "<present>"))
            .field("nonce", &self.nonce.as_ref().map(|_| "<present>"))
            .field("config", &self.config)
            .finish()
    }
}

impl<T: AcmeTransport> AcmeClient<T> {
    pub fn new(
        transport: T,
        key: AcmeAccountKey,
        directory_url: impl Into<String>,
        config: AcmeConfig,
    ) -> Result<Self, AcmeError> {
        let directory_url = directory_url.into();
        validate_url(&directory_url)?;
        Ok(Self {
            transport,
            key,
            directory_url,
            directory: None,
            kid: None,
            nonce: None,
            config,
        })
    }

    pub fn kid(&self) -> Option<&str> {
        self.kid.as_deref()
    }

    /// Fetch and validate the directory.
    pub fn discover(&mut self) -> Result<AcmeDirectory, AcmeError> {
        let response = self
            .transport
            .request("GET", &self.directory_url, &[], &[])?;
        check_status(&response)?;
        if response.body.len() > MAX_DIRECTORY_BYTES {
            return Err(AcmeError::Bounded("directory"));
        }
        let document = response.json()?;
        let directory = AcmeDirectory {
            new_nonce: required_url(&document, "newNonce")?,
            new_account: required_url(&document, "newAccount")?,
            new_order: required_url(&document, "newOrder")?,
            revoke_certificate: document
                .get("revokeCert")
                .and_then(Value::as_str)
                .map(str::to_owned),
        };
        self.directory = Some(directory.clone());
        Ok(directory)
    }

    /// Register the account (or look up an existing one) and retain its URL.
    pub fn register_account(&mut self, contacts: &[String]) -> Result<String, AcmeError> {
        if contacts.len() > MAX_CONTACTS {
            return Err(AcmeError::Bounded("contacts"));
        }
        for contact in contacts {
            if contact.is_empty()
                || contact.len() > MAX_URL_CHARS
                || !(contact.starts_with("mailto:") || contact.starts_with("https://"))
                || contact.chars().any(char::is_control)
            {
                return Err(AcmeError::InvalidConfig("contact"));
            }
        }
        let directory = self.ensure_directory()?;
        let payload = json!({
            "contact": contacts,
            "termsOfServiceAgreed": true,
        });
        let response = self.post(&directory.new_account, Some(&payload), true)?;
        check_status(&response)?;
        let kid = response
            .header("location")
            .ok_or(AcmeError::Protocol("account location missing"))?
            .to_owned();
        validate_url(&kid)?;
        self.kid = Some(kid.clone());
        Ok(kid)
    }

    /// Create an order for DNS names / IP identifiers.
    pub fn new_order(&mut self, identifiers: &[String]) -> Result<AcmeOrder, AcmeError> {
        if identifiers.is_empty() || identifiers.len() > MAX_IDENTIFIERS {
            return Err(AcmeError::Bounded("identifiers"));
        }
        let entries: Vec<Value> = identifiers
            .iter()
            .map(|identifier| {
                let kind = if identifier.parse::<std::net::IpAddr>().is_ok() {
                    "ip"
                } else {
                    "dns"
                };
                json!({ "type": kind, "value": identifier })
            })
            .collect();
        let directory = self.ensure_directory()?;
        let response = self.post(
            &directory.new_order,
            Some(&json!({ "identifiers": entries })),
            false,
        )?;
        check_status(&response)?;
        let url = response
            .header("location")
            .ok_or(AcmeError::Protocol("order location missing"))?
            .to_owned();
        validate_url(&url)?;
        self.order_from(&response.json()?, url)
    }

    fn order_from(&self, document: &Value, url: String) -> Result<AcmeOrder, AcmeError> {
        let authorizations = document
            .get("authorizations")
            .and_then(Value::as_array)
            .ok_or(AcmeError::Protocol("authorizations missing"))?
            .iter()
            .map(|entry| {
                entry
                    .as_str()
                    .ok_or(AcmeError::Protocol("authorization url invalid"))
                    .and_then(validate_url)
                    .map(|()| entry.as_str().unwrap_or_default().to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?;
        if authorizations.is_empty() || authorizations.len() > MAX_IDENTIFIERS {
            return Err(AcmeError::Bounded("authorizations"));
        }
        Ok(AcmeOrder {
            url,
            status: required_str(document, "status")?,
            authorizations,
            finalize: required_url(document, "finalize")?,
            certificate: document
                .get("certificate")
                .and_then(Value::as_str)
                .map(str::to_owned),
        })
    }

    pub fn authorization(&mut self, url: &str) -> Result<AcmeAuthorization, AcmeError> {
        validate_url(url)?;
        let response = self.post(url, None, false)?;
        check_status(&response)?;
        let document = response.json()?;
        let challenges = document
            .get("challenges")
            .and_then(Value::as_array)
            .ok_or(AcmeError::Protocol("challenges missing"))?
            .iter()
            .take(16)
            .map(|challenge| {
                Ok(AcmeChallenge {
                    kind: required_str(challenge, "type")?,
                    url: required_url(challenge, "url")?,
                    token: required_str(challenge, "token")?,
                    status: required_str(challenge, "status")?,
                })
            })
            .collect::<Result<Vec<_>, AcmeError>>()?;
        let identifier = document
            .pointer("/identifier/value")
            .and_then(Value::as_str)
            .ok_or(AcmeError::Protocol("identifier missing"))?
            .to_owned();
        Ok(AcmeAuthorization {
            url: url.to_owned(),
            status: required_str(&document, "status")?,
            identifier,
            challenges,
        })
    }

    /// The value to serve at `/.well-known/acme-challenge/<token>`.
    pub fn http01_key_authorization(&self, token: &str) -> Result<String, AcmeError> {
        if token.is_empty()
            || token.len() > MAX_TOKEN_CHARS
            || !token
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(AcmeError::InvalidConfig("token"));
        }
        Ok(format!("{token}.{}", self.key.thumbprint()?))
    }

    /// Tell the server the HTTP-01 challenge is ready.
    pub fn respond_challenge(&mut self, challenge_url: &str) -> Result<String, AcmeError> {
        validate_url(challenge_url)?;
        let response = self.post(challenge_url, Some(&json!({})), false)?;
        check_status(&response)?;
        let document = response.json()?;
        required_str(&document, "status")
    }

    /// Poll an authorization until it is valid or invalid.
    pub fn wait_authorization(&mut self, url: &str) -> Result<AcmeAuthorization, AcmeError> {
        for attempt in 0..self.config.max_poll_attempts {
            let authorization = self.authorization(url)?;
            match authorization.status.as_str() {
                "valid" => return Ok(authorization),
                "invalid" | "deactivated" | "expired" | "revoked" => {
                    return Err(AcmeError::Rejected(authorization.status));
                }
                _ => {}
            }
            if attempt + 1 < self.config.max_poll_attempts {
                std::thread::sleep(Duration::from_millis(self.config.poll_interval_ms));
            }
        }
        Err(AcmeError::PollLimit)
    }

    /// Finalize the order with a DER-encoded CSR. `order_url` is retained so
    /// the caller can poll the order afterwards.
    pub fn finalize(
        &mut self,
        order_url: &str,
        finalize_url: &str,
        csr_der: &[u8],
    ) -> Result<AcmeOrder, AcmeError> {
        validate_url(order_url)?;
        validate_url(finalize_url)?;
        if csr_der.is_empty() || csr_der.len() > 64 * 1024 {
            return Err(AcmeError::Bounded("csr"));
        }
        let response = self.post(
            finalize_url,
            Some(&json!({ "csr": URL_SAFE_NO_PAD.encode(csr_der) })),
            false,
        )?;
        check_status(&response)?;
        self.order_from(&response.json()?, order_url.to_owned())
    }

    /// Poll an order until it is valid and return its certificate URL.
    pub fn wait_order(&mut self, order_url: &str) -> Result<AcmeOrder, AcmeError> {
        validate_url(order_url)?;
        for attempt in 0..self.config.max_poll_attempts {
            let response = self.post(order_url, None, false)?;
            check_status(&response)?;
            let order = self.order_from(&response.json()?, order_url.to_owned())?;
            match order.status.as_str() {
                "valid" => {
                    if order.certificate.is_none() {
                        return Err(AcmeError::Protocol("certificate url missing"));
                    }
                    return Ok(order);
                }
                "invalid" => return Err(AcmeError::Rejected(order.status)),
                _ => {}
            }
            if attempt + 1 < self.config.max_poll_attempts {
                std::thread::sleep(Duration::from_millis(self.config.poll_interval_ms));
            }
        }
        Err(AcmeError::PollLimit)
    }

    /// Download the issued certificate chain (bounded PEM or DER).
    pub fn download_certificate(&mut self, certificate_url: &str) -> Result<Vec<u8>, AcmeError> {
        validate_url(certificate_url)?;
        let response = self.post(certificate_url, None, false)?;
        check_status(&response)?;
        if response.body.is_empty() || response.body.len() > self.config.max_response_bytes {
            return Err(AcmeError::Bounded("certificate"));
        }
        // Validate the first certificate so a truncated or garbage body is
        // never handed to the TLS layer.
        let der = if response.body.starts_with(b"-----BEGIN") {
            ::pem::parse(&response.body)
                .map_err(|_| AcmeError::Protocol("invalid certificate pem"))?
                .into_contents()
        } else {
            response.body.clone()
        };
        x509_parser::prelude::parse_x509_certificate(&der)
            .map_err(|_| AcmeError::Protocol("invalid certificate der"))?;
        Ok(response.body)
    }

    /// Run the HTTP-01 flow for one identifier set and return the chain.
    pub fn obtain_http01(
        &mut self,
        identifiers: &[String],
        csr_der: &[u8],
        challenge_file: &mut dyn FnMut(&str, &str) -> Result<(), AcmeError>,
    ) -> Result<Vec<u8>, AcmeError> {
        if self.kid.is_none() {
            self.register_account(&[])?;
        }
        let mut order = self.new_order(identifiers)?;
        let authorizations = order.authorizations.clone();
        for url in authorizations {
            let authorization = self.authorization(&url)?;
            if authorization.status == "valid" {
                continue;
            }
            let challenge = authorization
                .challenges
                .iter()
                .find(|challenge| challenge.kind == "http-01")
                .ok_or(AcmeError::Protocol("http-01 challenge missing"))?;
            let key_authorization = self.http01_key_authorization(&challenge.token)?;
            challenge_file(&challenge.token, &key_authorization)?;
            self.respond_challenge(&challenge.url)?;
            self.wait_authorization(&url)?;
        }
        order = self.finalize(&order.url, &order.finalize, csr_der)?;
        let order = self.wait_order(&order.url)?;
        self.download_certificate(
            order
                .certificate
                .as_deref()
                .ok_or(AcmeError::Protocol("certificate url missing"))?,
        )
    }

    fn ensure_directory(&mut self) -> Result<AcmeDirectory, AcmeError> {
        if let Some(directory) = &self.directory {
            return Ok(directory.clone());
        }
        self.discover()
    }

    fn post(
        &mut self,
        url: &str,
        payload: Option<&Value>,
        use_jwk: bool,
    ) -> Result<AcmeResponse, AcmeError> {
        validate_url(url)?;
        if !use_jwk && self.kid.is_none() {
            return Err(AcmeError::Protocol("account is not registered"));
        }
        let mut attempt = 0;
        loop {
            let nonce = self.take_nonce()?;
            let protected = if use_jwk {
                json!({
                    "alg": "ES256",
                    "nonce": nonce,
                    "url": url,
                    "jwk": self.key.jwk()?,
                })
            } else {
                json!({
                    "alg": "ES256",
                    "nonce": nonce,
                    "url": url,
                    "kid": self.kid,
                })
            };
            let protected = URL_SAFE_NO_PAD
                .encode(serde_json::to_vec(&protected).map_err(|_| AcmeError::Crypto)?);
            let body = match payload {
                Some(value) => URL_SAFE_NO_PAD
                    .encode(serde_json::to_vec(value).map_err(|_| AcmeError::Crypto)?),
                None => String::new(),
            };
            let signing_input = format!("{protected}.{body}");
            let signature = self.key.sign(signing_input.as_bytes())?;
            let jws = json!({
                "protected": protected,
                "payload": body,
                "signature": URL_SAFE_NO_PAD.encode(signature),
            });
            let request_body = serde_json::to_vec(&jws).map_err(|_| AcmeError::Crypto)?;
            let response = self.transport.request(
                "POST",
                url,
                &[("content-type", "application/jose+json".to_owned())],
                &request_body,
            )?;
            if response.body.len() > self.config.max_response_bytes {
                return Err(AcmeError::Bounded("response"));
            }
            if let Some(nonce) = response.header("replay-nonce") {
                self.nonce = Some(bound_nonce(nonce)?);
            }
            let error = error_for(&response);
            if attempt == 0 && error.as_ref().is_some_and(AcmeError::is_bad_nonce) {
                attempt += 1;
                // The server's fresh nonce (if any) is used on the retry; else
                // fetch one below.
                continue;
            }
            return match error {
                Some(error) => Err(error),
                None => Ok(response),
            };
        }
    }

    fn take_nonce(&mut self) -> Result<String, AcmeError> {
        if let Some(nonce) = self.nonce.take() {
            return Ok(nonce);
        }
        let directory = self.ensure_directory()?;
        let response = self
            .transport
            .request("HEAD", &directory.new_nonce, &[], &[])?;
        let nonce = response
            .header("replay-nonce")
            .ok_or(AcmeError::Protocol("nonce missing"))?;
        bound_nonce(nonce)
    }

    /// Order counter helper for deterministic local stubs.
    pub fn next_order_sequence() -> u64 {
        ORDER_COUNTER.fetch_add(1, Ordering::Relaxed)
    }
}

fn bound_nonce(nonce: &str) -> Result<String, AcmeError> {
    if nonce.is_empty() || nonce.len() > 512 || !nonce.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(AcmeError::Protocol("nonce invalid"));
    }
    Ok(nonce.to_owned())
}

fn error_for(response: &AcmeResponse) -> Option<AcmeError> {
    if (200..300).contains(&response.status) {
        return None;
    }
    let problem = response
        .json()
        .ok()
        .and_then(|document| {
            document
                .get("type")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "unknown problem".to_owned());
    Some(AcmeError::Http {
        status: response.status,
        problem: problem.chars().take(256).collect(),
    })
}

fn check_status(response: &AcmeResponse) -> Result<(), AcmeError> {
    match error_for(response) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn required_str(document: &Value, field: &str) -> Result<String, AcmeError> {
    document
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= MAX_URL_CHARS)
        .map(str::to_owned)
        .ok_or(AcmeError::Protocol("required field missing"))
}

fn required_url(document: &Value, field: &str) -> Result<String, AcmeError> {
    let value = required_str(document, field)?;
    validate_url(&value)?;
    Ok(value)
}

fn validate_url(value: &str) -> Result<(), AcmeError> {
    if value.is_empty()
        || value.len() > MAX_URL_CHARS
        || value.chars().any(char::is_control)
        || !(value.starts_with("https://") || value.starts_with("http://"))
    {
        return Err(AcmeError::InvalidConfig("url"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
