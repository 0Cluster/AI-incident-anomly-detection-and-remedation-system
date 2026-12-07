//! OIDC/JWT bearer authentication for the control plane.
//!
//! This crate verifies compact JWTs against a JWKS document fetched over
//! HTTPS. It is deliberately small and bounded:
//!
//! - only `RS256` and `ES256` are accepted; `none` and symmetric algorithms are
//!   rejected;
//! - tokens are capped at [`MAX_TOKEN_CHARS`], JWKS documents at
//!   [`MAX_JWKS_BYTES`], and the cache at [`MAX_KEYS`] keys;
//! - `iss`, `aud`, `exp`, and `nbf` are validated with a bounded leeway;
//! - the JWKS cache has a TTL, a minimum refresh interval, and an explicit
//!   stale-while-error policy that fails closed by default;
//! - key material and tokens are never printed by `Debug`.
//!
//! This is a verifier, not an identity provider. A deployment supplies the
//! issuer, audience, and JWKS URI from its own OIDC configuration.

use std::collections::BTreeMap;
use std::fmt;
use std::io::Read as _;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use ring::signature::{self, RsaPublicKeyComponents, UnparsedPublicKey};

/// Maximum compact-JWT length accepted.
pub const MAX_TOKEN_CHARS: usize = 8 * 1024;
/// Maximum JWKS document size accepted.
pub const MAX_JWKS_BYTES: usize = 256 * 1024;
/// Maximum number of keys retained from one JWKS document.
pub const MAX_KEYS: usize = 32;
/// Maximum clock-skew leeway.
pub const MAX_LEEWAY_SECONDS: u64 = 300;
/// Maximum accepted value of a string claim.
pub const MAX_CLAIM_CHARS: usize = 512;
/// Maximum roles retained for a principal.
pub const MAX_ROLES: usize = 64;
/// Default JWKS cache lifetime.
pub const DEFAULT_CACHE_TTL_SECONDS: u64 = 300;
/// Minimum delay between forced refreshes triggered by an unknown key id.
pub const MIN_REFRESH_INTERVAL_SECONDS: u64 = 5;

/// Bounded authentication failures. Messages never contain token material.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AuthError {
    #[error("bearer token is required")]
    Missing,
    #[error("token is malformed")]
    Malformed,
    #[error("token is too large")]
    TooLarge,
    #[error("token algorithm is not allowed")]
    UnsupportedAlgorithm,
    #[error("token key id is unknown")]
    UnknownKey,
    #[error("token signature is invalid")]
    BadSignature,
    #[error("token has expired")]
    Expired,
    #[error("token is not yet valid")]
    NotYetValid,
    #[error("token issuer does not match")]
    WrongIssuer,
    #[error("token audience does not match")]
    WrongAudience,
    #[error("token claim is missing or invalid")]
    InvalidClaim,
    #[error("JWKS is unavailable")]
    JwksUnavailable,
    #[error("JWKS document is invalid")]
    JwksInvalid,
    #[error("principal does not carry the required role")]
    InsufficientRole,
}

impl AuthError {
    /// Stable machine-readable code; safe to return to a client.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Missing => "token_required",
            Self::Malformed => "token_malformed",
            Self::TooLarge => "token_too_large",
            Self::UnsupportedAlgorithm => "token_algorithm_unsupported",
            Self::UnknownKey => "token_key_unknown",
            Self::BadSignature => "token_signature_invalid",
            Self::Expired => "token_expired",
            Self::NotYetValid => "token_not_yet_valid",
            Self::WrongIssuer => "token_issuer_invalid",
            Self::WrongAudience => "token_audience_invalid",
            Self::InvalidClaim => "token_claim_invalid",
            Self::JwksUnavailable => "jwks_unavailable",
            Self::JwksInvalid => "jwks_invalid",
            Self::InsufficientRole => "role_required",
        }
    }
}

/// Wall clock abstraction so validity and cache expiry are testable.
pub trait Clock: Send + Sync {
    fn now_unix_seconds(&self) -> u64;
}

/// The process clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_unix_seconds(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or(0)
    }
}

/// Fetches a JWKS document. Implementations must bound the response.
pub trait JwksFetcher: Send + Sync {
    fn fetch(&self, uri: &str) -> Result<Vec<u8>, AuthError>;
}

/// HTTPS JWKS fetcher with connect/read timeouts and a hard size bound.
#[derive(Debug, Clone, Default)]
pub struct UreqJwksFetcher;

impl JwksFetcher for UreqJwksFetcher {
    fn fetch(&self, uri: &str) -> Result<Vec<u8>, AuthError> {
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(3))
            .timeout_read(Duration::from_secs(5))
            .build();
        let response = agent
            .get(uri)
            .call()
            .map_err(|_| AuthError::JwksUnavailable)?;
        let mut bytes = Vec::new();
        response
            .into_reader()
            .take((MAX_JWKS_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| AuthError::JwksUnavailable)?;
        if bytes.len() > MAX_JWKS_BYTES {
            return Err(AuthError::JwksInvalid);
        }
        Ok(bytes)
    }
}

/// Signature algorithms accepted by the verifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Algorithm {
    Rs256,
    Es256,
}

impl Algorithm {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "RS256" => Some(Self::Rs256),
            "ES256" => Some(Self::Es256),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Rs256 => "RS256",
            Self::Es256 => "ES256",
        }
    }
}

/// Validated OIDC verifier configuration.
#[derive(Clone)]
pub struct OidcConfig {
    issuer: String,
    audience: String,
    jwks_uri: String,
    leeway_seconds: u64,
    cache_ttl_seconds: u64,
    stale_while_error: bool,
    algorithms: Vec<Algorithm>,
    tenant_claim: String,
    subject_claim: String,
    roles_claim: String,
}

impl OidcConfig {
    /// Build a fail-closed configuration for one issuer and audience.
    pub fn new(
        issuer: impl Into<String>,
        audience: impl Into<String>,
        jwks_uri: impl Into<String>,
    ) -> Result<Self, AuthError> {
        let issuer = issuer.into();
        let audience = audience.into();
        let jwks_uri = jwks_uri.into();
        validate_url(&issuer)?;
        validate_text(&audience)?;
        validate_url(&jwks_uri)?;
        Ok(Self {
            issuer,
            audience,
            jwks_uri,
            leeway_seconds: 30,
            cache_ttl_seconds: DEFAULT_CACHE_TTL_SECONDS,
            stale_while_error: false,
            algorithms: vec![Algorithm::Rs256, Algorithm::Es256],
            tenant_claim: "tenant_id".to_owned(),
            subject_claim: "sub".to_owned(),
            roles_claim: "roles".to_owned(),
        })
    }

    /// Clock-skew leeway applied to `exp` and `nbf`.
    pub fn with_leeway_seconds(mut self, seconds: u64) -> Result<Self, AuthError> {
        if seconds > MAX_LEEWAY_SECONDS {
            return Err(AuthError::InvalidClaim);
        }
        self.leeway_seconds = seconds;
        Ok(self)
    }

    /// How long a fetched JWKS document is considered fresh.
    pub fn with_cache_ttl_seconds(mut self, seconds: u64) -> Result<Self, AuthError> {
        if seconds == 0 || seconds > 86_400 {
            return Err(AuthError::InvalidClaim);
        }
        self.cache_ttl_seconds = seconds;
        Ok(self)
    }

    /// Allow expired cached keys when a refresh fails. Off by default.
    pub fn with_stale_while_error(mut self, enabled: bool) -> Self {
        self.stale_while_error = enabled;
        self
    }

    /// Restrict the accepted algorithms. At least one is required.
    pub fn with_algorithms(mut self, algorithms: impl IntoIterator<Item = Algorithm>) -> Self {
        let unique: BTreeMap<&'static str, Algorithm> = algorithms
            .into_iter()
            .map(|algorithm| (algorithm.name(), algorithm))
            .collect();
        if !unique.is_empty() {
            self.algorithms = unique.into_values().collect();
        }
        self
    }

    /// Claim names carrying tenant, subject, and roles.
    pub fn with_claims(
        mut self,
        tenant_claim: impl Into<String>,
        subject_claim: impl Into<String>,
        roles_claim: impl Into<String>,
    ) -> Result<Self, AuthError> {
        let tenant_claim = tenant_claim.into();
        let subject_claim = subject_claim.into();
        let roles_claim = roles_claim.into();
        validate_claim_name(&tenant_claim)?;
        validate_claim_name(&subject_claim)?;
        validate_claim_name(&roles_claim)?;
        self.tenant_claim = tenant_claim;
        self.subject_claim = subject_claim;
        self.roles_claim = roles_claim;
        Ok(self)
    }
}

impl fmt::Debug for OidcConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcConfig")
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("jwks_uri", &self.jwks_uri)
            .field("leeway_seconds", &self.leeway_seconds)
            .field("cache_ttl_seconds", &self.cache_ttl_seconds)
            .field("stale_while_error", &self.stale_while_error)
            .field("algorithms", &self.algorithms)
            .field("tenant_claim", &self.tenant_claim)
            .field("subject_claim", &self.subject_claim)
            .field("roles_claim", &self.roles_claim)
            .finish()
    }
}

/// An authenticated caller. Roles are advisory; authorization is separate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub tenant_id: String,
    pub subject: String,
    pub roles: Vec<String>,
    pub issuer: String,
    pub expires_at_unix_seconds: u64,
}

impl Principal {
    /// Exact role match. Roles are advisory here; a caller that authorizes an
    /// operation must still apply its own policy.
    pub fn has_role(&self, role: &str) -> bool {
        self.roles.iter().any(|candidate| candidate == role)
    }

    pub fn has_any_role(&self, roles: &[&str]) -> bool {
        roles.iter().any(|role| self.has_role(role))
    }

    /// Fail closed when the caller lacks an exact role.
    pub fn require_role(&self, role: &str) -> Result<(), AuthError> {
        if self.has_role(role) {
            Ok(())
        } else {
            Err(AuthError::InsufficientRole)
        }
    }
}

#[derive(Debug, Clone)]
struct Jwk {
    kid: Option<String>,
    algorithm: Option<Algorithm>,
    key: JwkKey,
}

#[derive(Clone)]
enum JwkKey {
    Rsa { n: Vec<u8>, e: Vec<u8> },
    P256 { x: Vec<u8>, y: Vec<u8> },
}

impl fmt::Debug for JwkKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rsa { .. } => formatter.write_str("Rsa(<redacted>)"),
            Self::P256 { .. } => formatter.write_str("P256(<redacted>)"),
        }
    }
}

#[derive(Default)]
struct CacheState {
    keys: Vec<Jwk>,
    fetched_at: Option<u64>,
    last_attempt: Option<u64>,
}

/// Bounded OIDC/JWT verifier with a TTL JWKS cache.
pub struct OidcVerifier {
    config: OidcConfig,
    fetcher: Arc<dyn JwksFetcher>,
    clock: Arc<dyn Clock>,
    cache: Mutex<CacheState>,
}

impl OidcVerifier {
    pub fn new(config: OidcConfig, fetcher: Arc<dyn JwksFetcher>) -> Self {
        Self {
            config,
            fetcher,
            clock: Arc::new(SystemClock),
            cache: Mutex::new(CacheState::default()),
        }
    }

    /// Replace the clock (tests).
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Verify an `Authorization` header value and return the principal.
    pub fn authenticate(&self, authorization: Option<&str>) -> Result<Principal, AuthError> {
        let header = authorization.ok_or(AuthError::Missing)?;
        let token = header
            .strip_prefix("Bearer ")
            .ok_or(AuthError::Malformed)?
            .trim();
        if token.is_empty() {
            return Err(AuthError::Malformed);
        }
        if token.len() > MAX_TOKEN_CHARS {
            return Err(AuthError::TooLarge);
        }
        let mut parts = token.split('.');
        let (Some(header_part), Some(payload_part), Some(signature_part), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(AuthError::Malformed);
        };
        let header_bytes = b64url(header_part)?;
        let payload_bytes = b64url(payload_part)?;
        let signature_bytes = b64url(signature_part)?;
        let header: serde_json::Value =
            serde_json::from_slice(&header_bytes).map_err(|_| AuthError::Malformed)?;
        let algorithm = header
            .get("alg")
            .and_then(|value| value.as_str())
            .and_then(Algorithm::parse)
            .ok_or(AuthError::UnsupportedAlgorithm)?;
        if !self.config.algorithms.contains(&algorithm) {
            return Err(AuthError::UnsupportedAlgorithm);
        }
        let kid = header.get("kid").and_then(|value| value.as_str());

        let key = match self.lookup_key(kid, algorithm) {
            Some(key) => key,
            None => {
                // A rotation may have introduced a new key id. Refresh at most
                // once per minimum interval, then fail closed.
                self.refresh(true)?;
                self.lookup_key(kid, algorithm)
                    .ok_or(AuthError::UnknownKey)?
            }
        };

        let signed = &token.as_bytes()[..header_part.len() + 1 + payload_part.len()];
        verify_signature(&key, algorithm, signed, &signature_bytes)?;

        let claims: serde_json::Value =
            serde_json::from_slice(&payload_bytes).map_err(|_| AuthError::Malformed)?;
        let now = self.clock.now_unix_seconds();
        let leeway = self.config.leeway_seconds;
        let issuer = claims
            .get("iss")
            .and_then(|value| value.as_str())
            .ok_or(AuthError::InvalidClaim)?;
        if issuer != self.config.issuer {
            return Err(AuthError::WrongIssuer);
        }
        if !audience_matches(claims.get("aud"), &self.config.audience) {
            return Err(AuthError::WrongAudience);
        }
        let expires = claims
            .get("exp")
            .and_then(|value| value.as_u64())
            .ok_or(AuthError::InvalidClaim)?;
        if expires.saturating_add(leeway) <= now {
            return Err(AuthError::Expired);
        }
        if let Some(not_before) = claims.get("nbf").and_then(|value| value.as_u64())
            && not_before > now.saturating_add(leeway)
        {
            return Err(AuthError::NotYetValid);
        }
        let tenant = claims
            .get(&self.config.tenant_claim)
            .and_then(|value| value.as_str())
            .ok_or(AuthError::InvalidClaim)?;
        validate_tenant(tenant)?;
        let subject = claims
            .get(&self.config.subject_claim)
            .and_then(|value| value.as_str())
            .ok_or(AuthError::InvalidClaim)?;
        if subject.is_empty() || subject.chars().count() > MAX_CLAIM_CHARS {
            return Err(AuthError::InvalidClaim);
        }
        let roles = parse_roles(claims.get(&self.config.roles_claim))?;
        Ok(Principal {
            tenant_id: tenant.to_owned(),
            subject: subject.to_owned(),
            roles,
            issuer: issuer.to_owned(),
            expires_at_unix_seconds: expires,
        })
    }

    /// Number of cached keys (diagnostics, never key material).
    pub fn cached_key_count(&self) -> usize {
        self.cache.lock().map(|state| state.keys.len()).unwrap_or(0)
    }

    fn lookup_key(&self, kid: Option<&str>, algorithm: Algorithm) -> Option<Jwk> {
        let state = self.cache.lock().ok()?;
        let mut matches = state.keys.iter().filter(|key| {
            key.algorithm.is_none_or(|value| value == algorithm)
                && kid.is_none_or(|kid| key.kid.as_deref() == Some(kid))
        });
        let first = matches.next()?.clone();
        if kid.is_none() && matches.next().is_some() {
            // Ambiguous without a key id.
            return None;
        }
        Some(first)
    }

    fn refresh(&self, force: bool) -> Result<(), AuthError> {
        let now = self.clock.now_unix_seconds();
        {
            let state = self.cache.lock().map_err(|_| AuthError::JwksUnavailable)?;
            let fresh = state
                .fetched_at
                .is_some_and(|at| now.saturating_sub(at) < self.config.cache_ttl_seconds);
            if !force && fresh {
                return Ok(());
            }
            if state
                .last_attempt
                .is_some_and(|at| now.saturating_sub(at) < MIN_REFRESH_INTERVAL_SECONDS)
            {
                // Rate-limit refreshes; an existing cache remains usable.
                return if state.keys.is_empty() {
                    Err(AuthError::JwksUnavailable)
                } else {
                    Ok(())
                };
            }
        }
        let fetched = self
            .fetcher
            .fetch(&self.config.jwks_uri)
            .and_then(|bytes| parse_jwks(&bytes));
        let mut state = self.cache.lock().map_err(|_| AuthError::JwksUnavailable)?;
        state.last_attempt = Some(now);
        match fetched {
            Ok(keys) => {
                state.keys = keys;
                state.fetched_at = Some(now);
                Ok(())
            }
            Err(error) => {
                if self.config.stale_while_error && !state.keys.is_empty() {
                    Ok(())
                } else {
                    Err(error)
                }
            }
        }
    }
}

impl fmt::Debug for OidcVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcVerifier")
            .field("config", &self.config)
            .field("keys", &"<redacted>")
            .finish()
    }
}

fn verify_signature(
    key: &Jwk,
    algorithm: Algorithm,
    message: &[u8],
    signature: &[u8],
) -> Result<(), AuthError> {
    match (key.key.clone(), algorithm) {
        (JwkKey::Rsa { n, e }, Algorithm::Rs256) => {
            let components = RsaPublicKeyComponents {
                n: n.as_slice(),
                e: e.as_slice(),
            };
            components
                .verify(&signature::RSA_PKCS1_2048_8192_SHA256, message, signature)
                .map_err(|_| AuthError::BadSignature)
        }
        (JwkKey::P256 { x, y }, Algorithm::Es256) => {
            if x.len() != 32 || y.len() != 32 {
                return Err(AuthError::JwksInvalid);
            }
            let mut point = Vec::with_capacity(65);
            point.push(0x04);
            point.extend_from_slice(&x);
            point.extend_from_slice(&y);
            UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, &point)
                .verify(message, signature)
                .map_err(|_| AuthError::BadSignature)
        }
        _ => Err(AuthError::UnsupportedAlgorithm),
    }
}

fn parse_jwks(bytes: &[u8]) -> Result<Vec<Jwk>, AuthError> {
    if bytes.len() > MAX_JWKS_BYTES {
        return Err(AuthError::JwksInvalid);
    }
    let document: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| AuthError::JwksInvalid)?;
    let entries = document
        .get("keys")
        .and_then(|value| value.as_array())
        .ok_or(AuthError::JwksInvalid)?;
    let mut keys = Vec::new();
    for entry in entries.iter().take(MAX_KEYS) {
        let Some(object) = entry.as_object() else {
            continue;
        };
        if object
            .get("use")
            .and_then(|value| value.as_str())
            .is_some_and(|use_| use_ != "sig")
        {
            continue;
        }
        let algorithm = match object.get("alg").and_then(|value| value.as_str()) {
            Some(name) => match Algorithm::parse(name) {
                Some(algorithm) => Some(algorithm),
                None => continue,
            },
            None => None,
        };
        let kid = object
            .get("kid")
            .and_then(|value| value.as_str())
            .filter(|value| !value.is_empty() && value.chars().count() <= 128)
            .map(str::to_owned);
        let key = match object.get("kty").and_then(|value| value.as_str()) {
            Some("RSA") => {
                let (Some(n), Some(e)) = (
                    object.get("n").and_then(|value| value.as_str()),
                    object.get("e").and_then(|value| value.as_str()),
                ) else {
                    continue;
                };
                let (Ok(n), Ok(e)) = (b64url(n), b64url(e)) else {
                    continue;
                };
                if n.is_empty() || e.is_empty() || n.len() > 1024 || e.len() > 8 {
                    continue;
                }
                JwkKey::Rsa { n, e }
            }
            Some("EC") => {
                if object.get("crv").and_then(|value| value.as_str()) != Some("P-256") {
                    continue;
                }
                let (Some(x), Some(y)) = (
                    object.get("x").and_then(|value| value.as_str()),
                    object.get("y").and_then(|value| value.as_str()),
                ) else {
                    continue;
                };
                let (Ok(x), Ok(y)) = (b64url(x), b64url(y)) else {
                    continue;
                };
                if x.len() != 32 || y.len() != 32 {
                    continue;
                }
                JwkKey::P256 { x, y }
            }
            _ => continue,
        };
        keys.push(Jwk {
            kid,
            algorithm,
            key,
        });
    }
    if keys.is_empty() {
        return Err(AuthError::JwksInvalid);
    }
    Ok(keys)
}

fn b64url(input: &str) -> Result<Vec<u8>, AuthError> {
    URL_SAFE_NO_PAD
        .decode(input)
        .or_else(|_| URL_SAFE.decode(input))
        .map_err(|_| AuthError::Malformed)
}

fn audience_matches(claim: Option<&serde_json::Value>, expected: &str) -> bool {
    match claim {
        Some(serde_json::Value::String(value)) => value == expected,
        Some(serde_json::Value::Array(values)) => values
            .iter()
            .any(|value| value.as_str().is_some_and(|value| value == expected)),
        _ => false,
    }
}

fn parse_roles(claim: Option<&serde_json::Value>) -> Result<Vec<String>, AuthError> {
    let Some(value) = claim else {
        return Ok(Vec::new());
    };
    let mut roles = Vec::new();
    match value {
        serde_json::Value::Array(values) => {
            for entry in values.iter().take(MAX_ROLES) {
                let role = entry.as_str().ok_or(AuthError::InvalidClaim)?;
                push_role(&mut roles, role)?;
            }
        }
        serde_json::Value::String(value) => {
            for role in value.split_whitespace().take(MAX_ROLES) {
                push_role(&mut roles, role)?;
            }
        }
        serde_json::Value::Null => {}
        _ => return Err(AuthError::InvalidClaim),
    }
    Ok(roles)
}

fn push_role(roles: &mut Vec<String>, role: &str) -> Result<(), AuthError> {
    if role.is_empty() || role.chars().count() > 128 || role.chars().any(char::is_control) {
        return Err(AuthError::InvalidClaim);
    }
    if !roles.iter().any(|existing| existing == role) {
        roles.push(role.to_owned());
    }
    Ok(())
}

fn validate_tenant(value: &str) -> Result<(), AuthError> {
    if value.is_empty()
        || value.chars().count() > 128
        || !value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "._:-".contains(character))
    {
        return Err(AuthError::InvalidClaim);
    }
    Ok(())
}

fn validate_text(value: &str) -> Result<(), AuthError> {
    if value.is_empty()
        || value.chars().count() > MAX_CLAIM_CHARS
        || value.chars().any(char::is_control)
    {
        return Err(AuthError::InvalidClaim);
    }
    Ok(())
}

fn validate_claim_name(value: &str) -> Result<(), AuthError> {
    if value.is_empty()
        || value.chars().count() > 64
        || !value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "_-.".contains(character))
    {
        return Err(AuthError::InvalidClaim);
    }
    Ok(())
}

fn validate_url(value: &str) -> Result<(), AuthError> {
    validate_text(value)?;
    if !(value.starts_with("https://") || value.starts_with("http://")) {
        return Err(AuthError::InvalidClaim);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
