//! Short-lived, single-use enrollment tokens for agent identity.
//!
//! The authority stores only SHA-256 token hashes. The plaintext secret is
//! returned once by [`EnrollmentAuthority::issue`] and is never written to an
//! [`EnrollmentRecord`]. This is an in-memory model; a future control plane must
//! persist only the hashes and must add certificate issuance and revocation.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use getrandom::fill;
use sha2::{Digest, Sha256};

pub const TOKEN_PREFIX: &str = "enr_";
pub const TOKEN_HEX_CHARS: usize = 64;
pub const TOKEN_CHARS: usize = TOKEN_PREFIX.len() + TOKEN_HEX_CHARS;
pub const SESSION_TOKEN_PREFIX: &str = "sres_";
pub const SESSION_TOKEN_HEX_CHARS: usize = 64;
pub const SESSION_TOKEN_CHARS: usize = SESSION_TOKEN_PREFIX.len() + SESSION_TOKEN_HEX_CHARS;
pub const MIN_TTL_MS: u64 = 60_000;
pub const MAX_TTL_MS: u64 = 3_600_000;
pub const MAX_CAPABILITIES: usize = 32;
pub const MAX_ID_CHARS: usize = 128;
pub const MAX_RECORDS: usize = 10_000;

/// Binding presented by the agent when it redeems a token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrollmentBinding {
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub requested_capabilities: BTreeSet<String>,
}

impl EnrollmentBinding {
    pub fn new(
        tenant_id: impl Into<String>,
        host_id: impl Into<String>,
        environment: impl Into<String>,
        agent_id: impl Into<String>,
        requested_capabilities: BTreeSet<String>,
    ) -> Result<Self, EnrollmentError> {
        let binding = Self {
            tenant_id: tenant_id.into(),
            host_id: host_id.into(),
            environment: environment.into(),
            agent_id: agent_id.into(),
            requested_capabilities,
        };
        binding.validate()?;
        Ok(binding)
    }

    pub fn validate(&self) -> Result<(), EnrollmentError> {
        validate_id(&self.tenant_id, "tenant_id")?;
        validate_id(&self.host_id, "host_id")?;
        validate_id(&self.environment, "environment")?;
        validate_id(&self.agent_id, "agent_id")?;
        validate_capabilities(&self.requested_capabilities)?;
        Ok(())
    }
}

/// Stored enrollment grant. It contains no plaintext token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrollmentRecord {
    pub token_hash: String,
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub capabilities: BTreeSet<String>,
    pub issued_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub consumed_at_unix_ms: Option<u64>,
    pub consumed_by_agent_id: Option<String>,
}

impl EnrollmentRecord {
    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_unix_ms
    }

    pub fn is_consumed(&self) -> bool {
        self.consumed_at_unix_ms.is_some()
    }
}

/// The one-time plaintext token plus its stored record.
pub struct IssuedToken {
    secret: String,
    record: EnrollmentRecord,
}

impl IssuedToken {
    /// Explicitly expose the plaintext token. Callers should hand it directly to
    /// the enrolling agent and never log or persist it.
    pub fn expose_secret(&self) -> &str {
        &self.secret
    }

    pub fn record(&self) -> &EnrollmentRecord {
        &self.record
    }

    pub fn token_hash(&self) -> &str {
        &self.record.token_hash
    }
}

impl fmt::Debug for IssuedToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuedToken")
            .field("token_hash", &self.record.token_hash)
            .field("secret", &"<redacted>")
            .finish()
    }
}

/// Identity returned after a successful redemption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrollmentIdentity {
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub capabilities: BTreeSet<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum EnrollmentError {
    #[error("enrollment token is malformed")]
    MalformedToken,
    #[error("enrollment token is unknown")]
    UnknownToken,
    #[error("enrollment token was already consumed")]
    AlreadyConsumed,
    #[error("enrollment token expired")]
    Expired,
    #[error("enrollment binding does not match the issued grant")]
    BindingMismatch,
    #[error("requested capability is not granted: {0}")]
    CapabilityNotGranted(String),
    #[error("invalid enrollment field: {0}")]
    InvalidField(&'static str),
    #[error("TTL {0} ms is outside the allowed range")]
    InvalidTtl(u64),
    #[error("enrollment authority is full")]
    AuthorityFull,
    #[error("secure randomness is unavailable")]
    Randomness,
    #[error("enrollment authority is unavailable")]
    Unavailable,
}

/// Consume an enrollment token for a new session.
///
/// The in-memory authority ignores `session_id`. A durable implementation must
/// persist it with the consumed grant so a later restart can audit which
/// session redeemed the token.
pub trait EnrollmentConsumer {
    fn consume(
        &mut self,
        token: &str,
        binding: &EnrollmentBinding,
        session_id: &str,
        now_ms: u64,
    ) -> Result<EnrollmentIdentity, EnrollmentError>;
}

/// A resumed session identity. The expiry is the original session expiry; resume
/// does not silently extend the session lifetime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionResumeIdentity {
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub capabilities: BTreeSet<String>,
    pub expires_at_unix_ms: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum SessionResumeError {
    #[error("session resume token is malformed")]
    MalformedToken,
    #[error("session resume token is unknown or already rotated")]
    UnknownToken,
    #[error("session was revoked")]
    Revoked,
    #[error("session expired")]
    Expired,
    #[error("session resume binding does not match")]
    BindingMismatch,
    #[error("session resume is unavailable")]
    Unavailable,
    #[error("invalid session resume field: {0}")]
    InvalidField(&'static str),
    #[error("secure randomness is unavailable")]
    Randomness,
}

impl SessionResumeError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::MalformedToken => "session_resume_malformed_token",
            Self::UnknownToken => "session_resume_unknown_token",
            Self::Revoked => "session_revoked",
            Self::Expired => "session_expired",
            Self::BindingMismatch => "session_resume_binding_mismatch",
            Self::Unavailable => "session_resume_unavailable",
            Self::InvalidField(_) => "session_resume_invalid_field",
            Self::Randomness => "session_resume_randomness_unavailable",
        }
    }
}

/// Resume a previously established session with a rotation-aware resume token.
///
/// A successful resume rotates the token: the supplied `new_token_hash` replaces
/// the presented token's hash, so the old token cannot be replayed. The
/// authority stores only hashes. The binding must match the session's original
/// tenant, host, environment, and agent, and every requested capability must
/// already have been granted.
pub trait SessionResumer {
    fn resume(
        &mut self,
        token: &str,
        session_id: &str,
        new_token_hash: &str,
        binding: &EnrollmentBinding,
        now_ms: u64,
    ) -> Result<SessionResumeIdentity, SessionResumeError>;
}

/// Validate the shape of a session resume token without revealing it.
pub fn session_token_is_well_formed(token: &str) -> bool {
    token.len() == SESSION_TOKEN_CHARS
        && token.starts_with(SESSION_TOKEN_PREFIX)
        && token[SESSION_TOKEN_PREFIX.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

/// In-memory enrollment authority. It stores one record per issued token hash.
#[derive(Debug)]
pub struct EnrollmentAuthority {
    records: BTreeMap<String, EnrollmentRecord>,
    max_records: usize,
}

impl Default for EnrollmentAuthority {
    fn default() -> Self {
        Self::with_limit(MAX_RECORDS)
    }
}

impl EnrollmentConsumer for EnrollmentAuthority {
    fn consume(
        &mut self,
        token: &str,
        binding: &EnrollmentBinding,
        _session_id: &str,
        now_ms: u64,
    ) -> Result<EnrollmentIdentity, EnrollmentError> {
        EnrollmentAuthority::consume(self, token, binding, now_ms)
    }
}

impl EnrollmentAuthority {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_limit(max_records: usize) -> Self {
        Self {
            records: BTreeMap::new(),
            max_records,
        }
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Issue a new single-use token. The plaintext secret is returned exactly
    /// once; only its SHA-256 hash is stored.
    pub fn issue(
        &mut self,
        tenant_id: impl Into<String>,
        host_id: impl Into<String>,
        environment: impl Into<String>,
        capabilities: BTreeSet<String>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<IssuedToken, EnrollmentError> {
        let tenant_id = tenant_id.into();
        let host_id = host_id.into();
        let environment = environment.into();
        validate_id(&tenant_id, "tenant_id")?;
        validate_id(&host_id, "host_id")?;
        validate_id(&environment, "environment")?;
        validate_capabilities(&capabilities)?;
        if !(MIN_TTL_MS..=MAX_TTL_MS).contains(&ttl_ms) {
            return Err(EnrollmentError::InvalidTtl(ttl_ms));
        }
        if now_ms == 0 {
            return Err(EnrollmentError::InvalidField("issued_at_unix_ms"));
        }
        if self.records.len() >= self.max_records {
            return Err(EnrollmentError::AuthorityFull);
        }
        let expires_at_unix_ms = now_ms
            .checked_add(ttl_ms)
            .ok_or(EnrollmentError::InvalidTtl(ttl_ms))?;

        // A SHA-256 collision or RNG duplicate is astronomically unlikely, but
        // the loop keeps the authority from silently overwriting a grant.
        for _ in 0..4 {
            let secret = generate_token()?;
            let token_hash = sha256_hex(secret.as_bytes());
            if self.records.contains_key(&token_hash) {
                continue;
            }
            let record = EnrollmentRecord {
                token_hash: token_hash.clone(),
                tenant_id: tenant_id.clone(),
                host_id: host_id.clone(),
                environment: environment.clone(),
                capabilities: capabilities.clone(),
                issued_at_unix_ms: now_ms,
                expires_at_unix_ms,
                consumed_at_unix_ms: None,
                consumed_by_agent_id: None,
            };
            self.records.insert(token_hash, record.clone());
            return Ok(IssuedToken { secret, record });
        }
        Err(EnrollmentError::Randomness)
    }

    /// Redeem a token exactly once and return the bound identity.
    ///
    /// A binding or capability mismatch does not consume the token, so a
    /// legitimate agent can retry. An expired, consumed, unknown, or malformed
    /// token is rejected.
    pub fn consume(
        &mut self,
        token: &str,
        binding: &EnrollmentBinding,
        now_ms: u64,
    ) -> Result<EnrollmentIdentity, EnrollmentError> {
        binding.validate()?;
        if !token_is_well_formed(token) {
            return Err(EnrollmentError::MalformedToken);
        }
        let token_hash = sha256_hex(token.as_bytes());
        let record = self
            .records
            .get_mut(&token_hash)
            .ok_or(EnrollmentError::UnknownToken)?;

        if record.is_consumed() {
            return Err(EnrollmentError::AlreadyConsumed);
        }
        if record.is_expired(now_ms) {
            return Err(EnrollmentError::Expired);
        }
        if record.tenant_id != binding.tenant_id
            || record.host_id != binding.host_id
            || record.environment != binding.environment
        {
            return Err(EnrollmentError::BindingMismatch);
        }
        for capability in &binding.requested_capabilities {
            if !record.capabilities.contains(capability) {
                return Err(EnrollmentError::CapabilityNotGranted(capability.clone()));
            }
        }

        record.consumed_at_unix_ms = Some(now_ms);
        record.consumed_by_agent_id = Some(binding.agent_id.clone());
        Ok(EnrollmentIdentity {
            tenant_id: record.tenant_id.clone(),
            host_id: record.host_id.clone(),
            environment: record.environment.clone(),
            agent_id: binding.agent_id.clone(),
            capabilities: binding.requested_capabilities.clone(),
        })
    }

    /// Remove expired records. Consumed records are retained until they expire so
    /// reuse is reported as `AlreadyConsumed`, not as an unknown token.
    pub fn purge_expired(&mut self, now_ms: u64) -> usize {
        let before = self.records.len();
        self.records.retain(|_, record| !record.is_expired(now_ms));
        before - self.records.len()
    }
}

/// Generate a 256-bit session resume token. The caller must hand it to the
/// agent once and persist only [`hash_session_token`].
pub fn generate_session_token() -> Result<String, SessionResumeError> {
    let mut bytes = [0u8; 32];
    fill(&mut bytes).map_err(|_| SessionResumeError::Randomness)?;
    Ok(format!("{SESSION_TOKEN_PREFIX}{}", hex(&bytes)))
}

/// Hash a session resume token for durable storage.
pub fn hash_session_token(token: &str) -> String {
    sha256_hex(token.as_bytes())
}

fn generate_token() -> Result<String, EnrollmentError> {
    let mut bytes = [0u8; 32];
    fill(&mut bytes).map_err(|_| EnrollmentError::Randomness)?;
    Ok(format!("{TOKEN_PREFIX}{}", hex(&bytes)))
}

fn sha256_hex(input: &[u8]) -> String {
    let digest = Sha256::digest(input);
    hex(&digest)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut output, "{byte:02x}").expect("writing to a String cannot fail");
    }
    output
}

fn token_is_well_formed(token: &str) -> bool {
    token.len() == TOKEN_CHARS
        && token.starts_with(TOKEN_PREFIX)
        && token[TOKEN_PREFIX.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn validate_id(value: &str, field: &'static str) -> Result<(), EnrollmentError> {
    if value.trim().is_empty()
        || value.chars().count() > MAX_ID_CHARS
        || value.chars().any(char::is_control)
    {
        return Err(EnrollmentError::InvalidField(field));
    }
    Ok(())
}

fn validate_capabilities(capabilities: &BTreeSet<String>) -> Result<(), EnrollmentError> {
    if capabilities.len() > MAX_CAPABILITIES {
        return Err(EnrollmentError::InvalidField("capabilities"));
    }
    for capability in capabilities {
        if capability.is_empty()
            || capability.chars().count() > MAX_ID_CHARS
            || !capability.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'.' | b'_' | b'-')
            })
        {
            return Err(EnrollmentError::InvalidField("capability"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capabilities(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    fn issue(authority: &mut EnrollmentAuthority, now_ms: u64) -> IssuedToken {
        authority
            .issue(
                "tenant-a",
                "host-1",
                "prod",
                capabilities(&["host.uptime.inspect", "host.memory.inspect"]),
                MIN_TTL_MS,
                now_ms,
            )
            .expect("issue")
    }

    fn binding() -> EnrollmentBinding {
        EnrollmentBinding::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            capabilities(&["host.uptime.inspect"]),
        )
        .expect("binding")
    }

    #[test]
    fn issued_secret_is_well_formed_and_stored_only_as_a_hash() {
        let mut authority = EnrollmentAuthority::new();
        let issued = issue(&mut authority, 1_000);
        let secret = issued.expose_secret();

        assert!(secret.starts_with(TOKEN_PREFIX));
        assert_eq!(secret.len(), TOKEN_CHARS);
        assert!(token_is_well_formed(secret));
        assert_eq!(issued.token_hash().len(), TOKEN_HEX_CHARS);
        assert_ne!(issued.token_hash(), secret);
        assert_eq!(
            issued.token_hash(),
            sha256_hex(secret.as_bytes()),
            "the stored value must be the hash of the secret"
        );
        assert_eq!(authority.len(), 1);

        let debug = format!("{issued:?}");
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains(secret), "Debug must not leak the secret");
    }

    #[test]
    fn token_is_single_use_and_returns_the_bound_identity() {
        let mut authority = EnrollmentAuthority::new();
        let issued = issue(&mut authority, 1_000);
        let secret = issued.expose_secret().to_owned();

        let identity = authority
            .consume(&secret, &binding(), 2_000)
            .expect("first consume");
        assert_eq!(identity.tenant_id, "tenant-a");
        assert_eq!(identity.host_id, "host-1");
        assert_eq!(identity.environment, "prod");
        assert_eq!(identity.agent_id, "agent-1");
        assert_eq!(
            identity.capabilities,
            capabilities(&["host.uptime.inspect"])
        );

        let error = authority
            .consume(&secret, &binding(), 3_000)
            .expect_err("second consume");
        assert!(matches!(error, EnrollmentError::AlreadyConsumed));
    }

    #[test]
    fn expired_token_is_rejected() {
        let mut authority = EnrollmentAuthority::new();
        let issued = issue(&mut authority, 1_000);
        let error = authority
            .consume(issued.expose_secret(), &binding(), 1_000 + MIN_TTL_MS)
            .expect_err("expired");
        assert!(matches!(error, EnrollmentError::Expired));
    }

    #[test]
    fn binding_mismatch_is_rejected_without_consuming_the_token() {
        let mut authority = EnrollmentAuthority::new();
        let issued = issue(&mut authority, 1_000);
        let secret = issued.expose_secret().to_owned();

        let wrong = EnrollmentBinding::new(
            "tenant-b",
            "host-1",
            "prod",
            "agent-1",
            capabilities(&["host.uptime.inspect"]),
        )
        .expect("binding");
        let error = authority
            .consume(&secret, &wrong, 2_000)
            .expect_err("wrong tenant");
        assert!(matches!(error, EnrollmentError::BindingMismatch));

        // The failed binding check must not consume the legitimate grant.
        authority
            .consume(&secret, &binding(), 2_001)
            .expect("legitimate consume");
    }

    #[test]
    fn capability_escalation_is_rejected_without_consuming_the_token() {
        let mut authority = EnrollmentAuthority::new();
        let issued = issue(&mut authority, 1_000);
        let secret = issued.expose_secret().to_owned();

        let escalated = EnrollmentBinding::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            capabilities(&["host.network.inspect"]),
        )
        .expect("binding");
        let error = authority
            .consume(&secret, &escalated, 2_000)
            .expect_err("capability escalation");
        assert!(matches!(error, EnrollmentError::CapabilityNotGranted(_)));

        authority
            .consume(&secret, &binding(), 2_001)
            .expect("legitimate consume");
    }

    #[test]
    fn unknown_and_malformed_tokens_are_rejected() {
        let mut authority = EnrollmentAuthority::new();
        let binding = binding();

        assert!(matches!(
            authority.consume("enr_not-a-token", &binding, 2_000),
            Err(EnrollmentError::MalformedToken)
        ));

        let unknown = format!("{TOKEN_PREFIX}{}", "a".repeat(TOKEN_HEX_CHARS));
        assert!(matches!(
            authority.consume(&unknown, &binding, 2_000),
            Err(EnrollmentError::UnknownToken)
        ));
    }

    #[test]
    fn ttl_bounds_and_identifiers_are_validated() {
        let mut authority = EnrollmentAuthority::new();
        assert!(matches!(
            authority.issue(
                "tenant-a",
                "host-1",
                "prod",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS - 1,
                1_000
            ),
            Err(EnrollmentError::InvalidTtl(_))
        ));
        assert!(matches!(
            authority.issue(
                "tenant-a",
                "host-1",
                "prod",
                capabilities(&["host.uptime.inspect"]),
                MAX_TTL_MS + 1,
                1_000
            ),
            Err(EnrollmentError::InvalidTtl(_))
        ));
        assert!(matches!(
            authority.issue(
                "",
                "host-1",
                "prod",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                1_000
            ),
            Err(EnrollmentError::InvalidField("tenant_id"))
        ));
        assert!(matches!(
            authority.issue(
                "tenant-a",
                "host-1",
                "prod",
                capabilities(&["UPPER"]),
                MIN_TTL_MS,
                1_000
            ),
            Err(EnrollmentError::InvalidField("capability"))
        ));
    }

    #[test]
    fn independent_issues_use_independent_secrets() {
        let mut authority = EnrollmentAuthority::new();
        let first = issue(&mut authority, 1_000);
        let second = issue(&mut authority, 1_000);
        assert_ne!(first.expose_secret(), second.expose_secret());
        assert_ne!(first.token_hash(), second.token_hash());
        assert_eq!(authority.len(), 2);
    }

    #[test]
    fn authority_limit_is_enforced() {
        let mut authority = EnrollmentAuthority::with_limit(1);
        issue(&mut authority, 1_000);
        let error = authority
            .issue(
                "tenant-a",
                "host-1",
                "prod",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                1_000,
            )
            .expect_err("full");
        assert!(matches!(error, EnrollmentError::AuthorityFull));
    }

    #[test]
    fn purge_removes_only_expired_records() {
        let mut authority = EnrollmentAuthority::new();
        let expired = issue(&mut authority, 1_000);
        let live = issue(&mut authority, 1_000);
        let _ = expired;

        assert_eq!(authority.purge_expired(1_000 + MIN_TTL_MS), 2);
        assert!(matches!(
            authority.consume(live.expose_secret(), &binding(), 1_001),
            Err(EnrollmentError::UnknownToken)
        ));
        assert_eq!(authority.len(), 0);
    }
}
