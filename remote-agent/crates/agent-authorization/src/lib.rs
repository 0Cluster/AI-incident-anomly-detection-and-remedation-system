//! Versioned central policy, approval binding, and Ed25519-signed execution
//! grants.
//!
//! This crate is the authorization core between the control plane and the
//! unprivileged agent. It answers one question: may this exact job run on this
//! exact host, under this exact policy and playbook, at this time?
//!
//! Properties:
//!
//! - policy evaluation is deterministic and fails closed;
//! - an approval is bound to the same tenant, host, environment, agent, job,
//!   operation, operation version, parameter hash, policy version, playbook
//!   version, expiry, and nonce as the grant;
//! - an execution grant is signed with Ed25519 and verified against a trusted
//!   public key;
//! - a verifier rejects an expired, future-dated, mismatched, tampered,
//!   wrongly-keyed, or replayed grant.
//!
//! This crate does not dispatch work, execute diagnostics, or talk to a
//! transport. It also does not implement a certificate authority, an approval
//! inbox/UI, key rotation, revocation, or a privileged helper.

use std::collections::BTreeSet;
use std::sync::Arc;

use agent_contracts::validate_id;
use agent_keycustody::KeyCustody;
use agent_protocol::OperationId;
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};

pub const AUTHORIZATION_SCHEMA_VERSION: u32 = 1;
/// Wire/domain envelope for a signed grant and its optional approval.
pub const GRANT_ENVELOPE_SCHEMA_VERSION: u32 = 1;
/// Maximum serialized envelope accepted from a transport or helper.
pub const MAX_GRANT_ENVELOPE_BYTES: usize = 64 * 1024;
pub const MAX_POLICY_RULES: usize = 4_096;
pub const MIN_GRANT_TTL_MS: u64 = 1_000;
pub const MAX_GRANT_TTL_MS: u64 = 15 * 60_000;
pub const MAX_APPROVAL_TTL_MS: u64 = 60 * 60_000;
pub const MAX_SEEN_NONCES: usize = 100_000;
pub const MAX_NONCE_CHARS: usize = 128;
pub const CLOCK_SKEW_MS: u64 = 60_000;

/// The decision a central policy makes for one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyEffect {
    Allow,
    Deny,
    RequireApproval,
    /// The request may proceed only after the caller gathers the additional
    /// evidence named by the policy's reason code. No grant is issued.
    RequireAdditionalEvidence,
}

impl PolicyEffect {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::RequireApproval => "require_approval",
            Self::RequireAdditionalEvidence => "require_additional_evidence",
        }
    }
}

/// One exact-match policy rule. There is no wildcard or pattern matching, so a
/// policy cannot accidentally authorize a family of operations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyRule {
    pub tenant_id: String,
    pub environment: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub effect: PolicyEffect,
}

impl PolicyRule {
    pub fn new(
        tenant_id: impl Into<String>,
        environment: impl Into<String>,
        operation_id: impl Into<String>,
        operation_version: u32,
        effect: PolicyEffect,
    ) -> Result<Self, AuthorizationError> {
        let rule = Self {
            tenant_id: tenant_id.into(),
            environment: environment.into(),
            operation_id: operation_id.into(),
            operation_version,
            effect,
        };
        rule.validate()?;
        Ok(rule)
    }

    fn validate(&self) -> Result<(), AuthorizationError> {
        validate_id(&self.tenant_id, "tenant_id")
            .map_err(|_| AuthorizationError::InvalidField("tenant_id"))?;
        validate_id(&self.environment, "environment")
            .map_err(|_| AuthorizationError::InvalidField("environment"))?;
        let operation = OperationId::parse(&self.operation_id)
            .ok_or_else(|| AuthorizationError::InvalidOperation(self.operation_id.clone()))?;
        if operation.spec().version != self.operation_version {
            return Err(AuthorizationError::UnsupportedOperationVersion {
                operation_id: self.operation_id.clone(),
                version: self.operation_version,
            });
        }
        Ok(())
    }

    fn matches(&self, request: &AuthorizationRequest) -> bool {
        self.tenant_id == request.tenant_id
            && self.environment == request.environment
            && self.operation_id == request.operation_id
            && self.operation_version == request.operation_version
    }
}

/// A versioned, ordered policy set. Exactly one rule may match; zero matches is
/// a denial and multiple matches is an ambiguous denial. This is intentionally
/// strict: policy precedence is not guessed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicySet {
    pub version: u32,
    pub rules: Vec<PolicyRule>,
}

impl PolicySet {
    pub fn new(version: u32, rules: Vec<PolicyRule>) -> Result<Self, AuthorizationError> {
        let policy = Self { version, rules };
        policy.validate()?;
        Ok(policy)
    }

    pub fn validate(&self) -> Result<(), AuthorizationError> {
        if self.version == 0 {
            return Err(AuthorizationError::InvalidField("policy_version"));
        }
        if self.rules.len() > MAX_POLICY_RULES {
            return Err(AuthorizationError::PolicyTooLarge(self.rules.len()));
        }
        for (index, rule) in self.rules.iter().enumerate() {
            rule.validate()?;
            for earlier in &self.rules[..index] {
                if earlier.tenant_id == rule.tenant_id
                    && earlier.environment == rule.environment
                    && earlier.operation_id == rule.operation_id
                    && earlier.operation_version == rule.operation_version
                {
                    return Err(AuthorizationError::DuplicateRule(rule.operation_id.clone()));
                }
            }
        }
        Ok(())
    }

    pub fn evaluate(
        &self,
        request: &AuthorizationRequest,
    ) -> Result<PolicyDecision, AuthorizationError> {
        request.validate()?;
        let mut matching = self.rules.iter().filter(|rule| rule.matches(request));
        let Some(rule) = matching.next() else {
            return Ok(PolicyDecision {
                policy_version: self.version,
                effect: PolicyEffect::Deny,
                reason_code: "policy_no_match",
            });
        };
        if matching.next().is_some() {
            return Ok(PolicyDecision {
                policy_version: self.version,
                effect: PolicyEffect::Deny,
                reason_code: "policy_ambiguous",
            });
        }
        let reason_code = match rule.effect {
            PolicyEffect::Allow => "policy_allow",
            PolicyEffect::Deny => "policy_deny",
            PolicyEffect::RequireApproval => "policy_require_approval",
            PolicyEffect::RequireAdditionalEvidence => "policy_require_additional_evidence",
        };
        Ok(PolicyDecision {
            policy_version: self.version,
            effect: rule.effect,
            reason_code,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PolicyDecision {
    pub policy_version: u32,
    pub effect: PolicyEffect,
    pub reason_code: &'static str,
}

/// The exact request a caller wants to authorize or verify.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationRequest {
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
    pub playbook_version: u32,
}

impl AuthorizationRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        tenant_id: impl Into<String>,
        host_id: impl Into<String>,
        environment: impl Into<String>,
        agent_id: impl Into<String>,
        job_id: impl Into<String>,
        operation_id: impl Into<String>,
        operation_version: u32,
        parameter_hash: impl Into<String>,
        playbook_version: u32,
    ) -> Result<Self, AuthorizationError> {
        let request = Self {
            tenant_id: tenant_id.into(),
            host_id: host_id.into(),
            environment: environment.into(),
            agent_id: agent_id.into(),
            job_id: job_id.into(),
            operation_id: operation_id.into(),
            operation_version,
            parameter_hash: parameter_hash.into(),
            playbook_version,
        };
        request.validate()?;
        Ok(request)
    }

    pub fn validate(&self) -> Result<(), AuthorizationError> {
        validate_id(&self.tenant_id, "tenant_id")
            .map_err(|_| AuthorizationError::InvalidField("tenant_id"))?;
        validate_id(&self.host_id, "host_id")
            .map_err(|_| AuthorizationError::InvalidField("host_id"))?;
        validate_id(&self.environment, "environment")
            .map_err(|_| AuthorizationError::InvalidField("environment"))?;
        validate_id(&self.agent_id, "agent_id")
            .map_err(|_| AuthorizationError::InvalidField("agent_id"))?;
        validate_id(&self.job_id, "job_id")
            .map_err(|_| AuthorizationError::InvalidField("job_id"))?;
        let operation = OperationId::parse(&self.operation_id)
            .ok_or_else(|| AuthorizationError::InvalidOperation(self.operation_id.clone()))?;
        if operation.spec().version != self.operation_version {
            return Err(AuthorizationError::UnsupportedOperationVersion {
                operation_id: self.operation_id.clone(),
                version: self.operation_version,
            });
        }
        validate_parameter_hash(&self.parameter_hash)?;
        if self.playbook_version == 0 {
            return Err(AuthorizationError::InvalidField("playbook_version"));
        }
        Ok(())
    }

    fn matches_grant(&self, binding: &GrantBinding) -> bool {
        self.tenant_id == binding.tenant_id
            && self.host_id == binding.host_id
            && self.environment == binding.environment
            && self.agent_id == binding.agent_id
            && self.job_id == binding.job_id
            && self.operation_id == binding.operation_id
            && self.operation_version == binding.operation_version
            && self.parameter_hash == binding.parameter_hash
            && self.playbook_version == binding.playbook_version
    }
}

/// A human or system approval bound to one exact request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approval {
    pub approval_id: String,
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
    pub policy_version: u32,
    pub playbook_version: u32,
    pub approver_id: String,
    pub issued_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub nonce: String,
}

impl Approval {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        approval_id: impl Into<String>,
        request: &AuthorizationRequest,
        policy_version: u32,
        approver_id: impl Into<String>,
        issued_at_unix_ms: u64,
        expires_at_unix_ms: u64,
        nonce: impl Into<String>,
    ) -> Result<Self, AuthorizationError> {
        let approval = Self {
            approval_id: approval_id.into(),
            tenant_id: request.tenant_id.clone(),
            host_id: request.host_id.clone(),
            environment: request.environment.clone(),
            agent_id: request.agent_id.clone(),
            job_id: request.job_id.clone(),
            operation_id: request.operation_id.clone(),
            operation_version: request.operation_version,
            parameter_hash: request.parameter_hash.clone(),
            policy_version,
            playbook_version: request.playbook_version,
            approver_id: approver_id.into(),
            issued_at_unix_ms,
            expires_at_unix_ms,
            nonce: nonce.into(),
        };
        approval.validate()?;
        Ok(approval)
    }

    pub fn validate(&self) -> Result<(), AuthorizationError> {
        validate_id(&self.approval_id, "approval_id")
            .map_err(|_| AuthorizationError::InvalidField("approval_id"))?;
        validate_id(&self.tenant_id, "tenant_id")
            .map_err(|_| AuthorizationError::InvalidField("tenant_id"))?;
        validate_id(&self.host_id, "host_id")
            .map_err(|_| AuthorizationError::InvalidField("host_id"))?;
        validate_id(&self.environment, "environment")
            .map_err(|_| AuthorizationError::InvalidField("environment"))?;
        validate_id(&self.agent_id, "agent_id")
            .map_err(|_| AuthorizationError::InvalidField("agent_id"))?;
        validate_id(&self.job_id, "job_id")
            .map_err(|_| AuthorizationError::InvalidField("job_id"))?;
        let operation = OperationId::parse(&self.operation_id)
            .ok_or_else(|| AuthorizationError::InvalidOperation(self.operation_id.clone()))?;
        if operation.spec().version != self.operation_version {
            return Err(AuthorizationError::UnsupportedOperationVersion {
                operation_id: self.operation_id.clone(),
                version: self.operation_version,
            });
        }
        validate_parameter_hash(&self.parameter_hash)?;
        if self.policy_version == 0 {
            return Err(AuthorizationError::InvalidField("policy_version"));
        }
        if self.playbook_version == 0 {
            return Err(AuthorizationError::InvalidField("playbook_version"));
        }
        validate_id(&self.approver_id, "approver_id")
            .map_err(|_| AuthorizationError::InvalidField("approver_id"))?;
        validate_nonce(&self.nonce)?;
        if self.issued_at_unix_ms == 0 {
            return Err(AuthorizationError::InvalidField("issued_at_unix_ms"));
        }
        if self.expires_at_unix_ms <= self.issued_at_unix_ms {
            return Err(AuthorizationError::InvalidField("expires_at_unix_ms"));
        }
        if self.expires_at_unix_ms - self.issued_at_unix_ms > MAX_APPROVAL_TTL_MS {
            return Err(AuthorizationError::InvalidField("expires_at_unix_ms"));
        }
        Ok(())
    }

    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_unix_ms
    }

    fn matches_request(&self, request: &AuthorizationRequest, policy_version: u32) -> bool {
        self.tenant_id == request.tenant_id
            && self.host_id == request.host_id
            && self.environment == request.environment
            && self.agent_id == request.agent_id
            && self.job_id == request.job_id
            && self.operation_id == request.operation_id
            && self.operation_version == request.operation_version
            && self.parameter_hash == request.parameter_hash
            && self.policy_version == policy_version
            && self.playbook_version == request.playbook_version
    }
}

/// Structured decision record carried inside a grant.
///
/// It is not a claim about model or operator intent: it records which policy
/// decision produced the grant, the restrictions that must hold, and the exact
/// validity window. All fields are bounded and signed as part of the grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionContract {
    pub decision_id: String,
    pub restrictions: Vec<String>,
    pub window_start_unix_ms: u64,
    pub window_end_unix_ms: u64,
}

impl DecisionContract {
    pub const MAX_RESTRICTIONS: usize = 8;
    pub const MAX_RESTRICTION_CHARS: usize = 96;

    pub fn validate(&self) -> Result<(), AuthorizationError> {
        decode_hex(&self.decision_id, 32)
            .map_err(|_| AuthorizationError::InvalidField("decision_id"))?;
        if self.restrictions.is_empty()
            || self.restrictions.len() > Self::MAX_RESTRICTIONS
            || self.restrictions.iter().any(|item| {
                item.is_empty()
                    || item.len() > Self::MAX_RESTRICTION_CHARS
                    || item.chars().any(char::is_control)
            })
        {
            return Err(AuthorizationError::InvalidField("restrictions"));
        }
        if self.window_start_unix_ms == 0
            || self.window_end_unix_ms <= self.window_start_unix_ms
            || self.window_end_unix_ms - self.window_start_unix_ms > MAX_GRANT_TTL_MS
        {
            return Err(AuthorizationError::InvalidField("decision_window"));
        }
        Ok(())
    }
}

/// The immutable, signed contents of a grant. Field order is stable and is the
/// exact byte sequence that is signed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantBinding {
    pub schema_version: u32,
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
    pub policy_version: u32,
    pub playbook_version: u32,
    pub approval_id: Option<String>,
    pub approval_nonce: Option<String>,
    pub issued_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub nonce: String,
    /// Opaque identifier of this grant, derived from the signed decision and nonce.
    #[serde(default)]
    pub grant_id: String,
    /// Exact resource the grant authorizes; no wildcards.
    #[serde(default)]
    pub resource_scope: String,
    /// Deterministic hash of the playbook identity bound to this grant.
    #[serde(default)]
    pub playbook_hash: String,
    /// Structured decision that produced the grant.
    #[serde(default)]
    pub decision: Option<DecisionContract>,
}

impl GrantBinding {
    pub fn validate(&self) -> Result<(), AuthorizationError> {
        if self.schema_version != AUTHORIZATION_SCHEMA_VERSION {
            return Err(AuthorizationError::SchemaUnsupported(self.schema_version));
        }
        validate_id(&self.tenant_id, "tenant_id")
            .map_err(|_| AuthorizationError::InvalidField("tenant_id"))?;
        validate_id(&self.host_id, "host_id")
            .map_err(|_| AuthorizationError::InvalidField("host_id"))?;
        validate_id(&self.environment, "environment")
            .map_err(|_| AuthorizationError::InvalidField("environment"))?;
        validate_id(&self.agent_id, "agent_id")
            .map_err(|_| AuthorizationError::InvalidField("agent_id"))?;
        validate_id(&self.job_id, "job_id")
            .map_err(|_| AuthorizationError::InvalidField("job_id"))?;
        let operation = OperationId::parse(&self.operation_id)
            .ok_or_else(|| AuthorizationError::InvalidOperation(self.operation_id.clone()))?;
        if operation.spec().version != self.operation_version {
            return Err(AuthorizationError::UnsupportedOperationVersion {
                operation_id: self.operation_id.clone(),
                version: self.operation_version,
            });
        }
        validate_parameter_hash(&self.parameter_hash)?;
        if self.policy_version == 0 {
            return Err(AuthorizationError::InvalidField("policy_version"));
        }
        if self.playbook_version == 0 {
            return Err(AuthorizationError::InvalidField("playbook_version"));
        }
        match (&self.approval_id, &self.approval_nonce) {
            (Some(id), Some(nonce)) => {
                validate_id(id, "approval_id")
                    .map_err(|_| AuthorizationError::InvalidField("approval_id"))?;
                validate_nonce(nonce)?;
            }
            (None, None) => {}
            _ => return Err(AuthorizationError::InvalidField("approval_binding")),
        }
        validate_nonce(&self.nonce)?;
        decode_hex(&self.grant_id, 32).map_err(|_| AuthorizationError::InvalidField("grant_id"))?;
        if self.resource_scope.is_empty()
            || self.resource_scope.len() > 512
            || self.resource_scope.chars().any(char::is_control)
        {
            return Err(AuthorizationError::InvalidField("resource_scope"));
        }
        let expected_scope = format!(
            "tenant:{}/host:{}/agent:{}/job:{}",
            self.tenant_id, self.host_id, self.agent_id, self.job_id
        );
        if self.resource_scope != expected_scope {
            return Err(AuthorizationError::InvalidField("resource_scope"));
        }
        decode_hex(&self.playbook_hash, 32)
            .map_err(|_| AuthorizationError::InvalidField("playbook_hash"))?;
        let decision = self
            .decision
            .as_ref()
            .ok_or(AuthorizationError::InvalidField("decision"))?;
        decision.validate()?;
        if decision.window_start_unix_ms != self.issued_at_unix_ms
            || decision.window_end_unix_ms != self.expires_at_unix_ms
        {
            return Err(AuthorizationError::InvalidField("decision_window"));
        }
        if self.issued_at_unix_ms == 0 {
            return Err(AuthorizationError::InvalidField("issued_at_unix_ms"));
        }
        if self.expires_at_unix_ms <= self.issued_at_unix_ms {
            return Err(AuthorizationError::InvalidField("expires_at_unix_ms"));
        }
        if self.expires_at_unix_ms - self.issued_at_unix_ms > MAX_GRANT_TTL_MS {
            return Err(AuthorizationError::InvalidField("expires_at_unix_ms"));
        }
        Ok(())
    }

    pub fn canonical_bytes(&self) -> Result<Vec<u8>, AuthorizationError> {
        Ok(serde_json::to_vec(self)?)
    }

    fn matches_request(&self, request: &AuthorizationRequest) -> bool {
        request.matches_grant(self)
    }
}

/// An Ed25519-signed authorization to execute one exact job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionGrant {
    pub schema_version: u32,
    pub binding: GrantBinding,
    pub key_id: String,
    pub signature_hex: String,
}

impl ExecutionGrant {
    pub fn validate_shape(&self) -> Result<(), AuthorizationError> {
        if self.schema_version != AUTHORIZATION_SCHEMA_VERSION {
            return Err(AuthorizationError::SchemaUnsupported(self.schema_version));
        }
        self.binding.validate()?;
        validate_id(&self.key_id, "key_id")
            .map_err(|_| AuthorizationError::InvalidField("key_id"))?;
        decode_hex(&self.signature_hex, 64)?;
        Ok(())
    }
}

/// The control-plane signer. Keep the seed out of logs and out of the control
/// store.
/// A grant plus the optional approval that the grant binds. The envelope is
/// what a control plane sends to an agent or helper; the agent builds the
/// [`AuthorizationRequest`] from its own session identity and the assignment,
/// then verifies the grant against it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantEnvelope {
    pub schema_version: u32,
    pub grant: ExecutionGrant,
    pub approval: Option<Approval>,
}

impl GrantEnvelope {
    pub fn new(
        grant: ExecutionGrant,
        approval: Option<Approval>,
    ) -> Result<Self, AuthorizationError> {
        let envelope = Self {
            schema_version: GRANT_ENVELOPE_SCHEMA_VERSION,
            grant,
            approval,
        };
        envelope.validate()?;
        Ok(envelope)
    }

    pub fn validate(&self) -> Result<(), AuthorizationError> {
        if self.schema_version != GRANT_ENVELOPE_SCHEMA_VERSION {
            return Err(AuthorizationError::SchemaUnsupported(self.schema_version));
        }
        self.grant.validate_shape()?;
        match (
            &self.grant.binding.approval_id,
            &self.grant.binding.approval_nonce,
            &self.approval,
        ) {
            (Some(bound_id), Some(nonce), Some(approval)) => {
                approval.validate()?;
                if approval.approval_id != *bound_id || approval.nonce != *nonce {
                    return Err(AuthorizationError::ApprovalMismatch);
                }
            }
            (None, None, None) => {}
            (Some(_), Some(_), None) | (None, None, Some(_)) => {
                return Err(AuthorizationError::ApprovalMismatch);
            }
            _ => return Err(AuthorizationError::ApprovalMismatch),
        }
        Ok(())
    }

    /// Serialize with a hard size bound. The caller should pass the returned
    /// bytes over the wire, not a larger ad-hoc JSON blob.
    pub fn to_json(&self) -> Result<Vec<u8>, AuthorizationError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)?;
        if bytes.len() > MAX_GRANT_ENVELOPE_BYTES {
            return Err(AuthorizationError::EnvelopeTooLarge(bytes.len()));
        }
        Ok(bytes)
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self, AuthorizationError> {
        if bytes.len() > MAX_GRANT_ENVELOPE_BYTES {
            return Err(AuthorizationError::EnvelopeTooLarge(bytes.len()));
        }
        let envelope: Self = serde_json::from_slice(bytes)?;
        envelope.validate()?;
        Ok(envelope)
    }
}

enum IssuerBackend {
    Local(Ed25519KeyPair),
    Custody(Arc<dyn KeyCustody>),
}

impl std::fmt::Debug for IssuerBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Local(_) => formatter.write_str("Local(..)"),
            Self::Custody(_) => formatter.write_str("Custody(..)"),
        }
    }
}

pub struct GrantIssuer {
    backend: IssuerBackend,
    key_id: String,
    public_key_hex: String,
}

impl std::fmt::Debug for GrantIssuer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GrantIssuer")
            .field("key_id", &self.key_id)
            .finish_non_exhaustive()
    }
}

impl GrantIssuer {
    pub fn from_seed(
        key_id: impl Into<String>,
        seed: [u8; 32],
    ) -> Result<Self, AuthorizationError> {
        let key_id = key_id.into();
        validate_id(&key_id, "key_id").map_err(|_| AuthorizationError::InvalidField("key_id"))?;
        let key_pair = Ed25519KeyPair::from_seed_unchecked(&seed)
            .map_err(|_| AuthorizationError::InvalidField("signing_seed"))?;
        let public_key_hex = encode_hex(key_pair.public_key().as_ref());
        Ok(Self {
            backend: IssuerBackend::Local(key_pair),
            key_id,
            public_key_hex,
        })
    }

    pub fn generate(key_id: impl Into<String>) -> Result<Self, AuthorizationError> {
        let mut seed = [0u8; 32];
        SystemRandom::new()
            .fill(&mut seed)
            .map_err(|_| AuthorizationError::Randomness)?;
        Self::from_seed(key_id, seed)
    }

    /// Build an issuer whose signing key never enters this process. The
    /// custody provider signs detached Ed25519 payloads.
    pub fn from_custody(
        key_id: impl Into<String>,
        custody: Arc<dyn KeyCustody>,
    ) -> Result<Self, AuthorizationError> {
        let key_id = key_id.into();
        validate_id(&key_id, "key_id").map_err(|_| AuthorizationError::InvalidField("key_id"))?;
        let public_key = custody
            .public_key(&key_id, None)
            .map_err(|error| AuthorizationError::KeyCustody(error.to_string()))?;
        if public_key.revoked {
            return Err(AuthorizationError::KeyCustody("key is revoked".to_owned()));
        }
        Ok(Self {
            backend: IssuerBackend::Custody(custody),
            key_id,
            public_key_hex: encode_hex(&public_key.bytes),
        })
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    pub fn public_key_hex(&self) -> String {
        self.public_key_hex.clone()
    }

    /// Re-read the public key after an out-of-band rotation. The caller should
    /// republish the returned value to verifiers.
    pub fn refresh_public_key(&mut self) -> Result<(), AuthorizationError> {
        if let IssuerBackend::Custody(custody) = &self.backend {
            let public_key = custody
                .public_key(&self.key_id, None)
                .map_err(|error| AuthorizationError::KeyCustody(error.to_string()))?;
            self.public_key_hex = encode_hex(&public_key.bytes);
        }
        Ok(())
    }

    pub fn issue(&self, binding: GrantBinding) -> Result<ExecutionGrant, AuthorizationError> {
        binding.validate()?;
        let canonical = binding.canonical_bytes()?;
        let signature_hex = match &self.backend {
            IssuerBackend::Local(key_pair) => encode_hex(key_pair.sign(&canonical).as_ref()),
            IssuerBackend::Custody(custody) => {
                let signature = custody
                    .sign(&self.key_id, &canonical)
                    .map_err(|error| AuthorizationError::KeyCustody(error.to_string()))?;
                let bytes = signature
                    .bytes()
                    .map_err(|error| AuthorizationError::KeyCustody(error.to_string()))?;
                encode_hex(&bytes)
            }
        };
        Ok(ExecutionGrant {
            schema_version: AUTHORIZATION_SCHEMA_VERSION,
            binding,
            key_id: self.key_id.clone(),
            signature_hex,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustedKey {
    pub key_id: String,
    pub public_key_hex: String,
}

impl TrustedKey {
    pub fn new(
        key_id: impl Into<String>,
        public_key_hex: impl Into<String>,
    ) -> Result<Self, AuthorizationError> {
        let key = Self {
            key_id: key_id.into(),
            public_key_hex: public_key_hex.into(),
        };
        validate_id(&key.key_id, "key_id")
            .map_err(|_| AuthorizationError::InvalidField("key_id"))?;
        decode_hex(&key.public_key_hex, 32)?;
        Ok(key)
    }
}

/// Local verifier used by an agent before execution. It trusts exactly one
/// public key and rejects a grant nonce the second time it sees it.
pub struct GrantVerifier {
    trusted: TrustedKey,
    seen_nonces: BTreeSet<String>,
    max_seen_nonces: usize,
    clock_skew_ms: u64,
}

impl GrantVerifier {
    pub fn new(trusted: TrustedKey) -> Self {
        Self {
            trusted,
            seen_nonces: BTreeSet::new(),
            max_seen_nonces: MAX_SEEN_NONCES,
            clock_skew_ms: CLOCK_SKEW_MS,
        }
    }

    pub fn with_limits(mut self, max_seen_nonces: usize, clock_skew_ms: u64) -> Self {
        self.max_seen_nonces = max_seen_nonces.max(1);
        self.clock_skew_ms = clock_skew_ms;
        self
    }

    pub fn trusted_key(&self) -> &TrustedKey {
        &self.trusted
    }

    pub fn verify(
        &mut self,
        grant: &ExecutionGrant,
        request: &AuthorizationRequest,
        approval: Option<&Approval>,
        now_ms: u64,
    ) -> Result<VerifiedGrant, AuthorizationError> {
        grant.validate_shape()?;
        if grant.key_id != self.trusted.key_id {
            return Err(AuthorizationError::UntrustedKey(grant.key_id.clone()));
        }
        if !grant.binding.matches_request(request) {
            return Err(AuthorizationError::RequestMismatch);
        }
        if now_ms
            < grant
                .binding
                .issued_at_unix_ms
                .saturating_sub(self.clock_skew_ms)
        {
            return Err(AuthorizationError::NotYetValid);
        }
        if now_ms >= grant.binding.expires_at_unix_ms {
            return Err(AuthorizationError::GrantExpired);
        }

        let public_key = decode_hex(&self.trusted.public_key_hex, 32)?;
        let signature = decode_hex(&grant.signature_hex, 64)?;
        UnparsedPublicKey::new(&ED25519, public_key)
            .verify(&grant.binding.canonical_bytes()?, &signature)
            .map_err(|_| AuthorizationError::BadSignature)?;

        match (
            &grant.binding.approval_id,
            &grant.binding.approval_nonce,
            approval,
        ) {
            (Some(bound_id), Some(bound_nonce), Some(approval)) => {
                approval.validate()?;
                if approval.approval_id != *bound_id || approval.nonce != *bound_nonce {
                    return Err(AuthorizationError::ApprovalMismatch);
                }
                if !approval.matches_request(request, grant.binding.policy_version) {
                    return Err(AuthorizationError::ApprovalMismatch);
                }
                if approval.is_expired(now_ms) {
                    return Err(AuthorizationError::ApprovalExpired);
                }
                if now_ms
                    < approval
                        .issued_at_unix_ms
                        .saturating_sub(self.clock_skew_ms)
                {
                    return Err(AuthorizationError::ApprovalNotYetValid);
                }
            }
            (Some(_), Some(_), None) => return Err(AuthorizationError::ApprovalRequired),
            (None, None, Some(_)) => return Err(AuthorizationError::UnexpectedApproval),
            (None, None, None) => {}
            _ => return Err(AuthorizationError::InvalidField("approval_binding")),
        }

        if self.seen_nonces.contains(&grant.binding.nonce) {
            return Err(AuthorizationError::ReplayedGrant);
        }
        if self.seen_nonces.len() >= self.max_seen_nonces {
            return Err(AuthorizationError::ReplayCacheFull);
        }
        self.seen_nonces.insert(grant.binding.nonce.clone());

        Ok(VerifiedGrant {
            binding: grant.binding.clone(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedGrant {
    pub binding: GrantBinding,
}

/// Policy plus issuer. This is the control-plane facade: evaluate, then issue.
pub struct Authorizer {
    policy: PolicySet,
    issuer: GrantIssuer,
    max_ttl_ms: u64,
}

impl Authorizer {
    pub fn new(policy: PolicySet, issuer: GrantIssuer) -> Self {
        Self {
            policy,
            issuer,
            max_ttl_ms: MAX_GRANT_TTL_MS,
        }
    }

    pub fn with_max_ttl(mut self, max_ttl_ms: u64) -> Self {
        self.max_ttl_ms = max_ttl_ms.clamp(MIN_GRANT_TTL_MS, MAX_GRANT_TTL_MS);
        self
    }

    pub fn policy_version(&self) -> u32 {
        self.policy.version
    }

    pub fn evaluate(
        &self,
        request: &AuthorizationRequest,
    ) -> Result<PolicyDecision, AuthorizationError> {
        self.policy.evaluate(request)
    }

    /// Evaluate policy and issue a signed grant for exactly this request.
    ///
    /// An approval is required when the matching rule says so; an unexpected
    /// approval is rejected so a caller cannot silently attach an unrelated one.
    pub fn authorize(
        &self,
        request: &AuthorizationRequest,
        approval: Option<&Approval>,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<ExecutionGrant, AuthorizationError> {
        request.validate()?;
        if now_ms == 0 {
            return Err(AuthorizationError::InvalidField("issued_at_unix_ms"));
        }
        if !(MIN_GRANT_TTL_MS..=self.max_ttl_ms).contains(&ttl_ms) {
            return Err(AuthorizationError::InvalidField("ttl_ms"));
        }
        let decision = self.policy.evaluate(request)?;
        match decision.effect {
            PolicyEffect::Deny => {
                return Err(AuthorizationError::PolicyDenied(decision.reason_code));
            }
            PolicyEffect::Allow => {
                if approval.is_some() {
                    return Err(AuthorizationError::UnexpectedApproval);
                }
            }
            PolicyEffect::RequireAdditionalEvidence => {
                return Err(AuthorizationError::AdditionalEvidenceRequired(
                    decision.reason_code.to_owned(),
                ));
            }
            PolicyEffect::RequireApproval => {
                let approval = approval.ok_or(AuthorizationError::ApprovalRequired)?;
                approval.validate()?;
                if !approval.matches_request(request, self.policy.version) {
                    return Err(AuthorizationError::ApprovalMismatch);
                }
                if approval.is_expired(now_ms) {
                    return Err(AuthorizationError::ApprovalExpired);
                }
            }
        }

        let expires_at_unix_ms = now_ms
            .checked_add(ttl_ms)
            .ok_or(AuthorizationError::InvalidField("expires_at_unix_ms"))?;
        let decision_id = digest_hex(&serde_json::json!([
            self.policy.version,
            decision.effect.as_str(),
            decision.reason_code,
            &request.job_id,
            &request.operation_id,
            request.operation_version,
            request.playbook_version,
            now_ms,
        ]));
        let resource_scope = format!(
            "tenant:{}/host:{}/agent:{}/job:{}",
            request.tenant_id, request.host_id, request.agent_id, request.job_id
        );
        let playbook_hash = digest_hex(&serde_json::json!([
            &request.operation_id,
            request.operation_version,
            request.playbook_version,
            &request.parameter_hash,
        ]));
        let decision = DecisionContract {
            decision_id: decision_id.clone(),
            restrictions: vec![
                "single_job".to_owned(),
                "tenant_scoped".to_owned(),
                "playbook_bound".to_owned(),
                "no_escalation".to_owned(),
            ],
            window_start_unix_ms: now_ms,
            window_end_unix_ms: expires_at_unix_ms,
        };
        let nonce = random_nonce()?;
        let grant_id = digest_hex(&serde_json::json!([&decision_id, &nonce, &request.job_id,]));
        let binding = GrantBinding {
            schema_version: AUTHORIZATION_SCHEMA_VERSION,
            tenant_id: request.tenant_id.clone(),
            host_id: request.host_id.clone(),
            environment: request.environment.clone(),
            agent_id: request.agent_id.clone(),
            job_id: request.job_id.clone(),
            operation_id: request.operation_id.clone(),
            operation_version: request.operation_version,
            parameter_hash: request.parameter_hash.clone(),
            policy_version: self.policy.version,
            playbook_version: request.playbook_version,
            approval_id: approval.map(|value| value.approval_id.clone()),
            approval_nonce: approval.map(|value| value.nonce.clone()),
            issued_at_unix_ms: now_ms,
            expires_at_unix_ms,
            nonce,
            grant_id,
            resource_scope,
            playbook_hash,
            decision: Some(decision),
        };
        self.issuer.issue(binding)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AuthorizationError {
    #[error("invalid authorization field: {0}")]
    InvalidField(&'static str),
    #[error("operation `{0}` is not registered")]
    InvalidOperation(String),
    #[error("operation `{operation_id}` has no version {version}")]
    UnsupportedOperationVersion { operation_id: String, version: u32 },
    #[error("unsupported authorization schema version {0}")]
    SchemaUnsupported(u32),
    #[error("policy has {0} rules, above the supported bound")]
    PolicyTooLarge(usize),
    #[error("policy contains a duplicate exact-match rule for `{0}`")]
    DuplicateRule(String),
    #[error("policy denied the request: {0}")]
    PolicyDenied(&'static str),
    #[error("policy requires an approval")]
    ApprovalRequired,
    #[error("policy requires additional evidence: {0}")]
    AdditionalEvidenceRequired(String),
    #[error("an approval was supplied but the policy or grant did not bind one")]
    UnexpectedApproval,
    #[error("approval does not match the request or grant")]
    ApprovalMismatch,
    #[error("approval has expired")]
    ApprovalExpired,
    #[error("approval is not valid yet")]
    ApprovalNotYetValid,
    #[error("grant has expired")]
    GrantExpired,
    #[error("grant is not valid yet")]
    NotYetValid,
    #[error("grant signature is invalid")]
    BadSignature,
    #[error("grant was signed by untrusted key `{0}`")]
    UntrustedKey(String),
    #[error("grant binding does not match the request")]
    RequestMismatch,
    #[error("grant nonce was already used")]
    ReplayedGrant,
    #[error("grant nonce replay cache is full")]
    ReplayCacheFull,
    #[error("secure randomness is unavailable")]
    Randomness,
    #[error("authorization serialization failed: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("authorization envelope is {0} bytes, above the supported bound")]
    EnvelopeTooLarge(usize),
    #[error("key custody failed: {0}")]
    KeyCustody(String),
}

impl AuthorizationError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidField(_) => "authorization_invalid_field",
            Self::InvalidOperation(_) => "authorization_invalid_operation",
            Self::UnsupportedOperationVersion { .. } => "authorization_unsupported_version",
            Self::SchemaUnsupported(_) => "authorization_schema_unsupported",
            Self::PolicyTooLarge(_) => "authorization_policy_too_large",
            Self::DuplicateRule(_) => "authorization_policy_duplicate_rule",
            Self::PolicyDenied(_) => "authorization_policy_denied",
            Self::ApprovalRequired => "authorization_approval_required",
            Self::AdditionalEvidenceRequired(_) => "authorization_additional_evidence_required",
            Self::UnexpectedApproval => "authorization_unexpected_approval",
            Self::ApprovalMismatch => "authorization_approval_mismatch",
            Self::ApprovalExpired => "authorization_approval_expired",
            Self::ApprovalNotYetValid => "authorization_approval_not_yet_valid",
            Self::GrantExpired => "authorization_grant_expired",
            Self::NotYetValid => "authorization_not_yet_valid",
            Self::BadSignature => "authorization_bad_signature",
            Self::UntrustedKey(_) => "authorization_untrusted_key",
            Self::RequestMismatch => "authorization_request_mismatch",
            Self::ReplayedGrant => "authorization_replayed_grant",
            Self::ReplayCacheFull => "authorization_replay_cache_full",
            Self::Randomness => "authorization_randomness_unavailable",
            Self::Serialization(_) => "authorization_serialization_error",
            Self::EnvelopeTooLarge(_) => "authorization_envelope_too_large",
            Self::KeyCustody(_) => "authorization_key_custody_error",
        }
    }
}

fn validate_parameter_hash(value: &str) -> Result<(), AuthorizationError> {
    if is_lower_hex(value, 64) {
        Ok(())
    } else {
        Err(AuthorizationError::InvalidField("parameter_hash"))
    }
}

fn validate_nonce(value: &str) -> Result<(), AuthorizationError> {
    if value.trim().is_empty()
        || value.chars().count() > MAX_NONCE_CHARS
        || value.chars().any(char::is_control)
    {
        return Err(AuthorizationError::InvalidField("nonce"));
    }
    Ok(())
}

fn is_lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn decode_hex(value: &str, expected_bytes: usize) -> Result<Vec<u8>, AuthorizationError> {
    if value.len() != expected_bytes * 2 || !is_lower_hex(value, expected_bytes * 2) {
        return Err(AuthorizationError::InvalidField("hex"));
    }
    let mut output = Vec::with_capacity(expected_bytes);
    for index in (0..value.len()).step_by(2) {
        let byte = u8::from_str_radix(&value[index..index + 2], 16)
            .map_err(|_| AuthorizationError::InvalidField("hex"))?;
        output.push(byte);
    }
    Ok(output)
}

fn digest_hex(value: &serde_json::Value) -> String {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    use sha2::Digest as _;
    let digest = sha2::Sha256::digest(&bytes);
    let mut output = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn random_nonce() -> Result<String, AuthorizationError> {
    let mut bytes = [0u8; 16];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| AuthorizationError::Randomness)?;
    Ok(encode_hex(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_700_000_000_000;
    const HASH: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
    const SEED: [u8; 32] = [7u8; 32];

    fn request() -> AuthorizationRequest {
        AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "host.uptime.inspect",
            1,
            HASH,
            3,
        )
        .expect("request")
    }

    fn policy(effect: PolicyEffect) -> PolicySet {
        PolicySet::new(
            1,
            vec![
                PolicyRule::new("tenant-a", "prod", "host.uptime.inspect", 1, effect)
                    .expect("rule"),
            ],
        )
        .expect("policy")
    }

    fn issuer() -> GrantIssuer {
        GrantIssuer::from_seed("key-1", SEED).expect("issuer")
    }

    fn trusted(issuer: &GrantIssuer) -> TrustedKey {
        TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted key")
    }

    fn approval(request: &AuthorizationRequest, policy_version: u32) -> Approval {
        Approval::new(
            "approval-1",
            request,
            policy_version,
            "alice",
            NOW,
            NOW + 120_000,
            "approval-nonce-1",
        )
        .expect("approval")
    }

    #[test]
    fn policy_matches_exactly_and_defaults_to_deny() {
        let request = request();
        let allow = policy(PolicyEffect::Allow);
        let decision = allow.evaluate(&request).expect("evaluate");
        assert_eq!(decision.effect, PolicyEffect::Allow);
        assert_eq!(decision.policy_version, 1);

        let empty = PolicySet::new(1, Vec::new()).expect("empty policy");
        let decision = empty.evaluate(&request).expect("evaluate");
        assert_eq!(decision.effect, PolicyEffect::Deny);
        assert_eq!(decision.reason_code, "policy_no_match");

        let other_tenant = AuthorizationRequest::new(
            "tenant-b",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "host.uptime.inspect",
            1,
            HASH,
            3,
        )
        .expect("other tenant");
        let decision = allow.evaluate(&other_tenant).expect("evaluate");
        assert_eq!(decision.effect, PolicyEffect::Deny);
    }

    #[test]
    fn duplicate_exact_match_rules_are_rejected() {
        let rule = PolicyRule::new(
            "tenant-a",
            "prod",
            "host.uptime.inspect",
            1,
            PolicyEffect::Allow,
        )
        .expect("rule");
        let error = PolicySet::new(1, vec![rule.clone(), rule]).expect_err("duplicate");
        assert!(matches!(error, AuthorizationError::DuplicateRule(_)));
    }

    #[test]
    fn request_validation_rejects_unknown_or_mismatched_operations() {
        let error = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "shell.exec",
            1,
            HASH,
            3,
        )
        .expect_err("unknown operation");
        assert!(matches!(error, AuthorizationError::InvalidOperation(_)));

        let error = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "host.uptime.inspect",
            2,
            HASH,
            3,
        )
        .expect_err("bad version");
        assert!(matches!(
            error,
            AuthorizationError::UnsupportedOperationVersion { .. }
        ));

        let error = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "host.uptime.inspect",
            1,
            "not-a-hash",
            3,
        )
        .expect_err("bad hash");
        assert!(matches!(
            error,
            AuthorizationError::InvalidField("parameter_hash")
        ));
    }

    #[test]
    fn allow_policy_issues_a_signed_grant_that_verifies() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("authorize");
        assert_eq!(grant.schema_version, AUTHORIZATION_SCHEMA_VERSION);
        assert_eq!(grant.binding.policy_version, 1);
        assert_eq!(grant.binding.playbook_version, 3);
        assert_eq!(grant.binding.approval_id, None);
        assert_eq!(grant.signature_hex.len(), 128);

        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        let verified = verifier
            .verify(&grant, &request, None, NOW + 1_000)
            .expect("verify");
        assert_eq!(verified.binding.job_id, "job-1");
    }

    #[test]
    fn custody_backed_issuer_signs_a_grant_that_verifies() {
        let custody = Arc::new(agent_keycustody::MemoryKeyCustody::new());
        custody.generate("key-1").expect("generate");
        let issuer = GrantIssuer::from_custody("key-1", custody.clone()).expect("issuer");
        let trusted = TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted");
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let request = request();
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("authorize");
        let mut verifier = GrantVerifier::new(trusted);
        verifier
            .verify(&grant, &request, None, NOW + 1_000)
            .expect("verify");

        custody.revoke("key-1", None).expect("revoke");
        assert!(matches!(
            authorizer.authorize(&request, None, NOW + 2_000, 60_000),
            Err(AuthorizationError::KeyCustody(_))
        ));
    }

    #[test]
    fn deny_policy_issues_nothing() {
        let request = request();
        let authorizer = Authorizer::new(policy(PolicyEffect::Deny), issuer());
        let error = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect_err("denied");
        assert!(matches!(error, AuthorizationError::PolicyDenied(_)));
        assert_eq!(error.code(), "authorization_policy_denied");
    }

    #[test]
    fn tampered_binding_fails_signature_verification() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let mut grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("authorize");
        grant.binding.policy_version = 99;
        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        let error = verifier
            .verify(&grant, &request, None, NOW + 1_000)
            .expect_err("tampered");
        assert!(matches!(error, AuthorizationError::BadSignature));
    }

    #[test]
    fn wrong_key_id_or_public_key_is_rejected() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("authorize");

        let other_key = TrustedKey::new("key-2", "a".repeat(64)).expect("key");
        let mut verifier = GrantVerifier::new(other_key);
        let error = verifier
            .verify(&grant, &request, None, NOW + 1_000)
            .expect_err("wrong key id");
        assert!(matches!(error, AuthorizationError::UntrustedKey(_)));

        let wrong_material = TrustedKey::new("key-1", "0".repeat(64)).expect("key");
        let mut verifier = GrantVerifier::new(wrong_material);
        let error = verifier
            .verify(&grant, &request, None, NOW + 1_000)
            .expect_err("wrong key material");
        assert!(matches!(error, AuthorizationError::BadSignature));
    }

    #[test]
    fn expired_future_and_mismatched_grants_are_rejected() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let grant = authorizer
            .authorize(&request, None, NOW, 1_000)
            .expect("authorize");

        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        let error = verifier
            .verify(&grant, &request, None, NOW + 5_000)
            .expect_err("expired");
        assert!(matches!(error, AuthorizationError::GrantExpired));

        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        let error = verifier
            .verify(&grant, &request, None, NOW.saturating_sub(120_000))
            .expect_err("future");
        assert!(matches!(error, AuthorizationError::NotYetValid));

        let other = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-2",
            "host.uptime.inspect",
            1,
            HASH,
            3,
        )
        .expect("other request");
        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        let error = verifier
            .verify(&grant, &other, None, NOW + 500)
            .expect_err("mismatch");
        assert!(matches!(error, AuthorizationError::RequestMismatch));
    }

    #[test]
    fn grant_nonce_cannot_be_replayed() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("authorize");
        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        verifier
            .verify(&grant, &request, None, NOW + 1_000)
            .expect("first");
        let error = verifier
            .verify(&grant, &request, None, NOW + 2_000)
            .expect_err("replay");
        assert!(matches!(error, AuthorizationError::ReplayedGrant));
    }

    #[test]
    fn serialized_grant_roundtrips_and_still_verifies() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("authorize");
        let json = serde_json::to_string(&grant).expect("serialize");
        let restored: ExecutionGrant = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(grant, restored);
        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        verifier
            .verify(&restored, &request, None, NOW + 1_000)
            .expect("verify restored");
    }

    #[test]
    fn grants_carry_a_structured_decision_scope_and_playbook_hash() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("authorize");
        let binding = &grant.binding;
        assert_eq!(binding.grant_id.len(), 64);
        assert_eq!(binding.playbook_hash.len(), 64);
        assert_eq!(
            binding.resource_scope,
            "tenant:tenant-a/host:host-1/agent:agent-1/job:job-1"
        );
        let decision = binding.decision.as_ref().expect("decision");
        assert_eq!(decision.decision_id.len(), 64);
        assert_eq!(
            decision.restrictions,
            vec![
                "single_job",
                "tenant_scoped",
                "playbook_bound",
                "no_escalation"
            ]
        );
        assert_eq!(decision.window_start_unix_ms, binding.issued_at_unix_ms);
        assert_eq!(decision.window_end_unix_ms, binding.expires_at_unix_ms);

        // The scope is not a wildcard and cannot be widened without breaking
        // the signed binding.
        let mut tampered = grant.clone();
        tampered.binding.resource_scope = "tenant:*/host:*/agent:*/job:*".to_owned();
        assert_eq!(
            tampered.binding.validate().unwrap_err().code(),
            "authorization_invalid_field"
        );
        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        assert!(verifier.verify(&tampered, &request, None, NOW + 1).is_err());

        // Legacy JSON without the new fields parses but fails closed.
        let json = serde_json::to_value(&grant).expect("json");
        let mut legacy = json;
        legacy["binding"]
            .as_object_mut()
            .expect("object")
            .remove("grant_id");
        legacy["binding"]
            .as_object_mut()
            .expect("object")
            .remove("decision");
        let legacy: ExecutionGrant = serde_json::from_value(legacy).expect("legacy json");
        assert!(legacy.binding.validate().is_err());
    }

    #[test]
    fn approval_policy_requires_a_valid_bound_approval() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::RequireApproval), issuer);

        let error = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect_err("approval required");
        assert!(matches!(error, AuthorizationError::ApprovalRequired));

        let approval = approval(&request, 1);
        let grant = authorizer
            .authorize(&request, Some(&approval), NOW, 60_000)
            .expect("authorized");
        assert_eq!(grant.binding.approval_id.as_deref(), Some("approval-1"));
        assert_eq!(
            grant.binding.approval_nonce.as_deref(),
            Some("approval-nonce-1")
        );

        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        let error = verifier
            .verify(&grant, &request, None, NOW + 1_000)
            .expect_err("missing approval at verify");
        assert!(matches!(error, AuthorizationError::ApprovalRequired));

        let mut verifier = GrantVerifier::new(trusted(&authorizer.issuer));
        verifier
            .verify(&grant, &request, Some(&approval), NOW + 1_000)
            .expect("verify with approval");
    }

    #[test]
    fn additional_evidence_policy_never_issues_a_grant() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::RequireAdditionalEvidence), issuer);

        let error = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect_err("evidence required");
        match error {
            AuthorizationError::AdditionalEvidenceRequired(reason) => {
                assert_eq!(reason, "policy_require_additional_evidence");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(
            AuthorizationError::AdditionalEvidenceRequired("x".to_owned()).code(),
            "authorization_additional_evidence_required"
        );
        // An approval does not satisfy an evidence requirement.
        let approval = approval(&request, 1);
        assert!(matches!(
            authorizer.authorize(&request, Some(&approval), NOW, 60_000),
            Err(AuthorizationError::AdditionalEvidenceRequired(_))
        ));
    }

    #[test]
    fn approval_must_match_the_request_policy_and_time() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::RequireApproval), issuer);

        let mismatch = Approval::new(
            "approval-1",
            &AuthorizationRequest::new(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                "job-2",
                "host.uptime.inspect",
                1,
                HASH,
                3,
            )
            .expect("other request"),
            1,
            "alice",
            NOW,
            NOW + 120_000,
            "approval-nonce-1",
        )
        .expect("approval");
        let error = authorizer
            .authorize(&request, Some(&mismatch), NOW, 60_000)
            .expect_err("approval mismatch");
        assert!(matches!(error, AuthorizationError::ApprovalMismatch));

        let expired = Approval::new(
            "approval-1",
            &request,
            1,
            "alice",
            NOW.saturating_sub(120_000),
            NOW.saturating_sub(1),
            "approval-nonce-1",
        )
        .expect("approval");
        let error = authorizer
            .authorize(&request, Some(&expired), NOW, 60_000)
            .expect_err("expired approval");
        assert!(matches!(error, AuthorizationError::ApprovalExpired));

        let wrong_policy = approval(&request, 2);
        let error = authorizer
            .authorize(&request, Some(&wrong_policy), NOW, 60_000)
            .expect_err("wrong policy version");
        assert!(matches!(error, AuthorizationError::ApprovalMismatch));
    }

    #[test]
    fn unexpected_or_tampered_approval_is_rejected() {
        let request = request();
        let signer = issuer();
        let allow = Authorizer::new(policy(PolicyEffect::Allow), signer);
        let approval = approval(&request, 1);
        let error = allow
            .authorize(&request, Some(&approval), NOW, 60_000)
            .expect_err("unexpected approval");
        assert!(matches!(error, AuthorizationError::UnexpectedApproval));

        let require = Authorizer::new(policy(PolicyEffect::RequireApproval), issuer());
        let grant = require
            .authorize(&request, Some(&approval), NOW, 60_000)
            .expect("authorize");
        let mut tampered = approval.clone();
        tampered.nonce = "different-nonce".to_owned();
        let mut verifier = GrantVerifier::new(trusted(&require.issuer));
        let error = verifier
            .verify(&grant, &request, Some(&tampered), NOW + 1_000)
            .expect_err("tampered approval");
        assert!(matches!(error, AuthorizationError::ApprovalMismatch));
    }

    #[test]
    fn grant_ttl_is_bounded_and_schema_is_closed() {
        let request = request();
        let issuer = issuer();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer);
        let error = authorizer
            .authorize(&request, None, NOW, 100)
            .expect_err("ttl too small");
        assert!(matches!(error, AuthorizationError::InvalidField("ttl_ms")));
        let error = authorizer
            .authorize(&request, None, NOW, MAX_GRANT_TTL_MS + 1)
            .expect_err("ttl too large");
        assert!(matches!(error, AuthorizationError::InvalidField("ttl_ms")));

        let mut grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("authorize");
        grant.schema_version = 2;
        let error = grant.validate_shape().expect_err("schema");
        assert!(matches!(error, AuthorizationError::SchemaUnsupported(2)));
    }

    #[test]
    fn grant_envelope_round_trips_and_binds_an_approval() {
        let request = request();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer());
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("grant");
        let envelope = GrantEnvelope::new(grant.clone(), None).expect("envelope");
        let bytes = envelope.to_json().expect("json");
        let decoded = GrantEnvelope::from_json(&bytes).expect("decode");
        assert_eq!(decoded, envelope);
        assert_eq!(decoded.grant, grant);

        let require = Authorizer::new(policy(PolicyEffect::RequireApproval), issuer());
        let approval = approval(&request, 1);
        let grant = require
            .authorize(&request, Some(&approval), NOW, 60_000)
            .expect("grant");
        let envelope = GrantEnvelope::new(grant, Some(approval.clone())).expect("envelope");
        let decoded = GrantEnvelope::from_json(&envelope.to_json().expect("json")).expect("decode");
        assert_eq!(decoded.approval, Some(approval));
        assert!(decoded.grant.binding.approval_id.is_some());
    }

    #[test]
    fn grant_envelope_rejects_bad_schema_and_oversized_input() {
        let request = request();
        let authorizer = Authorizer::new(policy(PolicyEffect::Allow), issuer());
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("grant");
        let mut envelope = GrantEnvelope::new(grant, None).expect("envelope");
        envelope.schema_version = 2;
        assert!(matches!(
            envelope.validate(),
            Err(AuthorizationError::SchemaUnsupported(2))
        ));
        let oversized = vec![b' '; MAX_GRANT_ENVELOPE_BYTES + 1];
        assert!(matches!(
            GrantEnvelope::from_json(&oversized),
            Err(AuthorizationError::EnvelopeTooLarge(_))
        ));
    }

    #[test]
    fn grant_envelope_rejects_an_approval_that_does_not_match_the_binding() {
        let request = request();
        let require = Authorizer::new(policy(PolicyEffect::RequireApproval), issuer());
        let approval = approval(&request, 1);
        let grant = require
            .authorize(&request, Some(&approval), NOW, 60_000)
            .expect("grant");
        let mut detached = approval.clone();
        detached.nonce = "different-nonce".to_owned();
        let error = GrantEnvelope::new(grant.clone(), Some(detached)).expect_err("mismatch");
        assert!(matches!(error, AuthorizationError::ApprovalMismatch));
        let error = GrantEnvelope::new(grant, None).expect_err("missing approval");
        assert!(matches!(error, AuthorizationError::ApprovalMismatch));
    }
}
