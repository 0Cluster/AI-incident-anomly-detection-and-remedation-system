//! Immutable, versioned, signed playbook registry.
//!
//! A playbook is a predefined operational procedure. It never contains an
//! executable command chosen by the AI: it names a registered typed operation,
//! declares its risk and approval requirements, and carries a content hash and
//! an Ed25519 publisher signature.
//!
//! Properties:
//!
//! - published content is immutable; any change requires a new version;
//! - the content hash covers every operational field, so a signature cannot be
//!   moved to different content;
//! - the publisher key must be trusted by the registry;
//! - an operation ID must be registered in `agent-protocol`;
//! - risk, approval, timeout, and output bounds are validated;
//! - selection validates the versioned parameters against the playbook.

use std::collections::{BTreeMap, BTreeSet};

use agent_protocol::OperationId;
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const PLAYBOOK_SCHEMA_VERSION: u32 = 1;
pub const MAX_PLAYBOOKS: usize = 10_000;
pub const MAX_TIMEOUT_MS: u64 = 5 * 60 * 1_000;
pub const MAX_OUTPUT_BYTES: usize = 64 * 1024;
pub const MAX_TEXT_CHARS: usize = 2_000;
pub const MAX_STEPS: usize = 20;

/// Risk class from the master specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskClass {
    R0,
    R1,
    R2,
    R3,
    R4,
}

impl RiskClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::R0 => "R0",
            Self::R1 => "R1",
            Self::R2 => "R2",
            Self::R3 => "R3",
            Self::R4 => "R4",
        }
    }

    /// R3 and R4 require human approval by default.
    pub const fn requires_approval(self) -> bool {
        matches!(self, Self::R3 | Self::R4)
    }
}

/// The operational content a publisher signs. Every field here is covered by
/// the content hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaybookContent {
    pub playbook_id: String,
    pub version: u32,
    pub description: String,
    pub supported_os: Vec<String>,
    pub required_capabilities: BTreeSet<String>,
    pub operation_id: String,
    pub operation_version: u32,
    pub risk_class: RiskClass,
    pub approval_required: bool,
    pub timeout_ms: u64,
    pub max_output_bytes: usize,
    pub idempotent: bool,
    pub verification_steps: Vec<String>,
    pub recovery_procedure: String,
    pub parameter_hash: String,
}

impl PlaybookContent {
    /// Canonical JSON used for hashing. Object keys are sorted because the
    /// serialization order of the struct is fixed and maps are BTree-based.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, PlaybookError> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn content_hash(&self) -> Result<String, PlaybookError> {
        let digest = Sha256::digest(self.canonical_bytes()?);
        Ok(hex(&digest))
    }

    pub fn validate(&self) -> Result<(), PlaybookError> {
        validate_id(&self.playbook_id, "playbook_id")?;
        if self.version == 0 {
            return Err(PlaybookError::InvalidField("version"));
        }
        validate_text(&self.description, "description")?;
        if self.supported_os.is_empty() || self.supported_os.len() > 8 {
            return Err(PlaybookError::InvalidField("supported_os"));
        }
        for value in &self.supported_os {
            validate_id(value, "supported_os")?;
        }
        if self.required_capabilities.len() > 32 {
            return Err(PlaybookError::InvalidField("required_capabilities"));
        }
        for capability in &self.required_capabilities {
            validate_id(capability, "capability")?;
        }
        let operation = OperationId::parse(&self.operation_id)
            .ok_or_else(|| PlaybookError::UnknownOperation(self.operation_id.clone()))?;
        if operation.spec().version != self.operation_version {
            return Err(PlaybookError::OperationVersionMismatch {
                operation_id: self.operation_id.clone(),
                version: self.operation_version,
            });
        }
        // A read-only R0 diagnostic cannot be published as a higher-risk
        // operation, and an approval-required operation cannot be R0.
        if self.risk_class == RiskClass::R0 && self.approval_required {
            return Err(PlaybookError::InvalidField("approval_required"));
        }
        if self.risk_class.requires_approval() && !self.approval_required {
            return Err(PlaybookError::InvalidField("approval_required"));
        }
        if self.timeout_ms == 0 || self.timeout_ms > MAX_TIMEOUT_MS {
            return Err(PlaybookError::InvalidField("timeout_ms"));
        }
        if self.max_output_bytes == 0 || self.max_output_bytes > MAX_OUTPUT_BYTES {
            return Err(PlaybookError::InvalidField("max_output_bytes"));
        }
        if self.verification_steps.is_empty() || self.verification_steps.len() > MAX_STEPS {
            return Err(PlaybookError::InvalidField("verification_steps"));
        }
        for step in &self.verification_steps {
            validate_text(step, "verification_steps")?;
        }
        validate_text(&self.recovery_procedure, "recovery_procedure")?;
        if self.parameter_hash.len() != 64 || !is_lower_hex(&self.parameter_hash) {
            return Err(PlaybookError::InvalidField("parameter_hash"));
        }
        Ok(())
    }
}

/// A published playbook: signed content plus the publisher key ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedPlaybook {
    pub schema_version: u32,
    pub content: PlaybookContent,
    pub content_hash: String,
    pub publisher_key_id: String,
    /// Lowercase hex Ed25519 signature over the content hash bytes.
    pub signature: String,
}

impl PublishedPlaybook {
    pub fn verify(&self, trusted: &TrustedPublisher) -> Result<(), PlaybookError> {
        if self.schema_version != PLAYBOOK_SCHEMA_VERSION {
            return Err(PlaybookError::SchemaUnsupported(self.schema_version));
        }
        self.content.validate()?;
        let hash = self.content.content_hash()?;
        if hash != self.content_hash {
            return Err(PlaybookError::ContentHashMismatch);
        }
        if self.publisher_key_id != trusted.key_id {
            return Err(PlaybookError::UntrustedPublisher(
                self.publisher_key_id.clone(),
            ));
        }
        let public = decode_hex(&trusted.public_key_hex, 32)?;
        let signature = decode_hex(&self.signature, 64)?;
        UnparsedPublicKey::new(&ED25519, public)
            .verify(hash.as_bytes(), &signature)
            .map_err(|_| PlaybookError::BadSignature)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustedPublisher {
    pub key_id: String,
    pub public_key_hex: String,
}

impl TrustedPublisher {
    pub fn new(
        key_id: impl Into<String>,
        public_key_hex: impl Into<String>,
    ) -> Result<Self, PlaybookError> {
        let trusted = Self {
            key_id: key_id.into(),
            public_key_hex: public_key_hex.into(),
        };
        validate_id(&trusted.key_id, "key_id")?;
        decode_hex(&trusted.public_key_hex, 32)?;
        Ok(trusted)
    }
}

/// Publisher-side signing key. It belongs in a protected component, never in
/// the AI service or MCP gateway.
pub struct PlaybookPublisher {
    key_pair: Ed25519KeyPair,
    key_id: String,
}

impl PlaybookPublisher {
    pub fn from_seed(key_id: impl Into<String>, seed: [u8; 32]) -> Result<Self, PlaybookError> {
        let key_id = key_id.into();
        validate_id(&key_id, "key_id")?;
        let key_pair = Ed25519KeyPair::from_seed_unchecked(&seed)
            .map_err(|_| PlaybookError::InvalidField("signing_seed"))?;
        Ok(Self { key_pair, key_id })
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    pub fn public_key_hex(&self) -> String {
        hex(self.key_pair.public_key().as_ref())
    }

    pub fn publish(&self, content: PlaybookContent) -> Result<PublishedPlaybook, PlaybookError> {
        content.validate()?;
        let content_hash = content.content_hash()?;
        let signature = self.key_pair.sign(content_hash.as_bytes());
        Ok(PublishedPlaybook {
            schema_version: PLAYBOOK_SCHEMA_VERSION,
            content,
            content_hash,
            publisher_key_id: self.key_id.clone(),
            signature: hex(signature.as_ref()),
        })
    }
}

/// A verified playbook selected for a concrete job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaybookSelection {
    pub playbook_id: String,
    pub version: u32,
    pub operation_id: String,
    pub operation_version: u32,
    pub risk_class: RiskClass,
    pub approval_required: bool,
    pub content_hash: String,
    pub timeout_ms: u64,
    pub max_output_bytes: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum PlaybookError {
    #[error("invalid playbook field: {0}")]
    InvalidField(&'static str),
    #[error("operation `{0}` is not registered")]
    UnknownOperation(String),
    #[error("operation `{operation_id}` version {version} is unsupported")]
    OperationVersionMismatch { operation_id: String, version: u32 },
    #[error("unsupported playbook schema version {0}")]
    SchemaUnsupported(u32),
    #[error("playbook content hash does not match its content")]
    ContentHashMismatch,
    #[error("publisher `{0}` is not trusted")]
    UntrustedPublisher(String),
    #[error("playbook signature is invalid")]
    BadSignature,
    #[error(
        "playbook `{playbook_id}` version {version} is already published with different content"
    )]
    ImmutableVersion { playbook_id: String, version: u32 },
    #[error("playbook `{0}` is not published")]
    UnknownPlaybook(String),
    #[error("playbook registry is full")]
    RegistryFull,
    #[error("parameters do not match the playbook parameter hash")]
    ParameterMismatch,
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl PlaybookError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidField(_) => "playbook_invalid_field",
            Self::UnknownOperation(_) => "playbook_unknown_operation",
            Self::OperationVersionMismatch { .. } => "playbook_operation_version",
            Self::SchemaUnsupported(_) => "playbook_schema_unsupported",
            Self::ContentHashMismatch => "playbook_content_hash_mismatch",
            Self::UntrustedPublisher(_) => "playbook_untrusted_publisher",
            Self::BadSignature => "playbook_bad_signature",
            Self::ImmutableVersion { .. } => "playbook_immutable_version",
            Self::UnknownPlaybook(_) => "playbook_unknown",
            Self::RegistryFull => "playbook_registry_full",
            Self::ParameterMismatch => "playbook_parameter_mismatch",
            Self::Json(_) => "playbook_json_invalid",
        }
    }
}

/// Verified, immutable playbook registry.
pub struct PlaybookRegistry {
    trusted: BTreeMap<String, TrustedPublisher>,
    published: BTreeMap<(String, u32), PublishedPlaybook>,
}

impl PlaybookRegistry {
    pub fn new() -> Self {
        Self {
            trusted: BTreeMap::new(),
            published: BTreeMap::new(),
        }
    }

    pub fn trust(&mut self, publisher: TrustedPublisher) {
        self.trusted.insert(publisher.key_id.clone(), publisher);
    }

    pub fn count(&self) -> usize {
        self.published.len()
    }

    pub fn get(&self, playbook_id: &str, version: u32) -> Option<&PublishedPlaybook> {
        self.published.get(&(playbook_id.to_owned(), version))
    }

    /// Publish after signature verification. The same `(id, version)` may only
    /// be republished with byte-identical content and signature.
    pub fn publish(&mut self, playbook: PublishedPlaybook) -> Result<(), PlaybookError> {
        let trusted = self
            .trusted
            .get(&playbook.publisher_key_id)
            .ok_or_else(|| PlaybookError::UntrustedPublisher(playbook.publisher_key_id.clone()))?
            .clone();
        playbook.verify(&trusted)?;
        if self.published.len() >= MAX_PLAYBOOKS {
            return Err(PlaybookError::RegistryFull);
        }
        let key = (
            playbook.content.playbook_id.clone(),
            playbook.content.version,
        );
        if let Some(existing) = self.published.get(&key) {
            if existing.content_hash == playbook.content_hash
                && existing.signature == playbook.signature
            {
                return Ok(());
            }
            return Err(PlaybookError::ImmutableVersion {
                playbook_id: key.0,
                version: key.1,
            });
        }
        self.published.insert(key, playbook);
        Ok(())
    }

    /// Find the single published playbook that matches an operation, the
    /// operation version, the playbook version, and the exact parameter hash.
    /// Ambiguity is an error rather than an arbitrary choice.
    pub fn find_for_operation(
        &self,
        operation_id: &str,
        operation_version: u32,
        playbook_version: u32,
        parameter_hash: &str,
    ) -> Result<&PublishedPlaybook, PlaybookError> {
        let matches: Vec<&PublishedPlaybook> = self
            .published
            .values()
            .filter(|playbook| {
                playbook.content.operation_id == operation_id
                    && playbook.content.operation_version == operation_version
                    && playbook.content.version == playbook_version
                    && playbook.content.parameter_hash == parameter_hash
            })
            .collect();
        match matches.as_slice() {
            [] => Err(PlaybookError::UnknownPlaybook(format!(
                "{operation_id}@{operation_version}/pb{playbook_version}"
            ))),
            [single] => Ok(*single),
            _ => Err(PlaybookError::InvalidField("ambiguous_playbook")),
        }
    }

    /// Select a published version for a job. Parameters are canonical JSON and
    /// must match the playbook parameter hash exactly, so the AI cannot widen
    /// the procedure by supplying different arguments.
    pub fn select(
        &self,
        playbook_id: &str,
        version: u32,
        parameters: &serde_json::Value,
        granted_capabilities: &BTreeSet<String>,
    ) -> Result<PlaybookSelection, PlaybookError> {
        let playbook = self
            .get(playbook_id, version)
            .ok_or_else(|| PlaybookError::UnknownPlaybook(playbook_id.to_owned()))?;
        if !parameters.is_object() {
            return Err(PlaybookError::ParameterMismatch);
        }
        let canonical = serde_json::to_vec(parameters)?;
        let hash = hex(&Sha256::digest(&canonical));
        if hash != playbook.content.parameter_hash {
            return Err(PlaybookError::ParameterMismatch);
        }
        if !playbook
            .content
            .required_capabilities
            .is_subset(granted_capabilities)
        {
            return Err(PlaybookError::InvalidField("capability_not_granted"));
        }
        Ok(PlaybookSelection {
            playbook_id: playbook.content.playbook_id.clone(),
            version: playbook.content.version,
            operation_id: playbook.content.operation_id.clone(),
            operation_version: playbook.content.operation_version,
            risk_class: playbook.content.risk_class,
            approval_required: playbook.content.approval_required,
            content_hash: playbook.content_hash.clone(),
            timeout_ms: playbook.content.timeout_ms,
            max_output_bytes: playbook.content.max_output_bytes,
        })
    }
}

impl Default for PlaybookRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn validate_id(value: &str, field: &'static str) -> Result<(), PlaybookError> {
    if value.is_empty()
        || value.chars().count() > 128
        || value.chars().any(char::is_control)
        || value.trim() != value
    {
        return Err(PlaybookError::InvalidField(field));
    }
    Ok(())
}

fn validate_text(value: &str, field: &'static str) -> Result<(), PlaybookError> {
    if value.trim().is_empty() || value.chars().count() > MAX_TEXT_CHARS {
        return Err(PlaybookError::InvalidField(field));
    }
    Ok(())
}

fn is_lower_hex(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn decode_hex(value: &str, expected: usize) -> Result<Vec<u8>, PlaybookError> {
    if value.len() != expected * 2 || !is_lower_hex(value) {
        return Err(PlaybookError::InvalidField("hex"));
    }
    let mut output = Vec::with_capacity(expected);
    for pair in value.as_bytes().chunks(2) {
        let text = std::str::from_utf8(pair).map_err(|_| PlaybookError::InvalidField("hex"))?;
        output.push(u8::from_str_radix(text, 16).map_err(|_| PlaybookError::InvalidField("hex"))?);
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SEED: [u8; 32] = [11u8; 32];

    fn publisher() -> PlaybookPublisher {
        PlaybookPublisher::from_seed("publisher-1", SEED).expect("publisher")
    }

    fn trusted() -> TrustedPublisher {
        let publisher = publisher();
        TrustedPublisher::new(publisher.key_id(), publisher.public_key_hex()).expect("trusted")
    }

    fn registry() -> (PlaybookRegistry, PlaybookPublisher) {
        let mut registry = PlaybookRegistry::new();
        registry.trust(trusted());
        (registry, publisher())
    }

    fn content(version: u32) -> PlaybookContent {
        PlaybookContent {
            playbook_id: "pb.uptime".to_owned(),
            version,
            description: "read host uptime".to_owned(),
            supported_os: vec!["linux".to_owned()],
            required_capabilities: BTreeSet::from(["host.uptime.inspect".to_owned()]),
            operation_id: "host.uptime.inspect".to_owned(),
            operation_version: 1,
            risk_class: RiskClass::R0,
            approval_required: false,
            timeout_ms: 5_000,
            max_output_bytes: 16_384,
            idempotent: true,
            verification_steps: vec!["uptime is non-negative".to_owned()],
            recovery_procedure: "none; read-only".to_owned(),
            parameter_hash: "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
                .to_owned(),
        }
    }

    fn capabilities() -> BTreeSet<String> {
        BTreeSet::from(["host.uptime.inspect".to_owned()])
    }

    #[test]
    fn a_signed_playbook_is_verified_and_selected() {
        let (mut registry, publisher) = registry();
        registry
            .publish(publisher.publish(content(1)).expect("publish"))
            .expect("verified publish");
        let selection = registry
            .select("pb.uptime", 1, &json!({}), &capabilities())
            .expect("selection");
        assert_eq!(selection.operation_id, "host.uptime.inspect");
        assert_eq!(selection.risk_class, RiskClass::R0);
        assert!(!selection.approval_required);
        assert_eq!(selection.content_hash.len(), 64);
    }

    #[test]
    fn published_versions_are_immutable() {
        let (mut registry, publisher) = registry();
        registry
            .publish(publisher.publish(content(1)).expect("publish"))
            .expect("first");
        registry
            .publish(publisher.publish(content(1)).expect("same"))
            .expect("idempotent");
        let mut changed = content(1);
        changed.description = "different".to_owned();
        let error = registry
            .publish(publisher.publish(changed).expect("publish"))
            .expect_err("immutable");
        assert!(matches!(error, PlaybookError::ImmutableVersion { .. }));
        assert_eq!(error.code(), "playbook_immutable_version");

        registry
            .publish(publisher.publish(content(2)).expect("publish"))
            .expect("new version");
        assert_eq!(registry.count(), 2);
    }

    #[test]
    fn tampering_and_untrusted_publishers_are_rejected() {
        let (mut registry, publisher) = registry();
        let mut signed = publisher.publish(content(1)).expect("publish");
        signed.content.timeout_ms = 9_000;
        let error = registry.publish(signed).expect_err("tampered");
        assert!(matches!(error, PlaybookError::ContentHashMismatch));

        let mut signed = publisher.publish(content(1)).expect("publish");
        signed.signature = "00".repeat(64);
        let error = registry.publish(signed).expect_err("bad signature");
        assert!(matches!(error, PlaybookError::BadSignature));

        let other = PlaybookPublisher::from_seed("publisher-2", [12u8; 32]).expect("publisher");
        let error = registry
            .publish(other.publish(content(1)).expect("publish"))
            .expect_err("untrusted");
        assert!(matches!(error, PlaybookError::UntrustedPublisher(_)));
    }

    #[test]
    fn risk_and_operation_rules_are_enforced() {
        let (_, publisher) = registry();
        let mut high = content(1);
        high.risk_class = RiskClass::R3;
        assert!(matches!(
            publisher.publish(high).expect_err("approval"),
            PlaybookError::InvalidField("approval_required")
        ));

        let mut unknown = content(1);
        unknown.operation_id = "host.shell.execute".to_owned();
        assert!(matches!(
            publisher.publish(unknown).expect_err("unknown op"),
            PlaybookError::UnknownOperation(_)
        ));

        let mut wrong_version = content(1);
        wrong_version.operation_version = 2;
        assert!(matches!(
            publisher.publish(wrong_version).expect_err("version"),
            PlaybookError::OperationVersionMismatch { .. }
        ));

        let mut bad_timeout = content(1);
        bad_timeout.timeout_ms = 0;
        assert!(publisher.publish(bad_timeout).is_err());
    }

    #[test]
    fn selection_checks_parameters_and_capabilities() {
        let (mut registry, publisher) = registry();
        registry
            .publish(publisher.publish(content(1)).expect("publish"))
            .expect("publish");
        assert!(matches!(
            registry
                .select("pb.uptime", 1, &json!({"extra": true}), &capabilities())
                .expect_err("parameters"),
            PlaybookError::ParameterMismatch
        ));
        assert!(matches!(
            registry
                .select("pb.uptime", 1, &json!({}), &BTreeSet::new())
                .expect_err("capability"),
            PlaybookError::InvalidField("capability_not_granted")
        ));
        assert!(matches!(
            registry
                .select("pb.uptime", 2, &json!({}), &capabilities())
                .expect_err("unknown version"),
            PlaybookError::UnknownPlaybook(_)
        ));
    }
}
