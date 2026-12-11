//! Strict, bounded configuration for the node agent.
//!
//! Configuration is a versioned JSON document plus a small allowlist of
//! environment overrides. Loading fails closed: unknown fields, missing
//! required fields, out-of-range numbers, invalid identifiers, non-HTTPS
//! control endpoints, and unknown diagnostics are all errors with stable
//! codes.
//!
//! Secrets are never part of the configuration document. The enrollment token
//! is read from a separate file, returned as [`SecretToken`], and redacted from
//! `Debug` and summaries.

use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;

use agent_contracts::validate_id;
use agent_protocol::{OperationId, RiskClass};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const CONFIG_SCHEMA_VERSION: u32 = 1;
pub const MAX_CONFIG_BYTES: usize = 64 * 1024;
pub const MAX_TOKEN_BYTES: usize = 4 * 1024;
pub const MAX_CONCURRENT_JOBS: usize = 32;
pub const MAX_RESULTS_PER_SESSION: usize = 10_000;
pub const MIN_HEARTBEAT_MS: u64 = 1_000;
pub const MAX_HEARTBEAT_MS: u64 = 10 * 60 * 1_000;
pub const MAX_RECONNECT_MS: u64 = 5 * 60 * 1_000;
pub const ENV_PREFIX: &str = "OPS_AGENT_";
pub const ENROLLMENT_TOKEN_PREFIX: &str = "enr_";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

impl LogLevel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("configuration file could not be read: {0}")]
    Io(String),
    #[error("configuration file is {0} bytes, above the {MAX_CONFIG_BYTES}-byte bound")]
    TooLarge(usize),
    #[error("configuration JSON is invalid: {0}")]
    Json(String),
    #[error("unsupported configuration schema version {0}")]
    SchemaUnsupported(u32),
    #[error("missing required configuration field: {0}")]
    Missing(&'static str),
    #[error("invalid configuration field: {0}")]
    InvalidField(&'static str),
    #[error("unknown environment override: {0}")]
    UnknownOverride(String),
    #[error("enrollment token file is unavailable")]
    TokenUnavailable,
    #[error("enrollment token has an invalid shape")]
    TokenInvalid,
}

impl ConfigError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Io(_) => "config_io_error",
            Self::TooLarge(_) => "config_too_large",
            Self::Json(_) => "config_json_invalid",
            Self::SchemaUnsupported(_) => "config_schema_unsupported",
            Self::Missing(_) => "config_missing_field",
            Self::InvalidField(_) => "config_invalid_field",
            Self::UnknownOverride(_) => "config_unknown_override",
            Self::TokenUnavailable => "config_token_unavailable",
            Self::TokenInvalid => "config_token_invalid",
        }
    }
}

/// A once-read enrollment token. It is a bearer secret: never log or persist
/// the plaintext.
pub struct SecretToken(String);

impl SecretToken {
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretToken(<redacted>)")
    }
}

/// Read and validate an enrollment token without storing it in the config.
pub fn load_enrollment_token(path: impl AsRef<Path>) -> Result<SecretToken, ConfigError> {
    let bytes = std::fs::read(path.as_ref()).map_err(|_| ConfigError::TokenUnavailable)?;
    if bytes.len() > MAX_TOKEN_BYTES {
        return Err(ConfigError::TokenInvalid);
    }
    let token = std::str::from_utf8(&bytes)
        .map_err(|_| ConfigError::TokenInvalid)?
        .trim();
    if !token.starts_with(ENROLLMENT_TOKEN_PREFIX)
        || token.len() <= ENROLLMENT_TOKEN_PREFIX.len()
        || token.len() > 128
        || token.chars().any(|character| character.is_control())
    {
        return Err(ConfigError::TokenInvalid);
    }
    Ok(SecretToken(token.to_owned()))
}

/// Environment access, injectable for deterministic tests.
pub trait EnvSource {
    fn get(&self, key: &str) -> Option<String>;

    /// All keys visible to this source, used to reject unknown overrides.
    fn keys(&self) -> Vec<String> {
        Vec::new()
    }
}

pub struct ProcessEnv;

impl EnvSource for ProcessEnv {
    fn get(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }

    fn keys(&self) -> Vec<String> {
        std::env::vars().map(|(key, _)| key).collect()
    }
}

impl EnvSource for std::collections::BTreeMap<String, String> {
    fn get(&self, key: &str) -> Option<String> {
        std::collections::BTreeMap::get(self, key).cloned()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    pub schema_version: u32,
    pub agent_id: String,
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub control_endpoint: String,
    pub ca_file: String,
    pub certificate_file: String,
    pub private_key_file: String,
    pub enrollment_token_file: String,
    pub trusted_grant_key_id: String,
    pub trusted_grant_public_key_hex: String,
    pub max_concurrent_jobs: usize,
    pub max_results_per_session: usize,
    pub heartbeat_interval_ms: u64,
    pub reconnect_initial_ms: u64,
    pub reconnect_max_ms: u64,
    pub log_level: LogLevel,
    #[serde(default)]
    pub diagnostics: BTreeSet<String>,
    /// Report a bounded service inventory when a session is established.
    #[serde(default = "default_true")]
    pub service_reporting: bool,
    /// Optional Unix socket of the privileged helper. When absent, mutating
    /// operations such as `service.restart` are denied locally instead of
    /// being executed by the unprivileged agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub helper_socket: Option<String>,
    /// Mutating operations the agent may *forward* to the helper. They are
    /// advertised to the control plane as session capabilities but are never
    /// executed locally. Only valid with `helper_socket`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub helper_operations: Vec<String>,
    /// Optional operator-owned JSON file listing bounded service log sources.
    /// The agent never accepts a log path at runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_sources_path: Option<String>,
}

fn default_true() -> bool {
    true
}

const OVERRIDES: &[&str] = &[
    "AGENT_ID",
    "TENANT_ID",
    "HOST_ID",
    "ENVIRONMENT",
    "CONTROL_ENDPOINT",
    "CA_FILE",
    "CERTIFICATE_FILE",
    "PRIVATE_KEY_FILE",
    "ENROLLMENT_TOKEN_FILE",
    "TRUSTED_GRANT_KEY_ID",
    "TRUSTED_GRANT_PUBLIC_KEY_HEX",
    "MAX_CONCURRENT_JOBS",
    "MAX_RESULTS_PER_SESSION",
    "HEARTBEAT_INTERVAL_MS",
    "RECONNECT_INITIAL_MS",
    "RECONNECT_MAX_MS",
    "LOG_LEVEL",
    "HELPER_SOCKET",
];

impl AgentConfig {
    /// Load a bounded JSON file, apply allowed `OPS_AGENT_*` overrides, and
    /// validate the result.
    pub fn load(path: impl AsRef<Path>, env: &dyn EnvSource) -> Result<Self, ConfigError> {
        let bytes =
            std::fs::read(path.as_ref()).map_err(|error| ConfigError::Io(error.to_string()))?;
        if bytes.len() > MAX_CONFIG_BYTES {
            return Err(ConfigError::TooLarge(bytes.len()));
        }
        let mut value: Value =
            serde_json::from_slice(&bytes).map_err(|error| ConfigError::Json(error.to_string()))?;
        let object = value
            .as_object_mut()
            .ok_or(ConfigError::InvalidField("document"))?;
        for key in OVERRIDES {
            if let Some(raw) = env.get(&format!("{ENV_PREFIX}{key}")) {
                let field = key.to_ascii_lowercase();
                let parsed = match field.as_str() {
                    "max_concurrent_jobs"
                    | "heartbeat_interval_ms"
                    | "reconnect_initial_ms"
                    | "reconnect_max_ms" => raw
                        .parse::<u64>()
                        .map(|number| json!(number))
                        .map_err(|_| ConfigError::InvalidField("environment_override"))?,
                    "max_results_per_session" => raw
                        .parse::<u64>()
                        .map(|number| json!(number))
                        .map_err(|_| ConfigError::InvalidField("environment_override"))?,
                    _ => Value::String(raw),
                };
                object.insert(field, parsed);
            }
        }
        for key in env
            .keys()
            .into_iter()
            .filter(|key| key.starts_with(ENV_PREFIX))
        {
            if !OVERRIDES
                .iter()
                .any(|allowed| format!("{ENV_PREFIX}{allowed}") == key)
            {
                return Err(ConfigError::UnknownOverride(key));
            }
        }
        let config: Self =
            serde_json::from_value(value).map_err(|error| ConfigError::Json(error.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.schema_version != CONFIG_SCHEMA_VERSION {
            return Err(ConfigError::SchemaUnsupported(self.schema_version));
        }
        for (value, field) in [
            (&self.agent_id, "agent_id"),
            (&self.tenant_id, "tenant_id"),
            (&self.host_id, "host_id"),
            (&self.environment, "environment"),
            (&self.trusted_grant_key_id, "trusted_grant_key_id"),
        ] {
            validate_id(value, field).map_err(|_| ConfigError::InvalidField(field))?;
        }
        if !self.control_endpoint.starts_with("https://")
            || self.control_endpoint.len() > 512
            || self.control_endpoint.chars().any(char::is_control)
        {
            return Err(ConfigError::InvalidField("control_endpoint"));
        }
        for (value, field) in [
            (&self.ca_file, "ca_file"),
            (&self.certificate_file, "certificate_file"),
            (&self.private_key_file, "private_key_file"),
            (&self.enrollment_token_file, "enrollment_token_file"),
        ] {
            if value.trim().is_empty() || value.len() > 4_096 {
                return Err(ConfigError::InvalidField(field));
            }
        }
        if let Some(path) = &self.log_sources_path
            && (path.trim().is_empty() || path.len() > 4_096 || path.chars().any(char::is_control))
        {
            return Err(ConfigError::InvalidField("log_sources_path"));
        }
        if self.trusted_grant_public_key_hex.len() != 64
            || !self
                .trusted_grant_public_key_hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(ConfigError::InvalidField("trusted_grant_public_key_hex"));
        }
        if !(1..=MAX_CONCURRENT_JOBS).contains(&self.max_concurrent_jobs) {
            return Err(ConfigError::InvalidField("max_concurrent_jobs"));
        }
        if !(1..=MAX_RESULTS_PER_SESSION).contains(&self.max_results_per_session) {
            return Err(ConfigError::InvalidField("max_results_per_session"));
        }
        if !(MIN_HEARTBEAT_MS..=MAX_HEARTBEAT_MS).contains(&self.heartbeat_interval_ms) {
            return Err(ConfigError::InvalidField("heartbeat_interval_ms"));
        }
        if self.reconnect_initial_ms == 0
            || self.reconnect_initial_ms > self.reconnect_max_ms
            || self.reconnect_max_ms > MAX_RECONNECT_MS
        {
            return Err(ConfigError::InvalidField("reconnect_ms"));
        }
        if self.diagnostics.is_empty() {
            return Err(ConfigError::InvalidField("diagnostics"));
        }
        for name in &self.diagnostics {
            let operation =
                OperationId::parse(name).ok_or(ConfigError::InvalidField("diagnostics"))?;
            let spec = operation.spec();
            if spec.risk_class != RiskClass::R0 {
                return Err(ConfigError::InvalidField("diagnostics"));
            }
        }
        if let Some(socket) = &self.helper_socket
            && (socket.trim().is_empty()
                || socket.len() > 4_096
                || !socket.starts_with('/')
                || socket.chars().any(char::is_control))
        {
            return Err(ConfigError::InvalidField("helper_socket"));
        }
        if !self.helper_operations.is_empty() && self.helper_socket.is_none() {
            return Err(ConfigError::InvalidField("helper_operations"));
        }
        let mut helper_operations = BTreeSet::new();
        for name in &self.helper_operations {
            let operation =
                OperationId::parse(name).ok_or(ConfigError::InvalidField("helper_operations"))?;
            if !OperationId::SERVICE_CONTROL.contains(&operation)
                || !helper_operations.insert(operation)
            {
                return Err(ConfigError::InvalidField("helper_operations"));
            }
        }
        Ok(())
    }

    /// Bounded, redacted summary for `node-agent status` and logs.
    pub fn summary(&self) -> Value {
        json!({
            "schema_version": self.schema_version,
            "agent_id": self.agent_id,
            "tenant_id": self.tenant_id,
            "host_id": self.host_id,
            "environment": self.environment,
            "control_endpoint": self.control_endpoint,
            "trusted_grant_key_id": self.trusted_grant_key_id,
            "max_concurrent_jobs": self.max_concurrent_jobs,
            "max_results_per_session": self.max_results_per_session,
            "heartbeat_interval_ms": self.heartbeat_interval_ms,
            "reconnect_initial_ms": self.reconnect_initial_ms,
            "reconnect_max_ms": self.reconnect_max_ms,
            "log_level": self.log_level.as_str(),
            "diagnostics": self.diagnostics,
            "service_reporting": self.service_reporting,
            "helper_socket": self.helper_socket,
            "helper_operations": self.helper_operations,
            "enrollment_token": "<file>",
        })
    }

    /// Bounded exponential backoff with deterministic jitter from the clock.
    pub fn reconnect_delay(&self, attempt: u32) -> std::time::Duration {
        let exponent = attempt.min(16);
        let capped = self
            .reconnect_initial_ms
            .saturating_mul(1u64 << exponent)
            .min(self.reconnect_max_ms);
        let jitter_window = (capped / 4).max(1);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.subsec_nanos() as u64)
            .unwrap_or(0);
        std::time::Duration::from_millis(capped + nanos % jitter_window)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let unique = NEXT.fetch_add(1, Ordering::Relaxed);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "agent-config-test-{}-{nanos}-{unique}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn document() -> Value {
        json!({
            "schema_version": 1,
            "agent_id": "agent-1",
            "tenant_id": "tenant-a",
            "host_id": "host-1",
            "environment": "prod",
            "control_endpoint": "https://control.example.invalid:7443",
            "ca_file": "/etc/ops-agent/ca.pem",
            "certificate_file": "/etc/ops-agent/agent.pem",
            "private_key_file": "/etc/ops-agent/agent.key",
            "enrollment_token_file": "/etc/ops-agent/enrollment.token",
            "trusted_grant_key_id": "key-1",
            "trusted_grant_public_key_hex": "ab".repeat(32),
            "max_concurrent_jobs": 4,
            "max_results_per_session": 100,
            "heartbeat_interval_ms": 5_000,
            "reconnect_initial_ms": 500,
            "reconnect_max_ms": 30_000,
            "log_level": "info",
            "diagnostics": ["host.cpu.inspect", "host.memory.inspect"]
        })
    }

    fn write(dir: &TempDir, value: &Value) -> PathBuf {
        let path = dir.0.join("agent.json");
        std::fs::write(&path, serde_json::to_vec(value).expect("json")).expect("write");
        path
    }

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn a_valid_document_loads_and_summarizes_without_secrets() {
        let dir = TempDir::new();
        let path = write(&dir, &document());
        let config = AgentConfig::load(&path, &env(&[])).expect("load");
        assert_eq!(config.agent_id, "agent-1");
        assert_eq!(config.max_concurrent_jobs, 4);
        assert!(config.service_reporting);
        assert!(config.helper_socket.is_none());
        let summary = config.summary().to_string();
        assert!(summary.contains("host.memory.inspect"));
        assert!(!summary.contains("enr_"));
    }

    #[test]
    fn helper_operations_require_a_socket_and_are_mutating_only() {
        let dir = TempDir::new();
        let mut value = document();
        value["helper_socket"] = json!("/run/ops-helper/helper.sock");
        value["helper_operations"] = json!(["service.restart"]);
        let config = AgentConfig::load(write(&dir, &value), &env(&[])).expect("load");
        assert_eq!(config.helper_operations, ["service.restart"]);

        // A read-only operation is not a helper-backed capability.
        let mut value = document();
        value["helper_socket"] = json!("/run/ops-helper/helper.sock");
        value["helper_operations"] = json!(["host.uptime.inspect"]);
        assert_eq!(
            AgentConfig::load(write(&dir, &value), &env(&[]))
                .unwrap_err()
                .code(),
            "config_invalid_field"
        );

        let mut value = document();
        value["helper_socket"] = json!("/run/ops-helper/helper.sock");
        value["helper_operations"] = json!(["service.restart", "service.restart"]);
        assert_eq!(
            AgentConfig::load(write(&dir, &value), &env(&[]))
                .unwrap_err()
                .code(),
            "config_invalid_field"
        );
    }

    #[test]
    fn the_helper_socket_is_optional_absolute_and_overridable() {
        let dir = TempDir::new();
        let mut value = document();
        value["helper_socket"] = json!("/run/ops-helper/helper.sock");
        let config = AgentConfig::load(write(&dir, &value), &env(&[])).expect("load");
        assert_eq!(
            config.helper_socket.as_deref(),
            Some("/run/ops-helper/helper.sock")
        );

        let overridden = env(&[("OPS_AGENT_HELPER_SOCKET", "/run/other/helper.sock")]);
        let config = AgentConfig::load(write(&dir, &value), &overridden).expect("load");
        assert_eq!(
            config.helper_socket.as_deref(),
            Some("/run/other/helper.sock")
        );
    }

    #[test]
    fn environment_overrides_are_allowlisted_and_typed() {
        let dir = TempDir::new();
        let path = write(&dir, &document());
        let overrides = env(&[
            ("OPS_AGENT_AGENT_ID", "agent-2"),
            ("OPS_AGENT_MAX_CONCURRENT_JOBS", "8"),
            ("OPS_AGENT_LOG_LEVEL", "debug"),
        ]);
        let config = AgentConfig::load(&path, &overrides).expect("load");
        assert_eq!(config.agent_id, "agent-2");
        assert_eq!(config.max_concurrent_jobs, 8);
        assert_eq!(config.log_level, LogLevel::Debug);

        let bad = env(&[("OPS_AGENT_MAX_CONCURRENT_JOBS", "not-a-number")]);
        assert_eq!(
            AgentConfig::load(&path, &bad).unwrap_err().code(),
            "config_invalid_field"
        );
    }

    #[test]
    fn unknown_and_missing_fields_fail_closed() {
        let dir = TempDir::new();
        let mut value = document();
        value["unexpected"] = json!(true);
        let error = AgentConfig::load(write(&dir, &value), &env(&[])).unwrap_err();
        assert_eq!(error.code(), "config_json_invalid");

        let mut value = document();
        value.as_object_mut().expect("object").remove("agent_id");
        let error = AgentConfig::load(write(&dir, &value), &env(&[])).unwrap_err();
        assert_eq!(error.code(), "config_json_invalid");
    }

    #[test]
    fn schema_and_field_validation_are_strict() {
        let dir = TempDir::new();
        let cases: Vec<(Value, &str)> = vec![
            (json!(2), "schema_version"),
            (json!(""), "agent_id"),
            (json!("http://insecure.example"), "control_endpoint"),
            (json!("AB".repeat(32)), "trusted_grant_public_key_hex"),
            (json!(0), "max_concurrent_jobs"),
            (json!(33), "max_concurrent_jobs"),
            (json!(0), "max_results_per_session"),
            (json!(10), "heartbeat_interval_ms"),
            (json!(0), "reconnect_initial_ms"),
            (json!(300_001), "reconnect_max_ms"),
            (json!(["service.restart"]), "diagnostics"),
            (json!([]), "diagnostics"),
            (json!(["host.unknown.inspect"]), "diagnostics"),
            (json!("relative/helper.sock"), "helper_socket"),
            (json!(""), "helper_socket"),
            (json!(["service.restart"]), "helper_operations"),
        ];
        for (replacement, field) in cases {
            let mut value = document();
            value[field] = replacement;
            let error = AgentConfig::load(write(&dir, &value), &env(&[])).unwrap_err();
            assert_eq!(
                error.code(),
                if field == "schema_version" {
                    "config_schema_unsupported"
                } else {
                    "config_invalid_field"
                },
                "field {field}: {error:?}"
            );
        }
        let mut value = document();
        value["trusted_grant_key_id"] = json!("");
        let error = AgentConfig::load(write(&dir, &value), &env(&[])).unwrap_err();
        assert_eq!(error.code(), "config_invalid_field");
    }

    #[test]
    fn oversized_and_malformed_files_are_rejected() {
        let dir = TempDir::new();
        let path = dir.0.join("big.json");
        std::fs::write(&path, vec![b' '; MAX_CONFIG_BYTES + 1]).expect("write");
        assert_eq!(
            AgentConfig::load(&path, &env(&[])).unwrap_err().code(),
            "config_too_large"
        );

        let path = dir.0.join("bad.json");
        std::fs::write(&path, b"not json").expect("write");
        assert_eq!(
            AgentConfig::load(&path, &env(&[])).unwrap_err().code(),
            "config_json_invalid"
        );

        assert_eq!(
            AgentConfig::load(dir.0.join("missing.json"), &env(&[]))
                .unwrap_err()
                .code(),
            "config_io_error"
        );
    }

    #[test]
    fn the_enrollment_token_is_read_separately_and_redacted() {
        let dir = TempDir::new();
        let path = dir.0.join("enrollment.token");
        let token = format!("enr_{}", "a".repeat(64));
        std::fs::write(&path, format!("{token}\n")).expect("write");
        let secret = load_enrollment_token(&path).expect("token");
        assert_eq!(secret.expose_secret(), token);
        let rendered = format!("{secret:?}");
        assert!(!rendered.contains(&token));
        assert!(rendered.contains("redacted"));

        std::fs::write(&path, b"not-a-token").expect("write");
        assert_eq!(
            load_enrollment_token(&path).unwrap_err().code(),
            "config_token_invalid"
        );
        assert_eq!(
            load_enrollment_token(dir.0.join("missing"))
                .unwrap_err()
                .code(),
            "config_token_unavailable"
        );
    }

    #[test]
    fn reconnect_backoff_is_bounded_and_capped() {
        let dir = TempDir::new();
        let path = write(&dir, &document());
        let config = AgentConfig::load(&path, &env(&[])).expect("load");
        for attempt in 0..32 {
            let delay = config.reconnect_delay(attempt).as_millis() as u64;
            assert!(delay >= config.reconnect_initial_ms);
            assert!(delay < config.reconnect_max_ms + config.reconnect_max_ms / 4 + 1);
        }
        assert!(config.reconnect_delay(31) >= config.reconnect_delay(0));
    }
}
