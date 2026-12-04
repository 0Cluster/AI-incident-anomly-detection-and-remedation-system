//! Versioned, typed contracts shared by the agent, policy, and diagnostics layers.
//!
//! The protocol deliberately contains no generic command, shell, or SQL operation.
//! A request can name only a registered operation from [`OperationId`].

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const PROTOCOL_VERSION: u32 = 1;
pub const MAX_REQUEST_ID_CHARS: usize = 128;

/// Risk classes from the platform specification. Only `R0` is executable by the
/// unprivileged local agent in this increment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RiskClass {
    #[serde(rename = "R0")]
    R0,
    #[serde(rename = "R1")]
    R1,
    #[serde(rename = "R2")]
    R2,
    #[serde(rename = "R3")]
    R3,
    #[serde(rename = "R4")]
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

    pub const fn rank(self) -> u8 {
        match self {
            Self::R0 => 0,
            Self::R1 => 1,
            Self::R2 => 2,
            Self::R3 => 3,
            Self::R4 => 4,
        }
    }
}

impl fmt::Display for RiskClass {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The only operations this agent build understands. Names are stable wire IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum OperationId {
    #[serde(rename = "host.cpu.inspect")]
    HostCpuInspect,
    #[serde(rename = "host.memory.inspect")]
    HostMemoryInspect,
    #[serde(rename = "host.disk.inspect")]
    HostDiskInspect,
    #[serde(rename = "host.filesystem.inspect")]
    HostFilesystemInspect,
    #[serde(rename = "host.network.inspect")]
    HostNetworkInspect,
    #[serde(rename = "host.uptime.inspect")]
    HostUptimeInspect,
}

impl OperationId {
    pub const ALL: [Self; 6] = [
        Self::HostCpuInspect,
        Self::HostMemoryInspect,
        Self::HostDiskInspect,
        Self::HostFilesystemInspect,
        Self::HostNetworkInspect,
        Self::HostUptimeInspect,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HostCpuInspect => "host.cpu.inspect",
            Self::HostMemoryInspect => "host.memory.inspect",
            Self::HostDiskInspect => "host.disk.inspect",
            Self::HostFilesystemInspect => "host.filesystem.inspect",
            Self::HostNetworkInspect => "host.network.inspect",
            Self::HostUptimeInspect => "host.uptime.inspect",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "host.cpu.inspect" => Some(Self::HostCpuInspect),
            "host.memory.inspect" => Some(Self::HostMemoryInspect),
            "host.disk.inspect" => Some(Self::HostDiskInspect),
            "host.filesystem.inspect" => Some(Self::HostFilesystemInspect),
            "host.network.inspect" => Some(Self::HostNetworkInspect),
            "host.uptime.inspect" => Some(Self::HostUptimeInspect),
            _ => None,
        }
    }

    pub const fn spec(self) -> OperationSpec {
        let (description, verification) = match self {
            Self::HostCpuInspect => (
                "Read the host load averages and logical CPU count.",
                "Re-read /proc/loadavg and compare the observation timestamp.",
            ),
            Self::HostMemoryInspect => (
                "Read bounded /proc/meminfo memory counters in KiB.",
                "Re-read /proc/meminfo and compare the observation timestamp.",
            ),
            Self::HostDiskInspect => (
                "Read root filesystem capacity with statvfs.",
                "Re-read statvfs and compare the observation timestamp.",
            ),
            Self::HostFilesystemInspect => (
                "Read a bounded list of mounted filesystems from /proc/mounts.",
                "Re-read /proc/mounts and compare the observation timestamp.",
            ),
            Self::HostNetworkInspect => (
                "Read bounded per-interface counters from /proc/net/dev.",
                "Re-read /proc/net/dev and compare the observation timestamp.",
            ),
            Self::HostUptimeInspect => (
                "Read host uptime and idle time from /proc/uptime.",
                "Re-read /proc/uptime and compare the observation timestamp.",
            ),
        };

        OperationSpec {
            id: self.as_str(),
            version: 1,
            risk_class: RiskClass::R0,
            description,
            timeout_ms: 2_000,
            max_output_bytes: 65_536,
            idempotent: true,
            approval_required: false,
            verification,
        }
    }

    /// R0 host diagnostics intentionally accept no arguments. Future operations
    /// must add explicit, typed validation instead of widening this function.
    pub fn validate_arguments(self, arguments: &Value) -> Result<(), OperationError> {
        match arguments {
            Value::Object(map) if map.is_empty() => Ok(()),
            Value::Object(_) => Err(OperationError::new(
                ErrorCode::InvalidArguments,
                "this operation accepts no arguments",
            )),
            _ => Err(OperationError::new(
                ErrorCode::InvalidArguments,
                "arguments must be a JSON object",
            )),
        }
    }
}

impl fmt::Display for OperationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct OperationSpec {
    pub id: &'static str,
    pub version: u32,
    pub risk_class: RiskClass,
    pub description: &'static str,
    pub timeout_ms: u64,
    pub max_output_bytes: usize,
    pub idempotent: bool,
    pub approval_required: bool,
    pub verification: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationRequest {
    pub request_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    #[serde(default = "empty_object")]
    pub arguments: Value,
}

fn empty_object() -> Value {
    Value::Object(Default::default())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationStatus {
    Ok,
    Denied,
    InvalidArguments,
    Unsupported,
    Timeout,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    UnknownOperation,
    UnsupportedVersion,
    InvalidArguments,
    PolicyDenied,
    Timeout,
    ExecutionError,
    OutputTooLarge,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationError {
    pub code: ErrorCode,
    pub message: String,
}

impl OperationError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyDecisionKind {
    Allow,
    Deny,
    RequireApproval,
    RequireAdditionalEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyDecision {
    pub decision: PolicyDecisionKind,
    pub policy_version: String,
    pub reason: String,
    pub risk_class: Option<RiskClass>,
}

impl PolicyDecision {
    pub fn allow(
        policy_version: impl Into<String>,
        risk_class: RiskClass,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            decision: PolicyDecisionKind::Allow,
            policy_version: policy_version.into(),
            reason: reason.into(),
            risk_class: Some(risk_class),
        }
    }

    pub fn deny(
        policy_version: impl Into<String>,
        risk_class: Option<RiskClass>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            decision: PolicyDecisionKind::Deny,
            policy_version: policy_version.into(),
            reason: reason.into(),
            risk_class,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OperationResult {
    pub request_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub status: OperationStatus,
    pub policy: PolicyDecision,
    pub observed_at_unix_ms: u64,
    pub duration_ms: u64,
    pub data: Option<Value>,
    pub truncated: bool,
    pub error: Option<OperationError>,
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_names_round_trip() {
        for operation in OperationId::ALL {
            assert_eq!(OperationId::parse(operation.as_str()), Some(operation));
            assert_eq!(operation.spec().risk_class, RiskClass::R0);
            assert!(operation.spec().idempotent);
            assert!(!operation.spec().approval_required);
        }
    }

    #[test]
    fn unknown_operation_names_are_not_guessed() {
        assert_eq!(OperationId::parse("query_db"), None);
        assert_eq!(OperationId::parse("host.cpu"), None);
        assert_eq!(OperationId::parse("HOST.CPU.INSPECT"), None);
    }

    #[test]
    fn r0_operations_reject_every_argument_key() {
        for operation in OperationId::ALL {
            assert!(operation.validate_arguments(&serde_json::json!({})).is_ok());
            let error = operation
                .validate_arguments(&serde_json::json!({"sql": "SELECT 1"}))
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidArguments);
        }
    }

    #[test]
    fn request_defaults_arguments_to_empty_object() {
        let request: OperationRequest = serde_json::from_str(
            r#"{"request_id":"r1","operation_id":"host.uptime.inspect","operation_version":1}"#,
        )
        .expect("request");
        assert_eq!(request.arguments, serde_json::json!({}));
    }
}
