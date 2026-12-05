//! Versioned Protobuf contracts and bounded framing for the agent transport.
//!
//! Wire messages are Protobuf `agent.v1` envelopes. Protobuf ignores unknown
//! fields, so the application must validate [`PROTOCOL_VERSION`] explicitly
//! rather than relying on the codec to reject a newer or older peer.

#[allow(clippy::all)]
pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/agent.v1.rs"));
}

use prost::Message;

pub use v1::{
    AgentError, AgentHello, AgentMessage, Capabilities, Heartbeat, HeartbeatAck, JobAssignment,
    JobCancellation, JobCancellationAck, JobProgress, JobResult, JobResultAck, ResultStatus,
    ResumeHello, ServerError, ServerHello, ServerMessage, ServiceInstanceReport,
    ServiceInventoryReport,
};

/// The only wire protocol version this build implements.
pub const PROTOCOL_VERSION: u32 = 1;

/// Upper bound on one encoded envelope.
///
/// The largest accepted R0 result is 64 KiB, so 1 MiB leaves room for Protobuf
/// framing without allowing an unbounded allocation from a hostile peer.
pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

pub const MAX_ID_CHARS: usize = 128;
pub const MAX_NONCE_CHARS: usize = 128;
pub const MAX_ENROLLMENT_TOKEN_CHARS: usize = 128;
pub const MAX_SESSION_TOKEN_CHARS: usize = 128;
pub const MAX_ERROR_CODE_CHARS: usize = 64;
pub const MAX_ERROR_MESSAGE_CHARS: usize = 512;
pub const MAX_CAPABILITIES: usize = 32;
pub const MAX_SERVICE_REPORTS: usize = 256;
pub const MAX_SERVICE_INSTANCES: usize = 64;
pub const MAX_SERVICE_TEXT_CHARS: usize = 512;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ContractError {
    #[error("protocol version {0} is not supported; expected {PROTOCOL_VERSION}")]
    UnsupportedProtocolVersion(u32),
    #[error("encoded message is {0} bytes, above the {MAX_MESSAGE_BYTES}-byte bound")]
    MessageTooLarge(usize),
    #[error("message could not be decoded: {0}")]
    Decode(String),
    #[error("message envelope has no body")]
    MissingBody,
    #[error("invalid field: {0}")]
    InvalidField(&'static str),
    #[error("session is not active")]
    SessionInactive,
}

/// Validate a peer's advertised protocol version.
pub fn validate_protocol_version(version: u32) -> Result<(), ContractError> {
    if version == PROTOCOL_VERSION {
        Ok(())
    } else {
        Err(ContractError::UnsupportedProtocolVersion(version))
    }
}

/// Decode one bounded `AgentMessage`.
pub fn decode_agent_message(bytes: &[u8]) -> Result<AgentMessage, ContractError> {
    if bytes.len() > MAX_MESSAGE_BYTES {
        return Err(ContractError::MessageTooLarge(bytes.len()));
    }
    AgentMessage::decode(bytes).map_err(|error| ContractError::Decode(error.to_string()))
}

/// Encode one `AgentMessage` after enforcing the output bound.
pub fn encode_agent_message(message: &AgentMessage) -> Result<Vec<u8>, ContractError> {
    let encoded = message.encode_to_vec();
    if encoded.len() > MAX_MESSAGE_BYTES {
        return Err(ContractError::MessageTooLarge(encoded.len()));
    }
    Ok(encoded)
}

/// Decode one bounded `ServerMessage`.
pub fn decode_server_message(bytes: &[u8]) -> Result<ServerMessage, ContractError> {
    if bytes.len() > MAX_MESSAGE_BYTES {
        return Err(ContractError::MessageTooLarge(bytes.len()));
    }
    ServerMessage::decode(bytes).map_err(|error| ContractError::Decode(error.to_string()))
}

/// Encode one `ServerMessage` after enforcing the output bound.
pub fn encode_server_message(message: &ServerMessage) -> Result<Vec<u8>, ContractError> {
    let encoded = message.encode_to_vec();
    if encoded.len() > MAX_MESSAGE_BYTES {
        return Err(ContractError::MessageTooLarge(encoded.len()));
    }
    Ok(encoded)
}

/// Validate an identifier or capability string carried over the wire.
pub fn validate_id(value: &str, field: &'static str) -> Result<(), ContractError> {
    if value.trim().is_empty()
        || value.chars().count() > MAX_ID_CHARS
        || value.chars().any(char::is_control)
    {
        return Err(ContractError::InvalidField(field));
    }
    Ok(())
}

/// Validate a replay nonce. Nonces are opaque bounded printable strings.
pub fn validate_nonce(value: &str) -> Result<(), ContractError> {
    if value.is_empty()
        || value.chars().count() > MAX_NONCE_CHARS
        || value.chars().any(char::is_control)
    {
        return Err(ContractError::InvalidField("nonce"));
    }
    Ok(())
}

/// Validate a bounded machine error code (`snake_case`, digits, `-`, `.`).
pub fn validate_error_code(value: &str, field: &'static str) -> Result<(), ContractError> {
    if value.is_empty()
        || value.len() > MAX_ERROR_CODE_CHARS
        || !value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-' | b'.')
        })
    {
        return Err(ContractError::InvalidField(field));
    }
    Ok(())
}

/// Validate a bounded, already-redacted human/machine message.
pub fn validate_message(value: &str, field: &'static str) -> Result<(), ContractError> {
    if value.chars().count() > MAX_ERROR_MESSAGE_CHARS || value.chars().any(char::is_control) {
        return Err(ContractError::InvalidField(field));
    }
    Ok(())
}

/// Validate a capability list: bounded count and stable lowercase IDs.
pub fn validate_capabilities(capabilities: &[String]) -> Result<(), ContractError> {
    if capabilities.len() > MAX_CAPABILITIES {
        return Err(ContractError::InvalidField("capabilities"));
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
            return Err(ContractError::InvalidField("capability"));
        }
    }
    Ok(())
}

/// Validate a bounded service inventory report from an agent.
///
/// The report is inventory data, never an instruction. Text fields must be
/// bounded and free of control characters, counts are capped, and CPU values
/// must be finite and non-negative.
pub fn validate_service_inventory(report: &ServiceInventoryReport) -> Result<(), ContractError> {
    if report.generated_at_unix_ms == 0 {
        return Err(ContractError::InvalidField("generated_at_unix_ms"));
    }
    if report.instances.len() > MAX_SERVICE_REPORTS {
        return Err(ContractError::InvalidField("service_inventory"));
    }
    for instance in &report.instances {
        validate_service_text(&instance.service_id, "service_id")?;
        validate_service_text(&instance.instance_id, "instance_id")?;
        validate_service_text(&instance.name, "name")?;
        if instance.pid == 0 {
            return Err(ContractError::InvalidField("pid"));
        }
        if instance.cgroup.chars().count() > MAX_SERVICE_TEXT_CHARS
            || instance.cgroup.chars().any(char::is_control)
        {
            return Err(ContractError::InvalidField("cgroup"));
        }
        if instance.executable.chars().count() > MAX_SERVICE_TEXT_CHARS
            || instance.executable.chars().any(char::is_control)
        {
            return Err(ContractError::InvalidField("executable"));
        }
        if instance.state.chars().count() > 32 || instance.state.chars().any(char::is_control) {
            return Err(ContractError::InvalidField("state"));
        }
        if instance.threads == 0 || instance.threads > 65_536 {
            return Err(ContractError::InvalidField("threads"));
        }
        if instance.fd_count > 1_000_000 {
            return Err(ContractError::InvalidField("fd_count"));
        }
        if let Some(cpu) = instance.cpu_percent
            && (!cpu.is_finite() || cpu < 0.0 || cpu > 100.0 * 1024.0)
        {
            return Err(ContractError::InvalidField("cpu_percent"));
        }
    }
    Ok(())
}

fn validate_service_text(value: &str, field: &'static str) -> Result<(), ContractError> {
    if value.is_empty() || value.chars().count() > 128 || value.chars().any(char::is_control) {
        return Err(ContractError::InvalidField(field));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello() -> AgentMessage {
        AgentMessage {
            protocol_version: PROTOCOL_VERSION,
            body: Some(v1::agent_message::Body::Hello(AgentHello {
                agent_id: "agent-1".to_owned(),
                tenant_id: "tenant-a".to_owned(),
                host_id: "host-1".to_owned(),
                environment: "prod".to_owned(),
                enrollment_token: "enr_secret".to_owned(),
                requested_capabilities: vec!["host.uptime.inspect".to_owned()],
                nonce: "nonce-1".to_owned(),
                sent_at_unix_ms: 1_000,
            })),
        }
    }

    #[test]
    fn agent_envelope_round_trips() {
        let message = hello();
        let encoded = encode_agent_message(&message).expect("encode");
        let decoded = decode_agent_message(&encoded).expect("decode");
        assert_eq!(decoded, message);
    }

    #[test]
    fn server_envelope_round_trips() {
        let message = ServerMessage {
            protocol_version: PROTOCOL_VERSION,
            body: Some(v1::server_message::Body::Hello(ServerHello {
                session_id: "ses_1".to_owned(),
                tenant_id: "tenant-a".to_owned(),
                host_id: "host-1".to_owned(),
                environment: "prod".to_owned(),
                granted_capabilities: vec!["host.uptime.inspect".to_owned()],
                server_time_unix_ms: 1_000,
                heartbeat_interval_ms: 15_000,
                session_expires_at_unix_ms: 100_000,
                server_nonce: "server-nonce".to_owned(),
                denial_code: String::new(),
                session_resume_token: "sres_resume".to_owned(),
                resumed: false,
            })),
        };
        let encoded = encode_server_message(&message).expect("encode");
        let decoded = decode_server_message(&encoded).expect("decode");
        assert_eq!(decoded, message);
    }

    #[test]
    fn resume_hello_round_trips() {
        let message = AgentMessage {
            protocol_version: PROTOCOL_VERSION,
            body: Some(v1::agent_message::Body::Resume(ResumeHello {
                session_id: "ses_1".to_owned(),
                agent_id: "agent-1".to_owned(),
                tenant_id: "tenant-a".to_owned(),
                host_id: "host-1".to_owned(),
                environment: "prod".to_owned(),
                resume_token: "sres_secret".to_owned(),
                requested_capabilities: vec!["host.uptime.inspect".to_owned()],
                nonce: "resume-nonce".to_owned(),
                sent_at_unix_ms: 1_000,
            })),
        };
        let encoded = encode_agent_message(&message).expect("encode");
        let decoded = decode_agent_message(&encoded).expect("decode");
        assert_eq!(decoded, message);
    }

    #[test]
    fn protocol_versions_are_closed() {
        assert!(validate_protocol_version(PROTOCOL_VERSION).is_ok());
        assert_eq!(
            validate_protocol_version(0),
            Err(ContractError::UnsupportedProtocolVersion(0))
        );
        assert_eq!(
            validate_protocol_version(PROTOCOL_VERSION + 1),
            Err(ContractError::UnsupportedProtocolVersion(
                PROTOCOL_VERSION + 1
            ))
        );
    }

    #[test]
    fn oversized_frames_are_rejected_before_decode() {
        let bytes = vec![0u8; MAX_MESSAGE_BYTES + 1];
        assert_eq!(
            decode_agent_message(&bytes),
            Err(ContractError::MessageTooLarge(MAX_MESSAGE_BYTES + 1))
        );
        assert_eq!(
            decode_server_message(&bytes),
            Err(ContractError::MessageTooLarge(MAX_MESSAGE_BYTES + 1))
        );
    }

    #[test]
    fn malformed_frames_fail_closed() {
        // A truncated varint/tag is not a valid envelope.
        assert!(matches!(
            decode_agent_message(&[0xff, 0xff, 0xff]),
            Err(ContractError::Decode(_))
        ));
    }

    #[test]
    fn field_validation_is_bounded() {
        assert!(validate_id("host-1", "host_id").is_ok());
        assert!(validate_id(" ", "host_id").is_err());
        assert!(validate_nonce("nonce-1").is_ok());
        assert!(validate_nonce("").is_err());
        assert!(validate_error_code("timeout", "error_code").is_ok());
        assert!(validate_error_code("Timeout!", "error_code").is_err());
        assert!(validate_message("bounded", "message").is_ok());
        assert!(validate_message("line\nbreak", "message").is_err());
        assert!(validate_capabilities(&["host.uptime.inspect".to_owned()]).is_ok());
        assert!(validate_capabilities(&["UPPER".to_owned()]).is_err());
    }
}
