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
    AgentError, AgentHello, AgentMessage, Capabilities, ContainerReport, Heartbeat, HeartbeatAck,
    JobAssignment, JobCancellation, JobCancellationAck, JobProgress, JobResult, JobResultAck,
    RegisteredServiceReport, ResultStatus, ResumeHello, ServerError, ServerHello, ServerMessage,
    ServiceHealthCheck, ServiceHealthReport, ServiceInstanceReport, ServiceInventoryReport,
    ServiceLogLine, ServiceLogsReport, ServiceMetricSample, ServiceMetricsReport, ServicePressure,
    SystemdUnitReport,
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
pub const MAX_SERVICE_METRICS: usize = 1_024;
pub const MAX_SERVICE_HEALTH_CHECKS: usize = 256;
pub const MAX_SERVICE_LISTENING_PORTS: usize = 64;
pub const MAX_SERVICE_LOG_LINES: usize = 128;
pub const MAX_SERVICE_LOG_CHARS: usize = 400;
pub const MAX_SYSTEMD_UNITS: usize = 512;
pub const MAX_CONTAINERS: usize = 128;
pub const MAX_REGISTERED_SERVICES: usize = 256;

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
        if instance.vsz_kib > 1 << 50
            || instance.io_read_bytes > 1 << 50
            || instance.io_write_bytes > 1 << 50
        {
            return Err(ContractError::InvalidField("service_io"));
        }
        if instance.listening_ports.len() > MAX_SERVICE_LISTENING_PORTS
            || instance.listening_ports.contains(&0)
        {
            return Err(ContractError::InvalidField("listening_ports"));
        }
        if let Some(pressure) = &instance.pressure {
            validate_pressure(pressure)?;
        }
        if !instance.container_id.is_empty()
            && (instance.container_id.chars().count() > 128
                || instance.container_id.chars().any(char::is_control))
        {
            return Err(ContractError::InvalidField("container_id"));
        }
    }
    if report.systemd_units.len() > MAX_SYSTEMD_UNITS {
        return Err(ContractError::InvalidField("systemd_units"));
    }
    for unit in &report.systemd_units {
        validate_service_text(&unit.unit, "unit")?;
        if unit.description.chars().count() > MAX_SERVICE_TEXT_CHARS
            || unit.description.chars().any(char::is_control)
        {
            return Err(ContractError::InvalidField("description"));
        }
        if unit.state.chars().count() > 32 || unit.state.chars().any(char::is_control) {
            return Err(ContractError::InvalidField("unit_state"));
        }
    }
    if report.containers.len() > MAX_CONTAINERS {
        return Err(ContractError::InvalidField("containers"));
    }
    for container in &report.containers {
        validate_service_text(&container.container_id, "container_id")?;
        validate_service_text(&container.service_id, "service_id")?;
        for value in [&container.name, &container.image, &container.state] {
            if value.chars().count() > MAX_SERVICE_TEXT_CHARS || value.chars().any(char::is_control)
            {
                return Err(ContractError::InvalidField("container_text"));
            }
        }
    }
    if report.registered_services.len() > MAX_REGISTERED_SERVICES {
        return Err(ContractError::InvalidField("registered_services"));
    }
    for service in &report.registered_services {
        validate_service_text(&service.service_id, "service_id")?;
        validate_service_text(&service.display_name, "display_name")?;
        if service.description.chars().count() > MAX_SERVICE_TEXT_CHARS
            || service.description.chars().any(char::is_control)
        {
            return Err(ContractError::InvalidField("description"));
        }
    }
    Ok(())
}

/// Validate one bounded metrics batch from an agent.
pub fn validate_service_metrics(report: &ServiceMetricsReport) -> Result<(), ContractError> {
    if report.samples.len() > MAX_SERVICE_METRICS {
        return Err(ContractError::InvalidField("service_metrics"));
    }
    for sample in &report.samples {
        validate_service_text(&sample.service_id, "service_id")?;
        validate_service_text(&sample.instance_id, "instance_id")?;
        if sample.pid == 0 || sample.sampled_at_unix_ms == 0 {
            return Err(ContractError::InvalidField("service_metric"));
        }
        if let Some(cpu) = sample.cpu_percent
            && (!cpu.is_finite() || cpu < 0.0 || cpu > 100.0 * 1024.0)
        {
            return Err(ContractError::InvalidField("cpu_percent"));
        }
        if sample.rss_kib.unwrap_or(0) > 1 << 40
            || sample.vsz_kib.unwrap_or(0) > 1 << 50
            || sample.io_read_bytes.unwrap_or(0) > 1 << 50
            || sample.io_write_bytes.unwrap_or(0) > 1 << 50
        {
            return Err(ContractError::InvalidField("service_metric"));
        }
        if let Some(threads) = sample.threads
            && (threads == 0 || threads > 65_536)
        {
            return Err(ContractError::InvalidField("threads"));
        }
        if sample.fd_count.unwrap_or(0) > 1_000_000 {
            return Err(ContractError::InvalidField("fd_count"));
        }
        if let Some(pressure) = &sample.pressure {
            validate_pressure(pressure)?;
        }
    }
    Ok(())
}

/// Validate one bounded health report from an agent.
pub fn validate_service_health(report: &ServiceHealthReport) -> Result<(), ContractError> {
    if report.checks.len() > MAX_SERVICE_HEALTH_CHECKS {
        return Err(ContractError::InvalidField("service_health"));
    }
    for check in &report.checks {
        validate_service_text(&check.check_id, "check_id")?;
        validate_service_text(&check.service_id, "service_id")?;
        if !matches!(check.status.as_str(), "unknown" | "up" | "down") {
            return Err(ContractError::InvalidField("status"));
        }
        if check.consecutive_failures > 1_000_000 || check.consecutive_successes > 1_000_000 {
            return Err(ContractError::InvalidField("consecutive"));
        }
        if check.latency_ms > 24 * 60 * 60 * 1_000 {
            return Err(ContractError::InvalidField("latency_ms"));
        }
        if let Some(status) = check.status_code
            && !(100..=599).contains(&status)
        {
            return Err(ContractError::InvalidField("status_code"));
        }
        if check.error_code.chars().count() > MAX_ERROR_CODE_CHARS
            || check.error_code.chars().any(char::is_control)
        {
            return Err(ContractError::InvalidField("error_code"));
        }
    }
    Ok(())
}

/// Validate one bounded log batch from an agent.
pub fn validate_service_logs(report: &ServiceLogsReport) -> Result<(), ContractError> {
    if report.lines.len() > MAX_SERVICE_LOG_LINES {
        return Err(ContractError::InvalidField("service_logs"));
    }
    for line in &report.lines {
        validate_service_text(&line.service_id, "service_id")?;
        validate_service_text(&line.source, "source")?;
        if line.source.contains('/') || line.source.contains('\\') || line.source == ".." {
            return Err(ContractError::InvalidField("source"));
        }
        if line.observed_at_unix_ms == 0 {
            return Err(ContractError::InvalidField("observed_at_unix_ms"));
        }
        if line.line.chars().count() > MAX_SERVICE_LOG_CHARS
            || line
                .line
                .chars()
                .any(|character| character.is_control() && character != '\t')
        {
            return Err(ContractError::InvalidField("line"));
        }
    }
    Ok(())
}

fn validate_pressure(pressure: &ServicePressure) -> Result<(), ContractError> {
    for value in [
        pressure.cpu_some_avg10,
        pressure.memory_some_avg10,
        pressure.io_some_avg10,
    ] {
        if let Some(value) = value
            && (!value.is_finite() || value < 0.0 || value > 100.0 * 1_000.0)
        {
            return Err(ContractError::InvalidField("pressure"));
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
    fn sample(service_id: &str) -> ServiceMetricSample {
        ServiceMetricSample {
            service_id: service_id.to_owned(),
            instance_id: "inst-1".to_owned(),
            pid: 10,
            sampled_at_unix_ms: 1_000,
            cpu_percent: Some(1.0),
            rss_kib: Some(1_024),
            threads: Some(4),
            fd_count: Some(3),
            uptime_ms: Some(5_000),
            vsz_kib: Some(2_048),
            io_read_bytes: Some(10),
            io_write_bytes: Some(20),
            pressure: Some(ServicePressure {
                cpu_some_avg10: Some(0.5),
                memory_some_avg10: Some(1.0),
                io_some_avg10: None,
            }),
        }
    }

    #[test]
    fn service_inventory_metadata_is_validated() {
        let report = ServiceInventoryReport {
            generated_at_unix_ms: 1_000,
            truncated: false,
            instances: Vec::new(),
            systemd_units: vec![SystemdUnitReport {
                unit: "worker.service".to_owned(),
                description: "Worker".to_owned(),
                state: "active".to_owned(),
                instances: 1,
            }],
            containers: vec![ContainerReport {
                container_id: "0123456789ab".to_owned(),
                service_id: "container:0123456789ab".to_owned(),
                name: "payments".to_owned(),
                image: "example/payments:1".to_owned(),
                state: "running".to_owned(),
            }],
            registered_services: vec![RegisteredServiceReport {
                service_id: "logical:payments".to_owned(),
                display_name: "Payments".to_owned(),
                description: String::new(),
            }],
        };
        assert!(validate_service_inventory(&report).is_ok());

        let mut too_many = report.clone();
        too_many.containers = (0..=MAX_CONTAINERS)
            .map(|index| ContainerReport {
                container_id: format!("{index:012x}"),
                service_id: format!("container:{index:012x}"),
                name: String::new(),
                image: String::new(),
                state: String::new(),
            })
            .collect();
        assert!(matches!(
            validate_service_inventory(&too_many),
            Err(ContractError::InvalidField("containers"))
        ));
    }

    #[test]
    fn service_metrics_are_bounded_and_finite() {
        let report = ServiceMetricsReport {
            samples: vec![sample("unit:worker")],
        };
        assert!(validate_service_metrics(&report).is_ok());

        let mut nan = report.clone();
        nan.samples[0].cpu_percent = Some(f64::NAN);
        assert!(matches!(
            validate_service_metrics(&nan),
            Err(ContractError::InvalidField("cpu_percent"))
        ));

        let mut bad_pressure = report.clone();
        bad_pressure.samples[0].pressure = Some(ServicePressure {
            cpu_some_avg10: Some(-1.0),
            memory_some_avg10: None,
            io_some_avg10: None,
        });
        assert!(matches!(
            validate_service_metrics(&bad_pressure),
            Err(ContractError::InvalidField("pressure"))
        ));

        let too_many = ServiceMetricsReport {
            samples: (0..=MAX_SERVICE_METRICS)
                .map(|_| sample("unit:worker"))
                .collect(),
        };
        assert!(matches!(
            validate_service_metrics(&too_many),
            Err(ContractError::InvalidField("service_metrics"))
        ));
    }

    #[test]
    fn service_health_is_bounded_and_closed() {
        let report = ServiceHealthReport {
            checks: vec![ServiceHealthCheck {
                check_id: "tcp".to_owned(),
                service_id: "unit:worker".to_owned(),
                status: "up".to_owned(),
                consecutive_failures: 0,
                consecutive_successes: 2,
                last_success: true,
                latency_ms: 4,
                status_code: Some(200),
                error_code: String::new(),
                observed_at_unix_ms: 1_000,
            }],
        };
        assert!(validate_service_health(&report).is_ok());

        let mut bad_status = report.clone();
        bad_status.checks[0].status = "maybe".to_owned();
        assert!(matches!(
            validate_service_health(&bad_status),
            Err(ContractError::InvalidField("status"))
        ));

        let mut bad_code = report.clone();
        bad_code.checks[0].status_code = Some(42);
        assert!(matches!(
            validate_service_health(&bad_code),
            Err(ContractError::InvalidField("status_code"))
        ));
    }

    #[test]
    fn service_logs_reject_paths_and_oversized_lines() {
        let report = ServiceLogsReport {
            lines: vec![ServiceLogLine {
                service_id: "unit:worker".to_owned(),
                source: "worker.log".to_owned(),
                observed_at_unix_ms: 1_000,
                line: "started worker".to_owned(),
            }],
        };
        assert!(validate_service_logs(&report).is_ok());

        let mut path = report.clone();
        path.lines[0].source = "/var/log/worker.log".to_owned();
        assert!(matches!(
            validate_service_logs(&path),
            Err(ContractError::InvalidField("source"))
        ));

        let mut long = report.clone();
        long.lines[0].line = "x".repeat(MAX_SERVICE_LOG_CHARS + 1);
        assert!(matches!(
            validate_service_logs(&long),
            Err(ContractError::InvalidField("line"))
        ));

        let too_many = ServiceLogsReport {
            lines: (0..=MAX_SERVICE_LOG_LINES)
                .map(|_| report.lines[0].clone())
                .collect(),
        };
        assert!(matches!(
            validate_service_logs(&too_many),
            Err(ContractError::InvalidField("service_logs"))
        ));
    }
}
