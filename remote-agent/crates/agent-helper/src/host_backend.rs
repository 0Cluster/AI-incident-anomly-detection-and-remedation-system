//! Bounded read-only host diagnostics backend for the privileged helper.
//!
//! Each operation maps to one fixed `/proc` source. Nothing here accepts a
//! path, command, or SQL fragment from the caller: the arguments are ignored
//! and the operation id selects the source. Reads are capped and the output is
//! a small summary, never the whole kernel file.

use std::io::Read as _;

use agent_protocol::{
    OperationId, OperationResult, OperationStatus, PolicyDecision, PolicyDecisionKind, RiskClass,
};
use serde_json::{Value, json};

use crate::{HelperBackend, HelperError, VerificationOutcome};

pub const MAX_SOURCE_BYTES: usize = 64 * 1024;
pub const MIN_SOURCE_BYTES: usize = 1_024;

/// Fixed filesystem roots the backend reads. A sandbox must allow exactly
/// these paths.
pub const READ_PATHS: [&str; 1] = ["/proc"];

#[derive(Debug, Clone)]
pub struct HostDiagnosticsBackend {
    max_source_bytes: usize,
}

impl Default for HostDiagnosticsBackend {
    fn default() -> Self {
        Self {
            max_source_bytes: 16 * 1024,
        }
    }
}

impl HostDiagnosticsBackend {
    pub fn new(max_source_bytes: usize) -> Result<Self, HelperError> {
        if !(MIN_SOURCE_BYTES..=MAX_SOURCE_BYTES).contains(&max_source_bytes) {
            return Err(HelperError::InvalidField("max_source_bytes"));
        }
        Ok(Self { max_source_bytes })
    }

    fn source(operation: OperationId) -> &'static str {
        match operation {
            OperationId::HostCpuInspect => "/proc/stat",
            OperationId::HostMemoryInspect => "/proc/meminfo",
            OperationId::HostDiskInspect => "/proc/diskstats",
            OperationId::HostFilesystemInspect => "/proc/mounts",
            OperationId::HostNetworkInspect => "/proc/net/dev",
            OperationId::HostUptimeInspect => "/proc/uptime",
            // Mutating operations are dispatched by the service-control
            // backend before this read-only source table is reached.
            OperationId::ServiceRestart => unreachable!("service restart is not a read"),
        }
    }

    fn summarise(operation: OperationId, content: &str) -> Value {
        match operation {
            OperationId::HostCpuInspect => {
                let aggregate = content.lines().next().unwrap_or("");
                let fields: Vec<&str> = aggregate.split_whitespace().collect();
                // cpu user nice system idle iowait irq softirq steal
                let numbers: Vec<u64> = fields
                    .iter()
                    .skip(1)
                    .take(8)
                    .filter_map(|field| field.parse().ok())
                    .collect();
                json!({
                    "label": fields.first().unwrap_or(&""),
                    "user": numbers.first().unwrap_or(&0),
                    "nice": numbers.get(1).unwrap_or(&0),
                    "system": numbers.get(2).unwrap_or(&0),
                    "idle": numbers.get(3).unwrap_or(&0),
                    "iowait": numbers.get(4).unwrap_or(&0),
                })
            }
            OperationId::HostMemoryInspect => {
                let mut total_kib = 0u64;
                let mut available_kib = 0u64;
                for line in content.lines().take(16) {
                    if let Some(value) = line.strip_prefix("MemTotal:") {
                        total_kib = value
                            .trim()
                            .trim_end_matches(" kB")
                            .trim()
                            .parse()
                            .unwrap_or(0);
                    } else if let Some(value) = line.strip_prefix("MemAvailable:") {
                        available_kib = value
                            .trim()
                            .trim_end_matches(" kB")
                            .trim()
                            .parse()
                            .unwrap_or(0);
                    }
                }
                json!({ "total_kib": total_kib, "available_kib": available_kib })
            }
            OperationId::HostDiskInspect => json!({
                "devices": content.lines().count(),
            }),
            OperationId::HostFilesystemInspect => json!({
                "mounts": content.lines().count(),
            }),
            OperationId::HostNetworkInspect => json!({
                "interfaces": content.lines().skip(2).count(),
            }),
            OperationId::HostUptimeInspect => {
                let seconds: f64 = content
                    .split_whitespace()
                    .next()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0.0);
                json!({ "uptime_seconds": seconds })
            }
            OperationId::ServiceRestart => unreachable!("service restart is not a read"),
        }
    }
}

/// Read at most `max` bytes from a fixed path; returns the text and whether it
/// was truncated.
fn read_bounded(path: &str, max: usize) -> Result<(String, bool), HelperError> {
    let file = std::fs::File::open(path)?;
    let mut bytes = Vec::with_capacity(1_024);
    file.take((max + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(HelperError::Io)?;
    let truncated = bytes.len() > max;
    bytes.truncate(max);
    let text = String::from_utf8_lossy(&bytes);
    // Keep only the first lines; a partial last line is dropped.
    let mut text = text.into_owned();
    if truncated && let Some(position) = text.rfind('\n') {
        text.truncate(position);
    }
    Ok((text, truncated))
}

impl HelperBackend for HostDiagnosticsBackend {
    fn execute(
        &mut self,
        request_id: &str,
        operation: OperationId,
        _arguments: &Value,
        now_ms: u64,
    ) -> Result<OperationResult, HelperError> {
        let started = std::time::Instant::now();
        let (content, truncated) = read_bounded(Self::source(operation), self.max_source_bytes)?;
        let data = Self::summarise(operation, &content);
        Ok(OperationResult {
            request_id: request_id.to_owned(),
            operation_id: operation.as_str().to_owned(),
            operation_version: operation.spec().version,
            status: OperationStatus::Ok,
            policy: PolicyDecision {
                decision: PolicyDecisionKind::Allow,
                policy_version: "helper-local-v1".to_owned(),
                reason: "helper_allowlisted_read".to_owned(),
                risk_class: Some(RiskClass::R0),
            },
            observed_at_unix_ms: now_ms,
            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            data: Some(data),
            truncated,
            error: None,
        })
    }

    fn verify(
        &mut self,
        _request: &crate::HelperRequest,
        result: &OperationResult,
    ) -> VerificationOutcome {
        // A successful bounded read is checked structurally, not semantically.
        if result.status == OperationStatus::Ok && result.data.is_some() {
            VerificationOutcome::Verified
        } else {
            VerificationOutcome::Unverified
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_allowlisted_operation_reads_and_summarises() {
        let mut backend = HostDiagnosticsBackend::default();
        for operation in OperationId::ALL {
            let result = backend
                .execute("req-1", operation, &json!({}), 1_000)
                .expect("read");
            assert_eq!(result.status, OperationStatus::Ok);
            assert_eq!(result.operation_id, operation.as_str());
            let data = result.data.expect("data");
            assert!(data.is_object());
            assert!(serde_json::to_vec(&data).expect("json").len() < 4_096);
        }
        let uptime = backend
            .execute("req-2", OperationId::HostUptimeInspect, &json!({}), 1_000)
            .expect("uptime");
        assert!(uptime.data.expect("data")["uptime_seconds"].is_number());
    }

    #[test]
    fn arguments_are_ignored_and_bounds_are_validated() {
        let mut backend = HostDiagnosticsBackend::default();
        let injected = json!({"path": "/etc/shadow", "command": "id"});
        let result = backend
            .execute("req-1", OperationId::HostUptimeInspect, &injected, 1_000)
            .expect("read");
        assert!(result.data.is_some());
        assert!(HostDiagnosticsBackend::new(MIN_SOURCE_BYTES - 1).is_err());
        assert!(HostDiagnosticsBackend::new(MAX_SOURCE_BYTES + 1).is_err());
    }

    #[test]
    fn bounded_read_truncates_on_a_line_boundary() {
        let path = std::env::temp_dir().join(format!(
            "helper-backend-bounded-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ));
        let mut content = String::new();
        for index in 0..100 {
            content.push_str(&format!("line-{index:04}\n"));
        }
        std::fs::write(&path, &content).expect("write");
        let (text, truncated) = read_bounded(path.to_str().expect("utf8"), 64).expect("read");
        let _ = std::fs::remove_file(&path);
        assert!(truncated);
        assert!(text.len() <= 64);
        assert_eq!(text.lines().count(), 6);
        assert!(text.ends_with("line-0005"));
        assert!(text.lines().all(|line| line.starts_with("line-")));
    }
}
