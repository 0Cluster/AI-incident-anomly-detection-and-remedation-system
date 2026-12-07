//! Narrow, allowlisted service-control backend for the privileged helper.
//!
//! This is deliberately the only mutating backend. It accepts exactly one
//! operation, `service.restart`, with exactly one argument, `unit`. The unit
//! must match an allowlist fixed at helper start; the helper never accepts a
//! command, shell fragment, path, or arbitrary unit name.
//!
//! The restart is performed by executing the configured `systemctl` binary
//! directly (never through a shell) with a bounded timeout. A timeout or a
//! signal is an unknown outcome, not a failure and not a success. After a
//! successful restart the backend re-reads the unit's active state and reports
//! the result as verification evidence.

use std::collections::BTreeSet;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use agent_protocol::{
    OperationId, OperationResult, OperationStatus, PolicyDecision, PolicyDecisionKind, RiskClass,
};
use serde_json::{Value, json};

use crate::host_backend::HostDiagnosticsBackend;
use crate::{HelperBackend, HelperError, HelperRequest, VerificationOutcome};

pub const MAX_ALLOWED_UNITS: usize = 64;
pub const MIN_RESTART_TIMEOUT_MS: u64 = 1_000;
pub const MAX_RESTART_TIMEOUT_MS: u64 = 60_000;
pub const MAX_COMMAND_OUTPUT_BYTES: usize = 4 * 1024;

/// Read-only paths the service-control profile needs. These are read-only;
/// writes are never allowed by Landlock.
pub const SERVICE_CONTROL_READ_PATHS: [&str; 10] = [
    "/proc",
    "/sys",
    "/etc",
    "/run",
    "/var/run",
    "/usr/lib",
    "/usr/lib64",
    "/lib",
    "/lib64",
    "/dev",
];

#[derive(Debug, thiserror::Error)]
pub enum ServiceControlError {
    #[error("service control configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("service control arguments are invalid: {0}")]
    InvalidArguments(&'static str),
    #[error("unit is not in the helper allowlist")]
    UnitNotAllowed,
    #[error("restart command could not be started")]
    RestartSpawn,
    #[error("restart command failed with exit status {0}")]
    RestartFailed(i32),
    #[error("restart command was terminated before its outcome was known")]
    UnknownOutcome,
    #[error("restart verification could not be performed")]
    VerificationUnavailable,
}

impl ServiceControlError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidConfig(_) => "helper_service_control_config_invalid",
            Self::InvalidArguments(_) => "helper_service_control_arguments_invalid",
            Self::UnitNotAllowed => "helper_unit_not_allowed",
            Self::RestartSpawn => "helper_restart_spawn_failed",
            Self::RestartFailed(_) => "helper_restart_failed",
            Self::UnknownOutcome => "helper_restart_unknown_outcome",
            Self::VerificationUnavailable => "helper_restart_verification_unavailable",
        }
    }
}

/// One bounded child-process outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutcome {
    pub status: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub timed_out: bool,
}

impl CommandOutcome {
    pub fn success(&self) -> bool {
        !self.timed_out && self.status == Some(0)
    }
}

/// Test seam for the fixed `systemctl` invocation. Production uses
/// [`SystemCommandRunner`]; tests use a fake executable or a scripted runner.
pub trait CommandRunner: Send {
    fn run(
        &mut self,
        program: &Path,
        arguments: &[&str],
        timeout: Duration,
    ) -> Result<CommandOutcome, ServiceControlError>;
}

/// Executes the configured binary directly. No shell is involved.
pub struct SystemCommandRunner;

impl CommandRunner for SystemCommandRunner {
    fn run(
        &mut self,
        program: &Path,
        arguments: &[&str],
        timeout: Duration,
    ) -> Result<CommandOutcome, ServiceControlError> {
        // Inherit stdin instead of opening /dev/null: the sandbox denies all
        // writes, and the fixed binary never reads interactive input.
        let mut child = Command::new(program)
            .args(arguments)
            .stdin(Stdio::inherit())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|_| ServiceControlError::RestartSpawn)?;
        let started = Instant::now();
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status.code(),
                Ok(None) => {
                    if started.elapsed() >= timeout {
                        let _ = child.kill();
                        let _ = child.wait();
                        let (stdout, stderr) = drain(&mut child);
                        return Ok(CommandOutcome {
                            status: None,
                            stdout,
                            stderr,
                            timed_out: true,
                        });
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => return Err(ServiceControlError::RestartSpawn),
            }
        };
        let (stdout, stderr) = drain(&mut child);
        Ok(CommandOutcome {
            status,
            stdout,
            stderr,
            timed_out: false,
        })
    }
}

fn drain(child: &mut std::process::Child) -> (String, String) {
    let mut stdout = String::new();
    let mut stderr = String::new();
    if let Some(pipe) = child.stdout.as_mut() {
        let _ = pipe
            .take(MAX_COMMAND_OUTPUT_BYTES as u64)
            .read_to_string(&mut stdout);
    }
    if let Some(pipe) = child.stderr.as_mut() {
        let _ = pipe
            .take(MAX_COMMAND_OUTPUT_BYTES as u64)
            .read_to_string(&mut stderr);
    }
    (stdout, stderr)
}

/// Read-only diagnostics plus the one mutating service-control operation.
pub struct ServiceControlBackend<R: CommandRunner = SystemCommandRunner> {
    read: HostDiagnosticsBackend,
    allowed_units: BTreeSet<String>,
    systemctl: PathBuf,
    timeout: Duration,
    runner: R,
}

impl ServiceControlBackend<SystemCommandRunner> {
    pub fn with_systemctl(
        read: HostDiagnosticsBackend,
        allowed_units: impl IntoIterator<Item = String>,
        systemctl: impl Into<PathBuf>,
        timeout_ms: u64,
    ) -> Result<Self, ServiceControlError> {
        Self::new(
            read,
            allowed_units,
            systemctl,
            timeout_ms,
            SystemCommandRunner,
        )
    }
}

impl<R: CommandRunner> ServiceControlBackend<R> {
    pub fn new(
        read: HostDiagnosticsBackend,
        allowed_units: impl IntoIterator<Item = String>,
        systemctl: impl Into<PathBuf>,
        timeout_ms: u64,
        runner: R,
    ) -> Result<Self, ServiceControlError> {
        if !(MIN_RESTART_TIMEOUT_MS..=MAX_RESTART_TIMEOUT_MS).contains(&timeout_ms) {
            return Err(ServiceControlError::InvalidConfig("restart_timeout_ms"));
        }
        let mut units = BTreeSet::new();
        for unit in allowed_units {
            agent_protocol::validate_unit_name(&unit)
                .map_err(|_| ServiceControlError::InvalidConfig("allowed_unit"))?;
            units.insert(unit);
        }
        if units.len() > MAX_ALLOWED_UNITS {
            return Err(ServiceControlError::InvalidConfig("allowed_units"));
        }
        let systemctl = systemctl.into();
        if !systemctl.is_absolute() {
            return Err(ServiceControlError::InvalidConfig("systemctl_path"));
        }
        Ok(Self {
            read,
            allowed_units: units,
            systemctl,
            timeout: Duration::from_millis(timeout_ms),
            runner,
        })
    }

    pub fn allowed_units(&self) -> &BTreeSet<String> {
        &self.allowed_units
    }

    pub fn systemctl(&self) -> &Path {
        &self.systemctl
    }

    fn unit(arguments: &Value) -> Result<&str, ServiceControlError> {
        let Value::Object(map) = arguments else {
            return Err(ServiceControlError::InvalidArguments("object"));
        };
        if map.len() != 1 {
            return Err(ServiceControlError::InvalidArguments("keys"));
        }
        let Some(Value::String(unit)) = map.get("unit") else {
            return Err(ServiceControlError::InvalidArguments("unit"));
        };
        agent_protocol::validate_unit_name(unit)
            .map_err(|_| ServiceControlError::InvalidArguments("unit"))?;
        Ok(unit)
    }

    fn restart(
        &mut self,
        request_id: &str,
        arguments: &Value,
        now_ms: u64,
    ) -> Result<OperationResult, HelperError> {
        let started = Instant::now();
        let unit = Self::unit(arguments)?;
        if !self.allowed_units.contains(unit) {
            return Err(ServiceControlError::UnitNotAllowed.into());
        }
        let outcome = self
            .runner
            .run(&self.systemctl, &["restart", unit], self.timeout)?;
        if outcome.timed_out {
            return Err(ServiceControlError::UnknownOutcome.into());
        }
        if !outcome.success() {
            return Err(ServiceControlError::RestartFailed(outcome.status.unwrap_or(-1)).into());
        }
        Ok(OperationResult {
            request_id: request_id.to_owned(),
            operation_id: OperationId::ServiceRestart.as_str().to_owned(),
            operation_version: OperationId::ServiceRestart.spec().version,
            status: OperationStatus::Ok,
            policy: PolicyDecision {
                decision: PolicyDecisionKind::Allow,
                policy_version: "helper-service-control-v1".to_owned(),
                reason: "helper_allowlisted_service_restart".to_owned(),
                risk_class: Some(RiskClass::R3),
            },
            observed_at_unix_ms: now_ms,
            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            data: Some(json!({
                "unit": unit,
                "restarted": true,
            })),
            truncated: false,
            error: None,
        })
    }

    fn verify_restart(&mut self, request: &HelperRequest) -> VerificationOutcome {
        let Ok(unit) = Self::unit(&request.arguments) else {
            return VerificationOutcome::Unverified;
        };
        if !self.allowed_units.contains(unit) {
            return VerificationOutcome::Unverified;
        }
        let outcome = match self
            .runner
            .run(&self.systemctl, &["is-active", unit], self.timeout)
        {
            Ok(outcome) => outcome,
            Err(_) => return VerificationOutcome::Unverified,
        };
        if outcome.timed_out {
            return VerificationOutcome::Unverified;
        }
        if outcome.success() && outcome.stdout.trim() == "active" {
            VerificationOutcome::Verified
        } else {
            VerificationOutcome::Failed
        }
    }
}

impl<R: CommandRunner> HelperBackend for ServiceControlBackend<R> {
    fn execute(
        &mut self,
        request_id: &str,
        operation: OperationId,
        arguments: &Value,
        now_ms: u64,
    ) -> Result<OperationResult, HelperError> {
        match operation {
            OperationId::ServiceRestart => self.restart(request_id, arguments, now_ms),
            other => self.read.execute(request_id, other, arguments, now_ms),
        }
    }

    fn verify(&mut self, request: &HelperRequest, result: &OperationResult) -> VerificationOutcome {
        if result.operation_id == OperationId::ServiceRestart.as_str() {
            self.verify_restart(request)
        } else {
            self.read.verify(request, result)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HelperRequest;
    use agent_protocol::OperationId;
    use serde_json::json;

    struct ScriptedRunner {
        restart: CommandOutcome,
        active: CommandOutcome,
        calls: Vec<(String, Vec<String>)>,
    }

    impl ScriptedRunner {
        fn ok() -> Self {
            Self {
                restart: CommandOutcome {
                    status: Some(0),
                    stdout: String::new(),
                    stderr: String::new(),
                    timed_out: false,
                },
                active: CommandOutcome {
                    status: Some(0),
                    stdout: "active\n".to_owned(),
                    stderr: String::new(),
                    timed_out: false,
                },
                calls: Vec::new(),
            }
        }
    }

    impl CommandRunner for ScriptedRunner {
        fn run(
            &mut self,
            program: &Path,
            arguments: &[&str],
            _timeout: Duration,
        ) -> Result<CommandOutcome, ServiceControlError> {
            self.calls.push((
                program.to_string_lossy().into_owned(),
                arguments.iter().map(|value| (*value).to_owned()).collect(),
            ));
            match arguments.first().copied() {
                Some("restart") => Ok(self.restart.clone()),
                Some("is-active") => Ok(self.active.clone()),
                _ => Err(ServiceControlError::RestartSpawn),
            }
        }
    }

    fn make_backend(runner: ScriptedRunner) -> ServiceControlBackend<ScriptedRunner> {
        ServiceControlBackend::new(
            HostDiagnosticsBackend::default(),
            ["worker.service".to_owned()],
            "/usr/bin/systemctl",
            5_000,
            runner,
        )
        .expect("backend")
    }

    fn request(arguments: Value) -> HelperRequest {
        // The verify path only reads `arguments`; the rest is a minimal but
        // structurally valid request shape.
        serde_json::from_value(json!({
            "schema_version": 1,
            "request_id": "req-1",
            "authorization": {
                "tenant_id": "tenant-a",
                "host_id": "host-1",
                "environment": "prod",
                "agent_id": "agent-1",
                "job_id": "job-1",
                "operation_id": "service.restart",
                "operation_version": 1,
                "parameter_hash": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
                "playbook_version": 1
            },
            "grant": {
                "schema_version": 1,
                "binding": {
                    "schema_version": 1,
                    "tenant_id": "tenant-a",
                    "host_id": "host-1",
                    "environment": "prod",
                    "agent_id": "agent-1",
                    "job_id": "job-1",
                    "operation_id": "service.restart",
                    "operation_version": 1,
                    "parameter_hash": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
                    "policy_version": 1,
                    "playbook_version": 1,
                    "approval_id": null,
                    "approval_nonce": null,
                    "issued_at_unix_ms": 1,
                    "expires_at_unix_ms": 2,
                    "nonce": "nonce-1",
                    "grant_id": "grant-1",
                    "resource_scope": "service.restart:worker.service",
                    "playbook_hash": ""
                },
                "key_id": "key-1",
                "signature_hex": "00"
            },
            "approval": null,
            "arguments": arguments,
            "requested_at_unix_ms": 1
        }))
        .expect("request")
    }

    #[test]
    fn restart_runs_the_fixed_binary_with_the_exact_unit() {
        let mut backend = make_backend(ScriptedRunner::ok());
        let result = backend
            .execute(
                "req-1",
                OperationId::ServiceRestart,
                &json!({"unit": "worker.service"}),
                1_000,
            )
            .expect("restart");
        assert_eq!(result.status, OperationStatus::Ok);
        assert_eq!(result.policy.risk_class, Some(RiskClass::R3));
        assert_eq!(result.data.unwrap()["unit"], "worker.service");
        let calls = &backend.runner.calls;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/usr/bin/systemctl");
        assert_eq!(calls[0].1, vec!["restart", "worker.service"]);
    }

    #[test]
    fn restart_rejects_units_outside_the_allowlist_and_extra_arguments() {
        let mut backend = make_backend(ScriptedRunner::ok());
        for arguments in [
            json!({"unit": "other.service"}),
            json!({"unit": "worker.service", "force": true}),
            json!({"unit": "worker.service; id"}),
            json!({"unit": "/bin/sh"}),
            json!({}),
        ] {
            let error = backend
                .execute("req-1", OperationId::ServiceRestart, &arguments, 1_000)
                .expect_err("denied");
            assert!(
                matches!(
                    error.code(),
                    "helper_unit_not_allowed" | "helper_service_control_arguments_invalid"
                ),
                "{arguments} -> {}",
                error.code()
            );
        }
        assert!(backend.runner.calls.is_empty());
    }

    #[test]
    fn failed_restart_is_a_failure_and_timeout_is_unknown() {
        let mut runner = ScriptedRunner::ok();
        runner.restart.status = Some(1);
        let mut backend = make_backend(runner);
        let error = backend
            .execute(
                "req-1",
                OperationId::ServiceRestart,
                &json!({"unit": "worker.service"}),
                1_000,
            )
            .expect_err("failed");
        assert_eq!(error.code(), "helper_restart_failed");

        let mut runner = ScriptedRunner::ok();
        runner.restart.timed_out = true;
        runner.restart.status = None;
        let mut backend = make_backend(runner);
        let error = backend
            .execute(
                "req-1",
                OperationId::ServiceRestart,
                &json!({"unit": "worker.service"}),
                1_000,
            )
            .expect_err("unknown");
        assert_eq!(error.code(), "helper_restart_unknown_outcome");
    }

    #[test]
    fn post_execution_verification_requires_active() {
        let runner = ScriptedRunner::ok();
        let mut backend = make_backend(runner);
        let result = backend
            .execute(
                "req-1",
                OperationId::ServiceRestart,
                &json!({"unit": "worker.service"}),
                1_000,
            )
            .expect("restart");
        assert_eq!(
            backend.verify(&request(json!({"unit": "worker.service"})), &result),
            VerificationOutcome::Verified
        );

        let mut runner = ScriptedRunner::ok();
        runner.active.status = Some(3);
        runner.active.stdout = "failed\n".to_owned();
        let mut backend = make_backend(runner);
        let result = backend
            .execute(
                "req-1",
                OperationId::ServiceRestart,
                &json!({"unit": "worker.service"}),
                1_000,
            )
            .expect("restart");
        assert_eq!(
            backend.verify(&request(json!({"unit": "worker.service"})), &result),
            VerificationOutcome::Failed
        );

        let mut runner = ScriptedRunner::ok();
        runner.active.timed_out = true;
        runner.active.status = None;
        let mut backend = make_backend(runner);
        let result = backend
            .execute(
                "req-1",
                OperationId::ServiceRestart,
                &json!({"unit": "worker.service"}),
                1_000,
            )
            .expect("restart");
        assert_eq!(
            backend.verify(&request(json!({"unit": "worker.service"})), &result),
            VerificationOutcome::Unverified
        );
    }

    #[test]
    fn read_operations_still_delegate_to_the_read_backend() {
        let mut backend = make_backend(ScriptedRunner::ok());
        let result = backend
            .execute("req-1", OperationId::HostUptimeInspect, &json!({}), 1_000)
            .expect("read");
        assert_eq!(result.operation_id, "host.uptime.inspect");
        assert!(backend.runner.calls.is_empty());
    }

    #[test]
    fn system_runner_executes_a_fixed_binary_without_a_shell_and_times_out() {
        let mut runner = SystemCommandRunner;
        let success = runner
            .run(Path::new("/bin/true"), &[], Duration::from_secs(2))
            .expect("true");
        assert!(success.success());
        assert_eq!(success.status, Some(0));

        let failure = runner
            .run(Path::new("/bin/false"), &[], Duration::from_secs(2))
            .expect("false");
        assert!(!failure.success());
        assert_eq!(failure.status, Some(1));

        let started = Instant::now();
        let timeout = runner
            .run(Path::new("/bin/sleep"), &["5"], Duration::from_millis(100))
            .expect("sleep");
        assert!(timeout.timed_out);
        assert_eq!(timeout.status, None);
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn real_backend_restarts_an_allowlisted_unit_through_a_fake_systemctl() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = std::env::temp_dir().join(format!(
            "agent-helper-service-control-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let log = dir.join("calls.log");
        let script = dir.join("systemctl");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\nprintf '%s %s\\n' \"$1\" \"$2\" >> '{}'\n\
                 case \"$1\" in restart) exit 0;; is-active) echo active; exit 0;; *) exit 9;; esac\n",
                log.display()
            ),
        )
        .expect("script");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");

        let mut backend = ServiceControlBackend::with_systemctl(
            HostDiagnosticsBackend::default(),
            ["worker.service".to_owned()],
            &script,
            5_000,
        )
        .expect("backend");
        let result = backend
            .execute(
                "req-1",
                OperationId::ServiceRestart,
                &json!({"unit": "worker.service"}),
                1_000,
            )
            .expect("restart");
        assert_eq!(result.status, OperationStatus::Ok);
        assert_eq!(
            backend.verify(&request(json!({"unit": "worker.service"})), &result),
            VerificationOutcome::Verified
        );
        let calls = std::fs::read_to_string(&log).expect("log");
        assert!(calls.contains("restart worker.service"));
        assert!(calls.contains("is-active worker.service"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn configuration_is_bounded() {
        assert!(
            ServiceControlBackend::new(
                HostDiagnosticsBackend::default(),
                ["worker.service".to_owned()],
                "/usr/bin/systemctl",
                MIN_RESTART_TIMEOUT_MS - 1,
                ScriptedRunner::ok(),
            )
            .is_err()
        );
        assert!(
            ServiceControlBackend::new(
                HostDiagnosticsBackend::default(),
                ["worker.service".to_owned()],
                "systemctl",
                5_000,
                ScriptedRunner::ok(),
            )
            .is_err()
        );
        assert!(
            ServiceControlBackend::new(
                HostDiagnosticsBackend::default(),
                ["bad unit".to_owned()],
                "/usr/bin/systemctl",
                5_000,
                ScriptedRunner::ok(),
            )
            .is_err()
        );
        let too_many: Vec<String> = (0..MAX_ALLOWED_UNITS + 1)
            .map(|index| format!("unit-{index}.service"))
            .collect();
        assert!(
            ServiceControlBackend::new(
                HostDiagnosticsBackend::default(),
                too_many,
                "/usr/bin/systemctl",
                5_000,
                ScriptedRunner::ok(),
            )
            .is_err()
        );
    }
}
