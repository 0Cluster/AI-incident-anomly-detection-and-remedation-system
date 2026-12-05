//! Bounded execution core for the unprivileged node agent.
//!
//! The core owns request validation, local policy evaluation, the operation
//! timeout, and the final output bound. Diagnostics only collect telemetry; they
//! cannot dispatch a new operation or widen the allowlist.

use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_diagnostics::Diagnostics;
use agent_policy::LocalPolicy;
use agent_protocol::{
    ErrorCode, MAX_REQUEST_ID_CHARS, OperationError, OperationId, OperationRequest,
    OperationResult, OperationStatus, PolicyDecision, PolicyDecisionKind, now_unix_ms,
};
use agent_redaction::Redactor;

pub struct AgentRuntime {
    policy: Arc<LocalPolicy>,
    diagnostics: Arc<dyn Diagnostics>,
    max_output_bytes: usize,
    timeout_override: Option<Duration>,
}

impl AgentRuntime {
    pub fn new(
        policy: Arc<LocalPolicy>,
        diagnostics: Arc<dyn Diagnostics>,
        max_output_bytes: usize,
    ) -> Self {
        Self {
            policy,
            diagnostics,
            max_output_bytes,
            timeout_override: None,
        }
    }

    /// Primarily a deterministic test seam. Production uses each operation's
    /// versioned timeout from the registry.
    pub fn with_timeout_override(mut self, timeout: Option<Duration>) -> Self {
        self.timeout_override = timeout;
        self
    }

    pub async fn execute(&self, request: OperationRequest) -> OperationResult {
        let started = Instant::now();
        let mut result = base_result(&request);

        if let Err(error) = validate_request_id(&request.request_id) {
            return finalize(
                result,
                started,
                OperationStatus::InvalidArguments,
                Some(error),
            );
        }

        let Some(operation) = OperationId::parse(&request.operation_id) else {
            return finalize(
                result,
                started,
                OperationStatus::Unsupported,
                Some(OperationError::new(
                    ErrorCode::UnknownOperation,
                    "operation is not registered",
                )),
            );
        };

        let spec = operation.spec();
        if request.operation_version != spec.version {
            return finalize(
                result,
                started,
                OperationStatus::Unsupported,
                Some(OperationError::new(
                    ErrorCode::UnsupportedVersion,
                    "operation version is not supported",
                )),
            );
        }

        if let Err(error) = operation.validate_arguments(&request.arguments) {
            return finalize(
                result,
                started,
                OperationStatus::InvalidArguments,
                Some(error),
            );
        }

        let decision =
            self.policy
                .evaluate(operation, request.operation_version, &request.arguments);
        result.policy = decision.clone();
        if decision.decision != PolicyDecisionKind::Allow {
            return finalize(
                result,
                started,
                OperationStatus::Denied,
                Some(OperationError::new(
                    ErrorCode::PolicyDenied,
                    decision.reason.clone(),
                )),
            );
        }

        let timeout = self
            .timeout_override
            .unwrap_or(Duration::from_millis(spec.timeout_ms));
        let diagnostics = Arc::clone(&self.diagnostics);
        let join = tokio::task::spawn_blocking(move || diagnostics.collect(operation));

        let collected = match tokio::time::timeout(timeout, join).await {
            Err(_) => {
                return finalize(
                    result,
                    started,
                    OperationStatus::Timeout,
                    Some(OperationError::new(
                        ErrorCode::Timeout,
                        "operation exceeded its time budget",
                    )),
                );
            }
            Ok(Err(_)) => {
                return finalize(
                    result,
                    started,
                    OperationStatus::Error,
                    Some(OperationError::new(
                        ErrorCode::ExecutionError,
                        "diagnostic worker did not complete",
                    )),
                );
            }
            Ok(Ok(Err(error))) => {
                return finalize(result, started, OperationStatus::Error, Some(error.into()));
            }
            Ok(Ok(Ok(value))) => value,
        };

        // Diagnostic output is untrusted. Redact before the output bound and
        // before the value can reach a prompt, trace, log, or result payload.
        let collected = Redactor::new().redact_json(&collected);
        let serialized_len = serde_json::to_vec(&collected)
            .map(|bytes| bytes.len())
            .unwrap_or(usize::MAX);
        if serialized_len > self.max_output_bytes {
            result.truncated = true;
            return finalize(
                result,
                started,
                OperationStatus::Error,
                Some(OperationError::new(
                    ErrorCode::OutputTooLarge,
                    "operation output exceeded the configured bound",
                )),
            );
        }

        result.data = Some(collected);
        finalize(result, started, OperationStatus::Ok, None)
    }
}

fn base_result(request: &OperationRequest) -> OperationResult {
    OperationResult {
        request_id: request.request_id.clone(),
        operation_id: request.operation_id.clone(),
        operation_version: request.operation_version,
        status: OperationStatus::Error,
        policy: PolicyDecision::deny(
            "not-evaluated",
            None,
            "request was rejected before local policy evaluation",
        ),
        observed_at_unix_ms: now_unix_ms(),
        duration_ms: 0,
        data: None,
        truncated: false,
        error: None,
    }
}

fn finalize(
    mut result: OperationResult,
    started: Instant,
    status: OperationStatus,
    error: Option<OperationError>,
) -> OperationResult {
    result.status = status;
    result.error = error;
    result.duration_ms = started.elapsed().as_millis() as u64;
    result.observed_at_unix_ms = now_unix_ms();
    result
}

fn validate_request_id(value: &str) -> Result<(), OperationError> {
    if value.trim().is_empty() {
        return Err(OperationError::new(
            ErrorCode::InvalidArguments,
            "request_id must not be empty",
        ));
    }
    if value.chars().count() > MAX_REQUEST_ID_CHARS {
        return Err(OperationError::new(
            ErrorCode::InvalidArguments,
            "request_id exceeds the length bound",
        ));
    }
    if value.chars().any(char::is_control) {
        return Err(OperationError::new(
            ErrorCode::InvalidArguments,
            "request_id must not contain control characters",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use agent_diagnostics::DiagnosticError;
    use agent_protocol::{
        ErrorCode, OperationRequest, OperationStatus, PolicyDecisionKind, now_unix_ms,
    };
    use serde_json::{Value, json};

    use super::*;

    enum Behavior {
        Value(Value),
        Error,
        Slow(Duration),
        Huge,
    }

    struct FakeDiagnostics {
        behavior: Behavior,
    }

    impl Diagnostics for FakeDiagnostics {
        fn collect(&self, _operation: OperationId) -> Result<Value, DiagnosticError> {
            match &self.behavior {
                Behavior::Value(value) => Ok(value.clone()),
                Behavior::Error => Err(DiagnosticError::Unavailable),
                Behavior::Slow(duration) => {
                    std::thread::sleep(*duration);
                    Ok(json!({"slow": true}))
                }
                Behavior::Huge => Ok(json!({"value": "x".repeat(4_096)})),
            }
        }
    }

    fn request(operation: &str, arguments: Value) -> OperationRequest {
        OperationRequest {
            request_id: format!("test-{}", now_unix_ms()),
            operation_id: operation.to_owned(),
            operation_version: 1,
            arguments,
        }
    }

    fn runtime(behavior: Behavior) -> AgentRuntime {
        AgentRuntime::new(
            Arc::new(LocalPolicy::default()),
            Arc::new(FakeDiagnostics { behavior }),
            1_024,
        )
    }

    #[tokio::test]
    async fn valid_r0_request_returns_structured_data() {
        let result = runtime(Behavior::Value(json!({"total_kib": 42})))
            .execute(request("host.memory.inspect", json!({})))
            .await;
        assert_eq!(result.status, OperationStatus::Ok);
        assert_eq!(result.policy.decision, PolicyDecisionKind::Allow);
        assert_eq!(result.data, Some(json!({"total_kib": 42})));
        assert!(result.error.is_none());
        assert!(!result.truncated);
    }

    #[tokio::test]
    async fn diagnostic_secrets_are_redacted_before_return() {
        let result = runtime(Behavior::Value(json!({
            "host": "host-1",
            "password": "hunter2",
            "note": "token=abc123"
        })))
        .execute(request("host.memory.inspect", json!({})))
        .await;
        assert_eq!(result.status, OperationStatus::Ok);
        let data = result.data.expect("data");
        assert_eq!(data["host"], json!("host-1"));
        assert_eq!(data["password"], json!("[REDACTED]"));
        assert_eq!(data["note"], json!("token=[REDACTED]"));
    }

    #[tokio::test]
    async fn unknown_operation_is_unsupported() {
        let result = runtime(Behavior::Value(json!({})))
            .execute(request("query_db", json!({"sql": "SELECT 1"})))
            .await;
        assert_eq!(result.status, OperationStatus::Unsupported);
        assert_eq!(
            result.error.as_ref().map(|e| e.code),
            Some(ErrorCode::UnknownOperation)
        );
        assert!(result.data.is_none());
    }

    #[tokio::test]
    async fn arguments_are_rejected_before_diagnostics() {
        let result = runtime(Behavior::Value(json!({})))
            .execute(request("host.uptime.inspect", json!({"sql": "SELECT 1"})))
            .await;
        assert_eq!(result.status, OperationStatus::InvalidArguments);
        assert_eq!(
            result.error.as_ref().map(|e| e.code),
            Some(ErrorCode::InvalidArguments)
        );
        assert!(result.data.is_none());
    }

    #[tokio::test]
    async fn operation_version_mismatch_is_unsupported() {
        let mut request = request("host.uptime.inspect", json!({}));
        request.operation_version = 2;
        let result = runtime(Behavior::Value(json!({}))).execute(request).await;
        assert_eq!(result.status, OperationStatus::Unsupported);
        assert_eq!(
            result.error.as_ref().map(|e| e.code),
            Some(ErrorCode::UnsupportedVersion)
        );
    }

    #[tokio::test]
    async fn empty_local_allowlist_denies_execution() {
        let runtime = AgentRuntime::new(
            Arc::new(LocalPolicy::with_allowed("empty-v1", [])),
            Arc::new(FakeDiagnostics {
                behavior: Behavior::Value(json!({})),
            }),
            1_024,
        );
        let result = runtime
            .execute(request("host.uptime.inspect", json!({})))
            .await;
        assert_eq!(result.status, OperationStatus::Denied);
        assert_eq!(
            result.error.as_ref().map(|e| e.code),
            Some(ErrorCode::PolicyDenied)
        );
    }

    #[tokio::test]
    async fn timeout_is_explicit_and_not_success() {
        let runtime = runtime(Behavior::Slow(Duration::from_millis(200)))
            .with_timeout_override(Some(Duration::from_millis(10)));
        let result = runtime
            .execute(request("host.uptime.inspect", json!({})))
            .await;
        assert_eq!(result.status, OperationStatus::Timeout);
        assert_eq!(
            result.error.as_ref().map(|e| e.code),
            Some(ErrorCode::Timeout)
        );
        assert!(result.data.is_none());
    }

    #[tokio::test]
    async fn oversized_output_is_rejected() {
        let result = runtime(Behavior::Huge)
            .execute(request("host.memory.inspect", json!({})))
            .await;
        assert_eq!(result.status, OperationStatus::Error);
        assert_eq!(
            result.error.as_ref().map(|e| e.code),
            Some(ErrorCode::OutputTooLarge)
        );
        assert!(result.truncated);
        assert!(result.data.is_none());
    }

    #[tokio::test]
    async fn diagnostic_failure_is_explicit() {
        let result = runtime(Behavior::Error)
            .execute(request("host.memory.inspect", json!({})))
            .await;
        assert_eq!(result.status, OperationStatus::Error);
        assert_eq!(
            result.error.as_ref().map(|e| e.code),
            Some(ErrorCode::ExecutionError)
        );
        assert!(result.data.is_none());
    }

    #[tokio::test]
    async fn empty_request_id_is_rejected() {
        let mut request = request("host.uptime.inspect", json!({}));
        request.request_id = "   ".to_owned();
        let result = runtime(Behavior::Value(json!({}))).execute(request).await;
        assert_eq!(result.status, OperationStatus::InvalidArguments);
        assert_eq!(
            result.error.as_ref().map(|e| e.code),
            Some(ErrorCode::InvalidArguments)
        );
    }
}
