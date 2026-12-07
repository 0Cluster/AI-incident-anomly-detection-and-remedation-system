//! Local grant-validation boundary for the unprivileged agent.
//!
//! [`AuthorizedExecutor`] verifies an Ed25519-signed execution grant before it
//! builds an [`agent_protocol::OperationRequest`] and hands it to the existing
//! bounded [`agent_core::AgentRuntime`]. A request that is not covered by a
//! valid, unexpired, unreplayed grant never reaches the diagnostics layer.
//!
//! This is the local authorization boundary, not a privileged helper. It runs
//! in the same unprivileged process, is limited to the six R0 read-only
//! diagnostics, and cannot execute a shell, SQL, path, or arbitrary command.
//! A separate privileged helper, Unix-domain socket, root-only operations, and
//! post-execution system verification are not implemented.

use agent_authorization::{
    Approval, AuthorizationError, AuthorizationRequest, ExecutionGrant, GrantEnvelope,
    GrantVerifier,
};
use agent_contracts::JobAssignment;
use agent_core::AgentRuntime;
use agent_protocol::{OperationId, OperationRequest, OperationStatus};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::time::Instant;

/// Canonical parameters for v1 R0 operations. Every v1 R0 operation accepts no
/// arguments, so the canonical object is exactly `{}`.
pub const EMPTY_PARAMETER_HASH: &str =
    "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

#[derive(Debug, thiserror::Error)]
pub enum GateError {
    #[error(transparent)]
    Authorization(#[from] AuthorizationError),
    #[error("arguments must be a JSON object")]
    ArgumentsNotObject,
    #[error("parameter hash does not match the supplied arguments")]
    ParameterHashMismatch { expected: String, actual: String },
    #[error("arguments could not be serialized canonically: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("assignment carries no execution grant")]
    AuthorizationRequired,
    #[error("assignment has expired")]
    AssignmentExpired,
    #[error("privileged helper forwarding failed: {0}")]
    PrivilegedForwarder(String),
}

impl GateError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Authorization(error) => error.code(),
            Self::ArgumentsNotObject => "gate_arguments_not_object",
            Self::ParameterHashMismatch { .. } => "gate_parameter_hash_mismatch",
            Self::Serialization(_) => "gate_serialization_error",
            Self::AuthorizationRequired => "gate_authorization_required",
            Self::AssignmentExpired => "gate_assignment_expired",
            Self::PrivilegedForwarder(_) => "gate_privileged_forwarder_failed",
        }
    }
}

/// Forwards a verified mutating assignment to the privileged helper.
///
/// The agent never executes `service.restart` itself. It forwards the exact
/// verified grant, approval, and arguments over the helper socket; the helper
/// independently verifies the grant and enforces its own unit allowlist. The
/// returned error is a bounded code, never raw helper output.
pub trait PrivilegedForwarder: Send {
    fn forward(
        &mut self,
        request_id: &str,
        authorization: &AuthorizationRequest,
        grant: &ExecutionGrant,
        approval: Option<&Approval>,
        arguments: &Value,
        now_ms: u64,
    ) -> Result<agent_protocol::OperationResult, String>;
}

/// The identity a transport established for the connected agent. A grant is
/// verified against this identity, never against values supplied on the
/// assignment itself.
#[derive(Debug, Clone, Copy)]
pub struct SessionBinding<'a> {
    pub tenant_id: &'a str,
    pub host_id: &'a str,
    pub environment: &'a str,
    pub agent_id: &'a str,
}

/// A grant envelope that has been verified against the assignment and the
/// session identity. The caller may now accept the job and execute it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedAssignment {
    pub authorization: AuthorizationRequest,
    pub envelope: GrantEnvelope,
}

/// Verify the signed grant carried by an assignment before the session accepts
/// it. This is the agent-side wire boundary: the grant must bind this exact
/// tenant, host, environment, agent, job, operation, version, parameter hash,
/// and playbook version, and its nonce must be fresh.
pub fn verify_assignment(
    binding: &SessionBinding<'_>,
    assignment: &JobAssignment,
    verifier: &mut GrantVerifier,
    now_ms: u64,
) -> Result<VerifiedAssignment, GateError> {
    if assignment.authorization_json.is_empty() {
        return Err(GateError::AuthorizationRequired);
    }
    if now_ms >= assignment.expires_at_unix_ms {
        return Err(GateError::AssignmentExpired);
    }

    let envelope = GrantEnvelope::from_json(&assignment.authorization_json)?;
    let arguments = if assignment.arguments_json.is_empty() {
        Value::Object(Map::new())
    } else {
        serde_json::from_slice(&assignment.arguments_json)?
    };
    if !arguments.is_object() {
        return Err(GateError::ArgumentsNotObject);
    }
    let actual = canonical_parameter_hash(&arguments)?;
    if actual != assignment.parameter_hash {
        return Err(GateError::ParameterHashMismatch {
            expected: assignment.parameter_hash.clone(),
            actual,
        });
    }

    let authorization = AuthorizationRequest::new(
        binding.tenant_id,
        binding.host_id,
        binding.environment,
        binding.agent_id,
        assignment.job_id.clone(),
        assignment.operation_id.clone(),
        assignment.operation_version,
        assignment.parameter_hash.clone(),
        assignment.playbook_version,
    )?;
    verifier.verify(
        &envelope.grant,
        &authorization,
        envelope.approval.as_ref(),
        now_ms,
    )?;

    Ok(VerifiedAssignment {
        authorization,
        envelope,
    })
}

pub struct AuthorizedExecutor {
    verifier: GrantVerifier,
    runtime: AgentRuntime,
    forwarder: Option<Box<dyn PrivilegedForwarder>>,
}

impl AuthorizedExecutor {
    pub fn new(verifier: GrantVerifier, runtime: AgentRuntime) -> Self {
        Self {
            verifier,
            runtime,
            forwarder: None,
        }
    }

    pub fn verifier(&self) -> &GrantVerifier {
        &self.verifier
    }

    /// Route the one mutating operation to the privileged helper. Without a
    /// forwarder, `service.restart` is denied locally rather than executed by
    /// the unprivileged runtime.
    pub fn with_forwarder(mut self, forwarder: Box<dyn PrivilegedForwarder>) -> Self {
        self.forwarder = Some(forwarder);
        self
    }

    pub fn set_forwarder(&mut self, forwarder: Box<dyn PrivilegedForwarder>) {
        self.forwarder = Some(forwarder);
    }

    /// Verify the grant, bind it to the canonical argument hash, then execute
    /// through the local runtime. Local policy still runs inside the runtime.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute(
        &mut self,
        request_id: &str,
        authorization: &AuthorizationRequest,
        grant: &ExecutionGrant,
        approval: Option<&Approval>,
        arguments: Value,
        now_ms: u64,
    ) -> Result<agent_protocol::OperationResult, GateError> {
        if !arguments.is_object() {
            return Err(GateError::ArgumentsNotObject);
        }
        let actual = canonical_parameter_hash(&arguments)?;
        if actual != authorization.parameter_hash {
            return Err(GateError::ParameterHashMismatch {
                expected: authorization.parameter_hash.clone(),
                actual,
            });
        }

        self.verifier
            .verify(grant, authorization, approval, now_ms)?;

        if authorization.operation_id == OperationId::ServiceRestart.as_str() {
            let Some(forwarder) = self.forwarder.as_mut() else {
                return Ok(denied_result(
                    request_id,
                    authorization,
                    now_ms,
                    "privileged helper is not configured",
                ));
            };
            return forwarder
                .forward(
                    request_id,
                    authorization,
                    grant,
                    approval,
                    &arguments,
                    now_ms,
                )
                .map_err(GateError::PrivilegedForwarder);
        }

        let request = OperationRequest {
            request_id: request_id.to_owned(),
            operation_id: authorization.operation_id.clone(),
            operation_version: authorization.operation_version,
            arguments,
        };
        Ok(self.runtime.execute(request).await)
    }
}

/// The typed outcome of one assignment, ready to be reported to the control
/// plane. `data` has already passed through the execution core's redaction.
#[derive(Debug, Clone, PartialEq)]
pub struct AssignmentExecution {
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub status: OperationStatus,
    pub data: Option<Value>,
    pub error_code: Option<String>,
    pub duration_ms: u64,
}

impl AssignmentExecution {
    pub fn succeeded(&self) -> bool {
        self.status == OperationStatus::Ok
    }

    /// Map to the wire result status. A timeout is never a clean failure or a
    /// success, and an execution error is never treated as resolution.
    pub fn result_status(&self) -> &'static str {
        match self.status {
            OperationStatus::Ok => "ok",
            OperationStatus::Denied => "denied",
            OperationStatus::Timeout => "timeout",
            OperationStatus::InvalidArguments | OperationStatus::Unsupported => "failed",
            OperationStatus::Error => "failed",
        }
    }
}

impl AuthorizedExecutor {
    /// Verify and execute one assignment from the transport.
    ///
    /// The grant is verified against the *session* binding and the assignment's
    /// exact parameter hash before the runtime is called. A replayed, expired,
    /// tampered, or parameter-mismatched assignment never executes.
    pub async fn execute_assignment(
        &mut self,
        binding: &SessionBinding<'_>,
        assignment: &JobAssignment,
        now_ms: u64,
    ) -> Result<AssignmentExecution, GateError> {
        let verified = verify_assignment(binding, assignment, &mut self.verifier, now_ms)?;
        let arguments = if assignment.arguments_json.is_empty() {
            Value::Object(Map::new())
        } else {
            serde_json::from_slice(&assignment.arguments_json)?
        };
        if verified.authorization.operation_id == OperationId::ServiceRestart.as_str() {
            return Ok(self.execute_privileged(
                assignment,
                &verified.authorization,
                &verified.envelope.grant,
                verified.envelope.approval.as_ref(),
                arguments,
                now_ms,
            ));
        }

        // The grant was verified above. Build the request directly: calling
        // `execute` again would re-verify the same grant and consume its
        // single-use nonce a second time.
        let request = OperationRequest {
            request_id: assignment.job_id.clone(),
            operation_id: verified.authorization.operation_id.clone(),
            operation_version: verified.authorization.operation_version,
            arguments,
        };
        let result = self.runtime.execute(request).await;
        Ok(AssignmentExecution {
            job_id: assignment.job_id.clone(),
            operation_id: result.operation_id,
            operation_version: result.operation_version,
            status: result.status,
            data: result.data,
            error_code: result
                .error
                .map(|error| format!("{:?}", error.code).to_lowercase()),
            duration_ms: result.duration_ms,
        })
    }

    fn execute_privileged(
        &mut self,
        assignment: &JobAssignment,
        authorization: &AuthorizationRequest,
        grant: &ExecutionGrant,
        approval: Option<&Approval>,
        arguments: Value,
        now_ms: u64,
    ) -> AssignmentExecution {
        let started = Instant::now();
        let Some(forwarder) = self.forwarder.as_mut() else {
            return AssignmentExecution {
                job_id: assignment.job_id.clone(),
                operation_id: authorization.operation_id.clone(),
                operation_version: authorization.operation_version,
                status: OperationStatus::Denied,
                data: None,
                error_code: Some("helper_unavailable".to_owned()),
                duration_ms: 0,
            };
        };
        match forwarder.forward(
            &assignment.job_id,
            authorization,
            grant,
            approval,
            &arguments,
            now_ms,
        ) {
            Ok(result) => AssignmentExecution {
                job_id: assignment.job_id.clone(),
                operation_id: result.operation_id,
                operation_version: result.operation_version,
                status: result.status,
                data: result.data,
                error_code: result
                    .error
                    .map(|error| format!("{:?}", error.code).to_lowercase()),
                duration_ms: result.duration_ms,
            },
            Err(code) => AssignmentExecution {
                job_id: assignment.job_id.clone(),
                operation_id: authorization.operation_id.clone(),
                operation_version: authorization.operation_version,
                status: OperationStatus::Error,
                data: None,
                error_code: Some(code),
                duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            },
        }
    }

    /// Execute assignments sequentially with a fixed bound on how many are
    /// accepted. The first gate failure stops the batch; a runtime failure is
    /// returned as a typed outcome rather than retried.
    pub async fn execute_batch(
        &mut self,
        binding: &SessionBinding<'_>,
        assignments: &[JobAssignment],
        now_ms: u64,
        limit: usize,
    ) -> Result<Vec<AssignmentExecution>, GateError> {
        let mut outcomes = Vec::new();
        for assignment in assignments.iter().take(limit.max(1)) {
            outcomes.push(self.execute_assignment(binding, assignment, now_ms).await?);
        }
        Ok(outcomes)
    }
}

fn denied_result(
    request_id: &str,
    authorization: &AuthorizationRequest,
    now_ms: u64,
    reason: &str,
) -> agent_protocol::OperationResult {
    agent_protocol::OperationResult {
        request_id: request_id.to_owned(),
        operation_id: authorization.operation_id.clone(),
        operation_version: authorization.operation_version,
        status: OperationStatus::Denied,
        policy: agent_protocol::PolicyDecision::deny(
            "gate-v1",
            Some(agent_protocol::RiskClass::R3),
            reason,
        ),
        observed_at_unix_ms: now_ms,
        duration_ms: 0,
        data: None,
        truncated: false,
        error: Some(agent_protocol::OperationError::new(
            agent_protocol::ErrorCode::PolicyDenied,
            reason,
        )),
    }
}

/// Hash a JSON value after recursively sorting object keys. This is the
/// canonical form a control-plane caller must hash into `parameter_hash`.
pub fn canonical_parameter_hash(arguments: &Value) -> Result<String, GateError> {
    if !arguments.is_object() {
        return Err(GateError::ArgumentsNotObject);
    }
    let canonical = canonicalize(arguments);
    let bytes = serde_json::to_vec(&canonical)?;
    let digest = Sha256::digest(&bytes);
    let mut output = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    Ok(output)
}

fn canonicalize(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut sorted = Map::new();
            for key in keys {
                sorted.insert(key.clone(), canonicalize(&map[key]));
            }
            Value::Object(sorted)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{
        Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet, TrustedKey,
    };
    use agent_core::AgentRuntime;
    use agent_diagnostics::{DiagnosticError, Diagnostics};
    use agent_policy::LocalPolicy;
    use agent_protocol::{OperationId, OperationStatus};
    use serde_json::json;
    use std::sync::Arc;

    const NOW: u64 = 1_700_000_000_000;

    struct FakeDiagnostics;

    impl Diagnostics for FakeDiagnostics {
        fn collect(&self, _operation: OperationId) -> Result<Value, DiagnosticError> {
            Ok(json!({"load1": 0.5, "cpus": 4}))
        }
    }

    fn runtime() -> AgentRuntime {
        AgentRuntime::new(
            Arc::new(LocalPolicy::r0_diagnostics()),
            Arc::new(FakeDiagnostics),
            65_536,
        )
    }

    fn policy(effect: PolicyEffect) -> PolicySet {
        PolicySet::new(
            1,
            vec![PolicyRule::new("tenant-a", "prod", "host.cpu.inspect", 1, effect).expect("rule")],
        )
        .expect("policy")
    }

    fn authorization() -> AuthorizationRequest {
        AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "host.cpu.inspect",
            1,
            EMPTY_PARAMETER_HASH,
            1,
        )
        .expect("authorization")
    }

    fn grant_for(
        request: &AuthorizationRequest,
        effect: PolicyEffect,
        now: u64,
        ttl: u64,
    ) -> (agent_authorization::ExecutionGrant, TrustedKey) {
        let issuer = GrantIssuer::from_seed("key-1", [3u8; 32]).expect("issuer");
        let trusted = TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted");
        let authorizer = Authorizer::new(policy(effect), issuer);
        let grant = authorizer
            .authorize(request, None, now, ttl)
            .expect("grant");
        (grant, trusted)
    }

    fn executor(trusted: &TrustedKey) -> AuthorizedExecutor {
        AuthorizedExecutor::new(GrantVerifier::new(trusted.clone()), runtime())
    }

    #[tokio::test]
    async fn a_valid_grant_executes_the_operation() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let mut executor = executor(&trusted);
        let result = executor
            .execute("req-1", &request, &grant, None, json!({}), NOW + 1)
            .await
            .expect("execute");
        assert_eq!(result.status, OperationStatus::Ok);
        assert_eq!(result.operation_id, "host.cpu.inspect");
        assert!(result.data.is_some());
    }

    #[tokio::test]
    async fn a_replayed_grant_is_rejected_before_execution() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let mut executor = executor(&trusted);
        executor
            .execute("req-1", &request, &grant, None, json!({}), NOW + 1)
            .await
            .expect("first");
        let error = executor
            .execute("req-2", &request, &grant, None, json!({}), NOW + 2)
            .await
            .expect_err("replay");
        assert!(matches!(error, GateError::Authorization(_)));
        assert_eq!(error.code(), "authorization_replayed_grant");
    }

    #[tokio::test]
    async fn arguments_must_match_the_authorized_parameter_hash() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let mut executor = executor(&trusted);
        let error = executor
            .execute(
                "req-1",
                &request,
                &grant,
                None,
                json!({"unexpected": true}),
                NOW + 1,
            )
            .await
            .expect_err("hash mismatch");
        assert!(matches!(error, GateError::ParameterHashMismatch { .. }));

        let error = executor
            .execute("req-1", &request, &grant, None, json!([1, 2, 3]), NOW + 1)
            .await
            .expect_err("not an object");
        assert!(matches!(error, GateError::ArgumentsNotObject));
    }

    #[tokio::test]
    async fn canonical_parameter_hash_sorts_keys() {
        let left = canonical_parameter_hash(&json!({"b": 2, "a": 1})).expect("left");
        let right = canonical_parameter_hash(&json!({"a": 1, "b": 2})).expect("right");
        assert_eq!(left, right);
        assert_eq!(
            canonical_parameter_hash(&json!({})).expect("empty"),
            EMPTY_PARAMETER_HASH
        );
    }

    #[tokio::test]
    async fn an_unknown_grant_never_executes() {
        let request = authorization();
        let (mut grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        grant.binding.policy_version = 99;
        let mut executor = executor(&trusted);
        let error = executor
            .execute("req-1", &request, &grant, None, json!({}), NOW + 1)
            .await
            .expect_err("tampered");
        assert!(matches!(error, GateError::Authorization(_)));
        assert_eq!(error.code(), "authorization_bad_signature");
    }

    #[tokio::test]
    async fn local_policy_still_denies_after_grant_validation() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let runtime = AgentRuntime::new(
            Arc::new(LocalPolicy::with_allowed("empty", Vec::new())),
            Arc::new(FakeDiagnostics),
            65_536,
        );
        let mut executor = AuthorizedExecutor::new(GrantVerifier::new(trusted), runtime);
        let result = executor
            .execute("req-1", &request, &grant, None, json!({}), NOW + 1)
            .await
            .expect("execute");
        assert_eq!(result.status, OperationStatus::Denied);
    }

    fn restart_request() -> AuthorizationRequest {
        let hash = canonical_parameter_hash(&json!({"unit": "worker.service"})).expect("hash");
        AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-restart",
            "service.restart",
            1,
            hash,
            1,
        )
        .expect("request")
    }

    fn restart_grant(request: &AuthorizationRequest, now: u64) -> (ExecutionGrant, TrustedKey) {
        let issuer = GrantIssuer::from_seed("key-1", [3u8; 32]).expect("issuer");
        let trusted = TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted");
        let policy = PolicySet::new(
            1,
            vec![
                PolicyRule::new(
                    "tenant-a",
                    "prod",
                    "service.restart",
                    1,
                    PolicyEffect::Allow,
                )
                .expect("rule"),
            ],
        )
        .expect("policy");
        let authorizer = Authorizer::new(policy, issuer);
        let grant = authorizer
            .authorize(request, None, now, 60_000)
            .expect("grant");
        (grant, trusted)
    }

    fn restart_assignment(
        request: &AuthorizationRequest,
        envelope: &GrantEnvelope,
        now: u64,
    ) -> JobAssignment {
        JobAssignment {
            job_id: request.job_id.clone(),
            operation_id: request.operation_id.clone(),
            operation_version: request.operation_version,
            parameter_hash: request.parameter_hash.clone(),
            arguments_json: serde_json::to_vec(&json!({"unit": "worker.service"}))
                .expect("arguments"),
            issued_at_unix_ms: now,
            expires_at_unix_ms: now + 60_000,
            nonce: "assignment-nonce-restart".to_owned(),
            playbook_version: request.playbook_version,
            authorization_json: envelope.to_json().expect("envelope json"),
        }
    }

    struct RecordingForwarder {
        seen: Arc<std::sync::Mutex<Vec<String>>>,
        result: Result<agent_protocol::OperationResult, String>,
    }

    impl PrivilegedForwarder for RecordingForwarder {
        fn forward(
            &mut self,
            _request_id: &str,
            _authorization: &AuthorizationRequest,
            _grant: &ExecutionGrant,
            _approval: Option<&Approval>,
            arguments: &Value,
            _now_ms: u64,
        ) -> Result<agent_protocol::OperationResult, String> {
            self.seen
                .lock()
                .expect("lock")
                .push(arguments["unit"].as_str().unwrap_or("").to_owned());
            self.result.clone()
        }
    }

    fn helper_ok(now: u64) -> agent_protocol::OperationResult {
        agent_protocol::OperationResult {
            request_id: "job-restart".to_owned(),
            operation_id: "service.restart".to_owned(),
            operation_version: 1,
            status: OperationStatus::Ok,
            policy: agent_protocol::PolicyDecision::allow(
                "helper-service-control-v1",
                agent_protocol::RiskClass::R3,
                "helper_allowlisted_service_restart",
            ),
            observed_at_unix_ms: now,
            duration_ms: 1,
            data: Some(json!({"unit": "worker.service", "restarted": true})),
            truncated: false,
            error: None,
        }
    }

    #[tokio::test]
    async fn service_restart_is_forwarded_to_the_helper_not_the_local_runtime() {
        let request = restart_request();
        let (grant, trusted) = restart_grant(&request, NOW);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let assignment = restart_assignment(&request, &envelope, NOW);
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut executor = AuthorizedExecutor::new(GrantVerifier::new(trusted), runtime())
            .with_forwarder(Box::new(RecordingForwarder {
                seen: seen.clone(),
                result: Ok(helper_ok(NOW + 1)),
            }));

        let outcome = executor
            .execute_assignment(&binding(), &assignment, NOW + 1)
            .await
            .expect("outcome");
        assert_eq!(outcome.status, OperationStatus::Ok);
        assert_eq!(outcome.data.expect("data")["unit"], "worker.service");
        assert_eq!(
            seen.lock().expect("lock").as_slice(),
            ["worker.service".to_owned()]
        );
    }

    #[tokio::test]
    async fn service_restart_without_a_helper_is_denied_locally() {
        let request = restart_request();
        let (grant, trusted) = restart_grant(&request, NOW);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let assignment = restart_assignment(&request, &envelope, NOW);
        let mut executor = AuthorizedExecutor::new(GrantVerifier::new(trusted), runtime());

        let outcome = executor
            .execute_assignment(&binding(), &assignment, NOW + 1)
            .await
            .expect("outcome");
        assert_eq!(outcome.status, OperationStatus::Denied);
        assert_eq!(outcome.error_code.as_deref(), Some("helper_unavailable"));
        assert!(outcome.data.is_none());
    }

    #[tokio::test]
    async fn a_helper_failure_is_an_error_not_a_success() {
        let request = restart_request();
        let (grant, trusted) = restart_grant(&request, NOW);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let assignment = restart_assignment(&request, &envelope, NOW);
        let mut executor = AuthorizedExecutor::new(GrantVerifier::new(trusted), runtime())
            .with_forwarder(Box::new(RecordingForwarder {
                seen: Arc::new(std::sync::Mutex::new(Vec::new())),
                result: Err("helper_unit_not_allowed".to_owned()),
            }));

        let outcome = executor
            .execute_assignment(&binding(), &assignment, NOW + 1)
            .await
            .expect("outcome");
        assert_eq!(outcome.status, OperationStatus::Error);
        assert_eq!(
            outcome.error_code.as_deref(),
            Some("helper_unit_not_allowed")
        );
        assert!(outcome.data.is_none());
    }

    fn binding<'a>() -> SessionBinding<'a> {
        SessionBinding {
            tenant_id: "tenant-a",
            host_id: "host-1",
            environment: "prod",
            agent_id: "agent-1",
        }
    }

    fn assignment_for(
        request: &AuthorizationRequest,
        envelope: &GrantEnvelope,
        now: u64,
    ) -> JobAssignment {
        JobAssignment {
            job_id: request.job_id.clone(),
            operation_id: request.operation_id.clone(),
            operation_version: request.operation_version,
            parameter_hash: request.parameter_hash.clone(),
            arguments_json: b"{}".to_vec(),
            issued_at_unix_ms: now,
            expires_at_unix_ms: now + 60_000,
            nonce: "assignment-nonce-1".to_owned(),
            playbook_version: request.playbook_version,
            authorization_json: envelope.to_json().expect("envelope json"),
        }
    }

    #[test]
    fn a_valid_assignment_envelope_verifies_against_the_session_binding() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let assignment = assignment_for(&request, &envelope, NOW);
        let mut verifier = GrantVerifier::new(trusted);

        let verified =
            verify_assignment(&binding(), &assignment, &mut verifier, NOW + 1).expect("verified");
        assert_eq!(verified.authorization, request);
        assert_eq!(verified.envelope, envelope);
    }

    #[test]
    fn an_assignment_without_an_envelope_is_rejected() {
        let request = authorization();
        let mut assignment = assignment_for(
            &request,
            &GrantEnvelope::new(
                grant_for(&request, PolicyEffect::Allow, NOW, 60_000).0,
                None,
            )
            .expect("envelope"),
            NOW,
        );
        assignment.authorization_json.clear();
        let (_grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let mut verifier = GrantVerifier::new(trusted);
        let error = verify_assignment(&binding(), &assignment, &mut verifier, NOW + 1)
            .expect_err("missing envelope");
        assert!(matches!(error, GateError::AuthorizationRequired));
    }

    #[test]
    fn a_tampered_envelope_is_rejected_before_acceptance() {
        let request = authorization();
        let (mut grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let envelope = GrantEnvelope::new(grant.clone(), None).expect("envelope");
        let assignment = assignment_for(&request, &envelope, NOW);
        grant.binding.policy_version += 1;
        let tampered = GrantEnvelope::new(grant, None).expect("shape still valid");
        let mut assignment = assignment;
        assignment.authorization_json = tampered.to_json().expect("json");
        let mut verifier = GrantVerifier::new(trusted);
        let error = verify_assignment(&binding(), &assignment, &mut verifier, NOW + 1)
            .expect_err("tampered");
        assert!(matches!(error, GateError::Authorization(_)));
    }

    #[test]
    fn a_mismatched_session_binding_is_rejected() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let assignment = assignment_for(&request, &envelope, NOW);
        let wrong = SessionBinding {
            environment: "staging",
            ..binding()
        };
        let mut verifier = GrantVerifier::new(trusted);
        let error = verify_assignment(&wrong, &assignment, &mut verifier, NOW + 1)
            .expect_err("wrong binding");
        assert!(matches!(error, GateError::Authorization(_)));
    }

    #[test]
    fn parameter_and_expiry_mismatches_are_rejected() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let mut assignment = assignment_for(&request, &envelope, NOW);
        assignment.arguments_json = br#"{"unexpected":true}"#.to_vec();
        let mut verifier = GrantVerifier::new(trusted.clone());
        let error = verify_assignment(&binding(), &assignment, &mut verifier, NOW + 1)
            .expect_err("parameter mismatch");
        assert!(matches!(error, GateError::ParameterHashMismatch { .. }));

        let mut assignment = assignment_for(&request, &envelope, NOW);
        assignment.expires_at_unix_ms = NOW;
        let mut verifier = GrantVerifier::new(trusted);
        let error =
            verify_assignment(&binding(), &assignment, &mut verifier, NOW).expect_err("expired");
        assert!(matches!(error, GateError::AssignmentExpired));
    }

    struct SecretDiagnostics;

    impl Diagnostics for SecretDiagnostics {
        fn collect(&self, _operation: OperationId) -> Result<Value, DiagnosticError> {
            Ok(json!({"host": "host-1", "password": "hunter2"}))
        }
    }

    fn secret_executor(trusted: &TrustedKey) -> AuthorizedExecutor {
        let runtime = AgentRuntime::new(
            Arc::new(LocalPolicy::r0_diagnostics()),
            Arc::new(SecretDiagnostics),
            65_536,
        );
        AuthorizedExecutor::new(GrantVerifier::new(trusted.clone()), runtime)
    }

    #[tokio::test]
    async fn a_verified_assignment_executes_and_redacts_its_payload() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let assignment = assignment_for(&request, &envelope, NOW);
        let mut executor = secret_executor(&trusted);
        let outcome = executor
            .execute_assignment(&binding(), &assignment, NOW + 1)
            .await
            .expect("execute");
        assert!(outcome.succeeded());
        assert_eq!(outcome.job_id, "job-1");
        assert_eq!(outcome.result_status(), "ok");
        let data = outcome.data.expect("data");
        assert_eq!(data["password"], json!("[REDACTED]"));
        assert!(!data.to_string().contains("hunter2"));
    }

    #[tokio::test]
    async fn a_replayed_or_tampered_assignment_never_executes() {
        let request = authorization();
        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let assignment = assignment_for(&request, &envelope, NOW);
        let mut first_executor = executor(&trusted);
        first_executor
            .execute_assignment(&binding(), &assignment, NOW + 1)
            .await
            .expect("first");
        let error = first_executor
            .execute_assignment(&binding(), &assignment, NOW + 2)
            .await
            .expect_err("replay");
        assert_eq!(error.code(), "authorization_replayed_grant");

        let (grant, trusted) = grant_for(&request, PolicyEffect::Allow, NOW, 60_000);
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let mut assignment = assignment_for(&request, &envelope, NOW);
        assignment.arguments_json = br#"{"extra":true}"#.to_vec();
        let mut second_executor = executor(&trusted);
        let error = second_executor
            .execute_assignment(&binding(), &assignment, NOW + 1)
            .await
            .expect_err("tampered");
        assert!(matches!(error, GateError::ParameterHashMismatch { .. }));
    }

    #[tokio::test]
    async fn a_batch_is_bounded() {
        let request1 = authorization();
        let (grant1, trusted) = grant_for(&request1, PolicyEffect::Allow, NOW, 60_000);
        let envelope1 = GrantEnvelope::new(grant1, None).expect("envelope");
        let first = assignment_for(&request1, &envelope1, NOW);

        let request2 = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-2",
            "host.cpu.inspect",
            1,
            EMPTY_PARAMETER_HASH,
            1,
        )
        .expect("request");
        let issuer = GrantIssuer::from_seed("key-1", [3u8; 32]).expect("issuer");
        let authorizer = Authorizer::new(
            PolicySet::new(
                1,
                vec![
                    PolicyRule::new(
                        "tenant-a",
                        "prod",
                        "host.cpu.inspect",
                        1,
                        PolicyEffect::Allow,
                    )
                    .expect("rule"),
                ],
            )
            .expect("policy"),
            issuer,
        );
        let grant2 = authorizer
            .authorize(&request2, None, NOW, 60_000)
            .expect("grant");
        let envelope2 = GrantEnvelope::new(grant2, None).expect("envelope");
        let second = assignment_for(&request2, &envelope2, NOW);

        let mut executor = executor(&trusted);
        let outcomes = executor
            .execute_batch(&binding(), &[first, second], NOW + 1, 1)
            .await
            .expect("batch");
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].succeeded());
    }
}
