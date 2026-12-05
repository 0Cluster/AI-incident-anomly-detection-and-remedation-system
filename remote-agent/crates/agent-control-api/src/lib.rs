//! Versioned control-plane API over the R1c/R1e Rust boundaries.
//!
//! The API is a thin, typed adapter. It does not introduce a second decision
//! engine: it resolves identity from the durable control store, calls the same
//! `ControlPlane` facade for submission and results, and exposes reconciliation
//! for jobs whose send outcome is uncertain.
//!
//! `PrepareDispatch` returns plans containing the persisted signed grant. A
//! caller passes those plans through [`assignment_from_plan`] to the existing
//! mTLS transport adapter, which owns the connected sessions. This API does
//! not hold a transport or claim a single shared outbox.
//!
//! The gRPC service is unauthenticated here. Deployment must put it behind
//! tenant authentication and mTLS; that is not implemented.

#[allow(clippy::all)]
pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/control.v1.rs"));
}

use std::sync::Mutex;

use agent_authorization::{Approval, AuthorizationError, GrantEnvelope};
use agent_contracts::{JobAssignment, MAX_MESSAGE_BYTES, ResultStatus};
use agent_control::{ControlJob, ReconciliationResolution};
use agent_control_plane::{
    ControlPlane, ControlPlaneError, JobSubmission, persisted_grant_matches_job,
};
use tonic::{Request, Response, Status};

pub use v1::control_api_server::ControlApiServer as ServerService;
use v1::control_api_server::ControlApiServer;

/// Every request in this crate must carry this version.
pub const API_VERSION: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum ControlApiError {
    #[error("unsupported control API version {0}")]
    UnsupportedVersion(u32),
    #[error("invalid field: {0}")]
    InvalidField(&'static str),
    #[error(transparent)]
    Control(#[from] ControlPlaneError),
    #[error(transparent)]
    Authorization(#[from] AuthorizationError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl ControlApiError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedVersion(_) => "api_version_unsupported",
            Self::InvalidField(field) => field,
            Self::Control(error) => error.code(),
            Self::Authorization(error) => error.code(),
            Self::Json(_) => "api_json_invalid",
        }
    }

    fn status(&self) -> Status {
        Status::invalid_argument(format!("{}: {self}", self.code()))
    }
}

fn require_version(version: u32) -> Result<(), Status> {
    if version == API_VERSION {
        Ok(())
    } else {
        Err(Status::invalid_argument("api_version_unsupported"))
    }
}

fn lock(control: &Mutex<ControlPlane>) -> Result<std::sync::MutexGuard<'_, ControlPlane>, Status> {
    control
        .lock()
        .map_err(|_| Status::internal("control_state_poisoned"))
}

fn job_view(job: &ControlJob) -> v1::JobView {
    v1::JobView {
        tenant_id: job.tenant_id.clone(),
        host_id: job.host_id.clone(),
        agent_id: job.agent_id.clone(),
        job_id: job.job_id.clone(),
        operation_id: job.operation_id.clone(),
        operation_version: job.operation_version,
        parameter_hash: job.parameter_hash.clone(),
        state: job.state.as_str().to_owned(),
        created_at_unix_ms: job.created_at_unix_ms,
        dispatched_at_unix_ms: job.dispatched_at_unix_ms.unwrap_or(0),
        session_id: job.session_id.clone().unwrap_or_default(),
        error_code: job.error_code.clone().unwrap_or_default(),
    }
}

fn submission(identity: Option<&v1::JobIdentity>) -> Result<JobSubmission, Status> {
    let identity =
        identity.ok_or_else(|| Status::invalid_argument("invalid_field: job_identity"))?;
    if identity.api_version != API_VERSION {
        return Err(Status::invalid_argument("api_version_unsupported"));
    }
    Ok(JobSubmission::new(
        identity.tenant_id.clone(),
        identity.host_id.clone(),
        identity.agent_id.clone(),
        identity.job_id.clone(),
        identity.operation_id.clone(),
        identity.operation_version,
        identity.parameter_hash.clone(),
        identity.playbook_version,
    ))
}

fn approval(bytes: &[u8]) -> Result<Option<Approval>, Status> {
    if bytes.is_empty() {
        Ok(None)
    } else {
        let approval: Approval =
            serde_json::from_slice(bytes).map_err(|error| ControlApiError::Json(error).status())?;
        Ok(Some(approval))
    }
}

fn reconciliation_resolution(value: &str) -> Result<ReconciliationResolution, Status> {
    match value {
        "confirmed_delivered" => Ok(ReconciliationResolution::ConfirmedDelivered),
        "unknown_outcome" => Ok(ReconciliationResolution::UnknownOutcome),
        "cancelled" => Ok(ReconciliationResolution::Cancelled),
        _ => Err(Status::invalid_argument("invalid_field: resolution")),
    }
}

fn result_status(value: &str) -> Result<ResultStatus, Status> {
    match value {
        "ok" => Ok(ResultStatus::Ok),
        "failed" => Ok(ResultStatus::Failed),
        "denied" => Ok(ResultStatus::Denied),
        "timeout" => Ok(ResultStatus::Timeout),
        "unknown_outcome" => Ok(ResultStatus::UnknownOutcome),
        _ => Err(Status::invalid_argument("invalid_field: status")),
    }
}

fn optional(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

/// Turn one prepared plan into the wire assignment the transport accepts.
///
/// This verifies that the plan's advertised fields agree with the signed grant
/// before an assignment is built. It does not verify the signature; that is
/// the transport's and the agent-side gate's job.
pub fn assignment_from_plan(
    plan: &v1::DispatchPlan,
    now_ms: u64,
) -> Result<JobAssignment, ControlApiError> {
    let envelope = GrantEnvelope::from_json(&plan.authorization_json)?;
    let binding = &envelope.grant.binding;
    if binding.job_id != plan.job_id
        || binding.operation_id != plan.operation_id
        || binding.operation_version != plan.operation_version
        || binding.parameter_hash != plan.parameter_hash
        || binding.playbook_version != plan.playbook_version
        || binding.expires_at_unix_ms != plan.expires_at_unix_ms
        || binding.nonce != plan.nonce
    {
        return Err(ControlApiError::InvalidField("plan_binding"));
    }
    if now_ms >= plan.expires_at_unix_ms {
        return Err(ControlApiError::InvalidField("plan_expired"));
    }
    Ok(JobAssignment {
        job_id: plan.job_id.clone(),
        operation_id: plan.operation_id.clone(),
        operation_version: plan.operation_version,
        parameter_hash: plan.parameter_hash.clone(),
        arguments_json: b"{}".to_vec(),
        issued_at_unix_ms: now_ms,
        expires_at_unix_ms: plan.expires_at_unix_ms,
        nonce: plan.nonce.clone(),
        playbook_version: plan.playbook_version,
        authorization_json: plan.authorization_json.clone(),
    })
}

/// Versioned control API service. Clone-free on purpose: the durable store
/// holds an exclusive file lock and is owned by one service instance.
pub struct ControlApi {
    control: Mutex<ControlPlane>,
}

impl ControlApi {
    pub fn new(control: ControlPlane) -> Self {
        Self {
            control: Mutex::new(control),
        }
    }

    pub fn into_control(self) -> ControlPlane {
        self.control
            .into_inner()
            .expect("control state is not poisoned")
    }

    pub fn server(self) -> ControlApiServer<Self> {
        ControlApiServer::new(self)
    }
}

pub fn server(service: ControlApi) -> ControlApiServer<ControlApi> {
    ControlApiServer::new(service)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

#[tonic::async_trait]
impl v1::control_api_server::ControlApi for ControlApi {
    async fn evaluate(
        &self,
        request: Request<v1::EvaluateRequest>,
    ) -> Result<Response<v1::EvaluateResponse>, Status> {
        require_version(request.get_ref().api_version)?;
        let submission = submission(request.get_ref().job.as_ref())?;
        let decision = lock(&self.control)?
            .evaluate(&submission)
            .map_err(|error| ControlApiError::Control(error).status())?;
        Ok(Response::new(v1::EvaluateResponse {
            api_version: API_VERSION,
            effect: decision.effect.as_str().to_owned(),
            policy_version: decision.policy_version,
            reason_code: decision.reason_code.to_owned(),
        }))
    }

    async fn submit(
        &self,
        request: Request<v1::SubmitRequest>,
    ) -> Result<Response<v1::SubmitResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        let submission = submission(message.job.as_ref())?;
        let approval = approval(&message.approval_json)?;
        let submitted = lock(&self.control)?
            .submit(
                &submission,
                approval.as_ref(),
                message.ttl_ms,
                message.now_ms,
            )
            .map_err(|error| ControlApiError::Control(error).status())?;
        let envelope = GrantEnvelope::new(
            submitted.authorization.grant.clone(),
            submitted.authorization.approval.clone(),
        )
        .and_then(|envelope| envelope.to_json().map(|json| (envelope, json)))
        .map_err(|error| ControlApiError::Authorization(error).status())?;
        Ok(Response::new(v1::SubmitResponse {
            api_version: API_VERSION,
            job: Some(job_view(&submitted.job)),
            authorization_json: envelope.1,
            grant_nonce: envelope.0.grant.binding.nonce,
        }))
    }

    async fn get_job(
        &self,
        request: Request<v1::GetJobRequest>,
    ) -> Result<Response<v1::JobResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        let control = lock(&self.control)?;
        let job = control
            .store()
            .job(&message.tenant_id, &message.job_id)
            .ok_or_else(|| Status::not_found("job_not_found"))?;
        Ok(Response::new(v1::JobResponse {
            api_version: API_VERSION,
            job: Some(job_view(job)),
        }))
    }

    async fn pending_jobs(
        &self,
        request: Request<v1::PendingJobsRequest>,
    ) -> Result<Response<v1::PendingJobsResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        let jobs = lock(&self.control)?
            .store()
            .pending_jobs(&message.tenant_id);
        Ok(Response::new(v1::PendingJobsResponse {
            api_version: API_VERSION,
            jobs: jobs.iter().map(job_view).collect(),
        }))
    }

    async fn prepare_dispatch(
        &self,
        request: Request<v1::PrepareDispatchRequest>,
    ) -> Result<Response<v1::PrepareDispatchResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        let control = lock(&self.control)?;
        let mut plans = Vec::new();
        for job in control.store().pending_jobs(&message.tenant_id) {
            let Some(authorization) = control
                .store()
                .job_authorization(&job.tenant_id, &job.job_id)
            else {
                continue;
            };
            if !persisted_grant_matches_job(authorization, &job) {
                continue;
            }
            let binding = &authorization.grant.binding;
            let envelope =
                GrantEnvelope::new(authorization.grant.clone(), authorization.approval.clone())
                    .and_then(|envelope| envelope.to_json().map(|json| (envelope, json)))
                    .map_err(|error| ControlApiError::Authorization(error).status())?;
            plans.push(v1::DispatchPlan {
                job_id: job.job_id,
                operation_id: job.operation_id,
                operation_version: job.operation_version,
                parameter_hash: job.parameter_hash,
                playbook_version: binding.playbook_version,
                authorization_json: envelope.1,
                expires_at_unix_ms: binding.expires_at_unix_ms,
                nonce: binding.nonce.clone(),
            });
        }
        Ok(Response::new(v1::PrepareDispatchResponse {
            api_version: API_VERSION,
            plans,
        }))
    }

    async fn reconcile(
        &self,
        request: Request<v1::ReconcileRequest>,
    ) -> Result<Response<v1::ReconcileResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        let resolution = reconciliation_resolution(&message.resolution)?;
        let job = lock(&self.control)?
            .reconcile(
                &message.tenant_id,
                &message.job_id,
                resolution,
                optional(message.reason_code.clone()).as_deref(),
                message.now_ms,
            )
            .map_err(|error| ControlApiError::Control(error).status())?;
        Ok(Response::new(v1::ReconcileResponse {
            api_version: API_VERSION,
            job: Some(job_view(&job)),
            resolution: resolution.as_str().to_owned(),
        }))
    }

    async fn record_result(
        &self,
        request: Request<v1::RecordResultRequest>,
    ) -> Result<Response<v1::JobResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        let status = result_status(&message.status)?;
        let job = lock(&self.control)?
            .record_result(
                &message.tenant_id,
                &message.job_id,
                status,
                optional(message.error_code.clone()).as_deref(),
                message.now_ms,
            )
            .map_err(|error| ControlApiError::Control(error).status())?;
        Ok(Response::new(v1::JobResponse {
            api_version: API_VERSION,
            job: Some(job_view(&job)),
        }))
    }

    async fn cancel(
        &self,
        request: Request<v1::CancelRequest>,
    ) -> Result<Response<v1::JobResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        let job = lock(&self.control)?
            .cancel_job(
                &message.tenant_id,
                &message.job_id,
                optional(message.reason_code.clone()).as_deref(),
                message.now_ms,
            )
            .map_err(|error| ControlApiError::Control(error).status())?;
        Ok(Response::new(v1::JobResponse {
            api_version: API_VERSION,
            job: Some(job_view(&job)),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{
        Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet, TrustedKey,
    };
    use agent_control::ControlStore;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
    const NOW: u64 = 1_700_000_000_000;
    const HASH: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
    const TTL: u64 = 60_000;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> Self {
            let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "agent-control-api-test-{}-{}-{}",
                std::process::id(),
                nanos,
                unique
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self { path }
        }

        fn store_path(&self) -> PathBuf {
            self.path.join("control.jsonl")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn seeded(path: &std::path::Path) -> ControlStore {
        let mut store = ControlStore::open(path).expect("store");
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "ab".repeat(32), NOW)
            .expect("agent");
        store
    }

    fn authorizer(effect: PolicyEffect) -> (Authorizer, TrustedKey) {
        let issuer = GrantIssuer::from_seed("key-1", [9u8; 32]).expect("issuer");
        let trusted = TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted");
        let policy = PolicySet::new(
            7,
            vec![
                PolicyRule::new("tenant-a", "prod", "host.uptime.inspect", 1, effect)
                    .expect("rule"),
            ],
        )
        .expect("policy");
        (Authorizer::new(policy, issuer), trusted)
    }

    fn identity(job_id: &str) -> v1::JobIdentity {
        v1::JobIdentity {
            api_version: API_VERSION,
            tenant_id: "tenant-a".to_owned(),
            host_id: "host-1".to_owned(),
            agent_id: "agent-1".to_owned(),
            job_id: job_id.to_owned(),
            operation_id: "host.uptime.inspect".to_owned(),
            operation_version: 1,
            parameter_hash: HASH.to_owned(),
            playbook_version: 3,
        }
    }

    async fn start_api(
        store: ControlStore,
        effect: PolicyEffect,
    ) -> (
        v1::control_api_client::ControlApiClient<tonic::transport::Channel>,
        TrustedKey,
    ) {
        let (authorizer, trusted) = authorizer(effect);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let control = ControlPlane::from_store(store, authorizer);
        let router =
            tonic::transport::Server::builder().add_service(server(ControlApi::new(control)));
        tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        let channel =
            tonic::transport::Channel::from_shared(format!("http://127.0.0.1:{}", address.port()))
                .expect("endpoint")
                .connect()
                .await
                .expect("connect");
        (
            v1::control_api_client::ControlApiClient::new(channel),
            trusted,
        )
    }

    #[tokio::test]
    async fn version_is_checked_before_any_state_change() {
        let dir = TempDir::new();
        let (mut client, _) = start_api(seeded(&dir.store_path()), PolicyEffect::Allow).await;

        let mut request = v1::SubmitRequest {
            api_version: API_VERSION + 1,
            job: Some(identity("job-1")),
            ttl_ms: TTL,
            now_ms: NOW + 1,
            approval_json: Vec::new(),
        };
        let error = client.submit(request.clone()).await.expect_err("version");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("api_version_unsupported"));

        request.api_version = API_VERSION;
        let response = client.submit(request).await.expect("submit").into_inner();
        assert_eq!(response.api_version, API_VERSION);
        assert_eq!(response.job.expect("job").state, "created");
        let envelope = GrantEnvelope::from_json(&response.authorization_json).expect("envelope");
        assert_eq!(envelope.grant.binding.job_id, "job-1");
        assert_eq!(envelope.grant.binding.playbook_version, 3);
        assert_eq!(response.grant_nonce, envelope.grant.binding.nonce);
    }

    #[tokio::test]
    async fn prepare_dispatch_returns_a_plan_that_builds_a_wire_assignment() {
        let dir = TempDir::new();
        let (mut client, trusted) = start_api(seeded(&dir.store_path()), PolicyEffect::Allow).await;
        client
            .submit(v1::SubmitRequest {
                api_version: API_VERSION,
                job: Some(identity("job-1")),
                ttl_ms: TTL,
                now_ms: NOW + 1,
                approval_json: Vec::new(),
            })
            .await
            .expect("submit");

        let pending = client
            .pending_jobs(v1::PendingJobsRequest {
                api_version: API_VERSION,
                tenant_id: "tenant-a".to_owned(),
            })
            .await
            .expect("pending")
            .into_inner();
        assert_eq!(pending.jobs.len(), 1);

        let plans = client
            .prepare_dispatch(v1::PrepareDispatchRequest {
                api_version: API_VERSION,
                tenant_id: "tenant-a".to_owned(),
            })
            .await
            .expect("plans")
            .into_inner();
        assert_eq!(plans.plans.len(), 1);
        let plan = &plans.plans[0];
        assert_eq!(plan.job_id, "job-1");
        let assignment = assignment_from_plan(plan, NOW + 2).expect("assignment");
        assert_eq!(assignment.operation_id, "host.uptime.inspect");
        assert_eq!(assignment.playbook_version, 3);
        assert_eq!(assignment.authorization_json, plan.authorization_json);

        let mut verifier = agent_authorization::GrantVerifier::new(trusted);
        let verified = agent_gate::verify_assignment(
            &agent_gate::SessionBinding {
                tenant_id: "tenant-a",
                host_id: "host-1",
                environment: "prod",
                agent_id: "agent-1",
            },
            &assignment,
            &mut verifier,
            NOW + 2,
        )
        .expect("verify");
        assert_eq!(verified.authorization.job_id, "job-1");
    }

    #[tokio::test]
    async fn reconciliation_and_results_are_explicit() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let mut store = seeded(&path);
        store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-1",
                "host.uptime.inspect",
                1,
                HASH,
                NOW + 1,
            )
            .expect("job");
        let request = agent_authorization::AuthorizationRequest::new(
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
        .expect("request");
        let (authorizer, _) = authorizer(PolicyEffect::Allow);
        let grant = authorizer
            .authorize(&request, None, NOW + 1, TTL)
            .expect("grant");
        store
            .authorize_job(grant, None, NOW + 1)
            .expect("authorize");
        store
            .mark_dispatched("tenant-a", "job-1", "ses_1", NOW + 2)
            .expect("dispatch");

        let (mut client, _) = start_api(store, PolicyEffect::Allow).await;
        let first = client
            .reconcile(v1::ReconcileRequest {
                api_version: API_VERSION,
                tenant_id: "tenant-a".to_owned(),
                job_id: "job-1".to_owned(),
                resolution: "confirmed_delivered".to_owned(),
                reason_code: "operator_confirmed".to_owned(),
                now_ms: NOW + 3,
            })
            .await
            .expect("reconcile")
            .into_inner();
        assert_eq!(first.job.as_ref().expect("job").state, "dispatched");
        let second = client
            .reconcile(v1::ReconcileRequest {
                api_version: API_VERSION,
                tenant_id: "tenant-a".to_owned(),
                job_id: "job-1".to_owned(),
                resolution: "confirmed_delivered".to_owned(),
                reason_code: "operator_confirmed".to_owned(),
                now_ms: NOW + 4,
            })
            .await
            .expect("idempotent")
            .into_inner();
        assert_eq!(second, first);

        let result = client
            .record_result(v1::RecordResultRequest {
                api_version: API_VERSION,
                tenant_id: "tenant-a".to_owned(),
                job_id: "job-1".to_owned(),
                status: "ok".to_owned(),
                error_code: String::new(),
                now_ms: NOW + 5,
            })
            .await
            .expect("result")
            .into_inner();
        assert_eq!(result.job.expect("job").state, "succeeded");

        let error = client
            .reconcile(v1::ReconcileRequest {
                api_version: API_VERSION,
                tenant_id: "tenant-a".to_owned(),
                job_id: "job-1".to_owned(),
                resolution: "unknown_outcome".to_owned(),
                reason_code: String::new(),
                now_ms: NOW + 6,
            })
            .await
            .expect_err("terminal job cannot be reconciled");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}
