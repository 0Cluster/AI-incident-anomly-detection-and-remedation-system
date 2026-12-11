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

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use agent_authorization::{Approval, AuthorizationError, GrantEnvelope};
use agent_contracts::{JobAssignment, MAX_MESSAGE_BYTES, ResultStatus, validate_id};
use agent_control::{
    ControlJob, InventoryMetadata, ManagedHealthCheck, ManagedMetricSample, ManagedService,
    ReconciliationResolution,
};
use agent_control_plane::{ControlPlane, ControlPlaneError, JobSubmission};
use agent_dispatch::{
    DispatchError, DispatchFailurePolicy, DispatchPlan as SharedPlan, mark_dispatched,
    prepare as prepare_dispatch, send_failure,
};
use agent_transport::TransportService;
use sha2::{Digest, Sha256};
use tonic::service::Interceptor;
use tonic::transport::{Certificate, Identity, ServerTlsConfig};
use tonic::{Request, Response, Status};

pub use v1::control_api_server::ControlApiServer as ServerService;

/// Every request in this crate must carry this version.
pub const API_VERSION: u32 = 1;
pub const API_TOKEN_PREFIX: &str = "ctl_";
/// Response bounds for host inventory reads.
pub const MAX_HOSTS_PER_RESPONSE: usize = 1_000;
pub const MAX_AGENTS_PER_HOST: usize = 256;
pub const MAX_API_TOKEN_CHARS: usize = 128;
pub const DEFAULT_METRIC_QUERY_LIMIT: usize = 256;
pub const DEFAULT_LOG_QUERY_LIMIT: usize = 32;

/// The tenant a caller authenticated as. Injected into every request by
/// [`ApiAuth`] and compared with the tenant named in the request body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedTenant(pub String);

fn token_hash(token: &str) -> String {
    let digest = Sha256::digest(token.as_bytes());
    let mut output = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

/// The full authenticated principal when an OIDC authenticator is used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedPrincipal(pub agent_authn::Principal);

/// Bearer-token authentication for the control API.
///
/// Only SHA-256 token hashes are retained. A token is bound to exactly one
/// tenant, and every request body must name that same tenant. Tokens are
/// returned nowhere and are redacted from `Debug`.
#[derive(Clone)]
pub struct ApiAuth {
    token_hashes: Arc<HashMap<String, String>>,
}

impl ApiAuth {
    /// Build the authority from `(tenant, plaintext token)` pairs.
    pub fn new(
        tokens: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
    ) -> Result<Self, ControlApiError> {
        let mut token_hashes = HashMap::new();
        for (tenant, token) in tokens {
            let tenant = tenant.as_ref();
            let token = token.as_ref();
            validate_id(tenant, "tenant_id")
                .map_err(|_| ControlApiError::InvalidField("tenant_id"))?;
            if !token.starts_with(API_TOKEN_PREFIX)
                || token.chars().count() > MAX_API_TOKEN_CHARS
                || token.chars().count() <= API_TOKEN_PREFIX.len()
            {
                return Err(ControlApiError::InvalidField("api_token"));
            }
            let hash = token_hash(token);
            if token_hashes.insert(hash, tenant.to_owned()).is_some() {
                return Err(ControlApiError::InvalidField("duplicate_api_token"));
            }
        }
        Ok(Self {
            token_hashes: Arc::new(token_hashes),
        })
    }

    /// The hash persisted for a plaintext token, for offline provisioning.
    pub fn hash_for(token: &str) -> String {
        token_hash(token)
    }

    pub fn token_count(&self) -> usize {
        self.token_hashes.len()
    }
}

impl fmt::Debug for ApiAuth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ApiAuth")
            .field("token_count", &self.token_hashes.len())
            .field("tokens", &"<redacted>")
            .finish()
    }
}

impl Interceptor for ApiAuth {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let header = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| Status::unauthenticated("api_token_required"))?;
        let token = header
            .strip_prefix("Bearer ")
            .ok_or_else(|| Status::unauthenticated("api_token_invalid"))?;
        let tenant = self
            .token_hashes
            .get(&token_hash(token))
            .ok_or_else(|| Status::unauthenticated("api_token_invalid"))?;
        request
            .extensions_mut()
            .insert(AuthenticatedTenant(tenant.clone()));
        Ok(request)
    }
}

/// OIDC/JWT authentication for the control API.
///
/// The verifier owns the bounded JWKS cache; this interceptor only maps a
/// verified principal into request extensions. Tenant consistency with the
/// request body is still enforced by the handlers.
#[derive(Clone)]
pub struct OidcAuth {
    verifier: Arc<agent_authn::OidcVerifier>,
}

impl OidcAuth {
    pub fn new(verifier: Arc<agent_authn::OidcVerifier>) -> Self {
        Self { verifier }
    }
}

impl fmt::Debug for OidcAuth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcAuth")
            .field("verifier", &"<redacted>")
            .finish()
    }
}

impl Interceptor for OidcAuth {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let header = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok());
        let principal = self
            .verifier
            .authenticate(header)
            .map_err(|error| Status::unauthenticated(error.code()))?;
        request
            .extensions_mut()
            .insert(AuthenticatedTenant(principal.tenant_id.clone()));
        request
            .extensions_mut()
            .insert(AuthenticatedPrincipal(principal));
        Ok(request)
    }
}

/// Build a server TLS configuration that requires a client certificate signed
/// by the supplied CA. The caller supplies certificate material from its own
/// custody process.
pub fn server_tls_config(
    certificate_pem: impl AsRef<[u8]>,
    private_key_pem: impl AsRef<[u8]>,
    client_ca_pem: impl AsRef<[u8]>,
) -> ServerTlsConfig {
    ServerTlsConfig::new()
        .identity(Identity::from_pem(
            certificate_pem.as_ref(),
            private_key_pem.as_ref(),
        ))
        .client_ca_root(Certificate::from_pem(client_ca_pem.as_ref()))
        .client_auth_optional(false)
}

#[derive(Debug, thiserror::Error)]
pub enum ControlApiError {
    #[error("unsupported control API version {0}")]
    UnsupportedVersion(u32),
    #[error("invalid field: {0}")]
    InvalidField(&'static str),
    #[error(transparent)]
    Control(#[from] ControlPlaneError),
    #[error(transparent)]
    Dispatch(#[from] DispatchError),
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
            Self::Dispatch(error) => error.code(),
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

fn authenticated_tenant<T>(request: &Request<T>) -> Result<&AuthenticatedTenant, Status> {
    request
        .extensions()
        .get::<AuthenticatedTenant>()
        .ok_or_else(|| Status::unauthenticated("api_token_required"))
}

fn require_tenant<T>(request: &Request<T>, tenant_id: &str) -> Result<(), Status> {
    let authenticated = authenticated_tenant(request)?;
    if authenticated.0 != tenant_id {
        return Err(Status::permission_denied("tenant_mismatch"));
    }
    Ok(())
}

fn lock(control: &Mutex<ControlPlane>) -> Result<std::sync::MutexGuard<'_, ControlPlane>, Status> {
    control
        .lock()
        .map_err(|_| Status::internal("control_state_poisoned"))
}

/// Build a bounded protobuf job view from a control-store job.
pub fn job_view_from(job: &ControlJob) -> v1::JobView {
    job_view(job)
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

fn pressure_view(pressure: &agent_control::ManagedPressure) -> v1::ServicePressureView {
    v1::ServicePressureView {
        cpu_some_avg10: pressure.cpu_some_avg10.unwrap_or(0.0),
        memory_some_avg10: pressure.memory_some_avg10.unwrap_or(0.0),
        io_some_avg10: pressure.io_some_avg10.unwrap_or(0.0),
        cpu_present: pressure.cpu_some_avg10.is_some(),
        memory_present: pressure.memory_some_avg10.is_some(),
        io_present: pressure.io_some_avg10.is_some(),
    }
}

/// Public projection used by the read-only control API subset.
pub fn metric_view_from(sample: &ManagedMetricSample) -> v1::ServiceMetricView {
    metric_view(sample)
}

fn metric_view(sample: &ManagedMetricSample) -> v1::ServiceMetricView {
    v1::ServiceMetricView {
        instance_id: sample.instance_id.clone(),
        pid: sample.pid,
        sampled_at_unix_ms: sample.sampled_at_unix_ms,
        cpu_percent: sample.cpu_percent.unwrap_or(0.0),
        cpu_measured: sample.cpu_percent.is_some(),
        rss_kib: sample.rss_kib.unwrap_or(0),
        threads: sample.threads.unwrap_or(0),
        fd_count: sample.fd_count.unwrap_or(0),
        uptime_ms: sample.uptime_ms.unwrap_or(0),
        vsz_kib: sample.vsz_kib.unwrap_or(0),
        io_read_bytes: sample.io_read_bytes.unwrap_or(0),
        io_write_bytes: sample.io_write_bytes.unwrap_or(0),
        pressure: sample.pressure.as_ref().map(pressure_view),
    }
}

fn log_view(line: &agent_control::ManagedLogLine) -> v1::ServiceLogView {
    v1::ServiceLogView {
        service_id: line.service_id.clone(),
        source: line.source.clone(),
        observed_at_unix_ms: line.observed_at_unix_ms,
        line: line.line.clone(),
    }
}

fn health_view(check: &ManagedHealthCheck) -> v1::ServiceHealthView {
    v1::ServiceHealthView {
        check_id: check.check_id.clone(),
        service_id: check.service_id.clone(),
        status: check.status.clone(),
        consecutive_failures: check.consecutive_failures,
        consecutive_successes: check.consecutive_successes,
        last_success: check.last_success,
        latency_ms: check.latency_ms,
        status_code: check.status_code.unwrap_or(0),
        error_code: check.error_code.clone(),
        observed_at_unix_ms: check.observed_at_unix_ms,
    }
}

/// One host with at most [`MAX_AGENTS_PER_HOST`] of its agents.
/// Bounded service summaries for one tenant (no metrics or health).
pub fn list_service_views(
    store: &agent_control::ControlStore,
    tenant_id: &str,
) -> Vec<v1::ServiceView> {
    store
        .services(tenant_id)
        .iter()
        .map(|service| service_view(service, None, &[], &[]))
        .collect()
}

/// Full detail for one service: inventory, metadata, bounded metrics, health.
pub fn service_detail_view(
    store: &agent_control::ControlStore,
    tenant_id: &str,
    service_id: &str,
) -> Option<v1::ServiceView> {
    let service = store.service(tenant_id, service_id)?;
    let metadata = store
        .inventory_metadata(tenant_id)
        .into_iter()
        .find(|metadata| {
            metadata.host_id == service.host_id && metadata.agent_id == service.agent_id
        });
    let metrics = store.service_metrics(tenant_id, service_id);
    let health = store.service_health(tenant_id, service_id);
    Some(service_view(service, metadata.as_ref(), &metrics, &health))
}

/// Bounded host views with their agents for one tenant.
pub fn list_host_views(store: &agent_control::ControlStore, tenant_id: &str) -> Vec<v1::HostView> {
    let agents = store.agents(tenant_id);
    store
        .hosts(tenant_id)
        .iter()
        .take(MAX_HOSTS_PER_RESPONSE)
        .map(|host| host_view(host, &agents))
        .collect()
}

/// One host view, or `None` when the tenant does not own that host.
pub fn host_detail_view(
    store: &agent_control::ControlStore,
    tenant_id: &str,
    host_id: &str,
) -> Option<v1::HostView> {
    let host = store.host(tenant_id, host_id)?;
    Some(host_view(host, &store.agents(tenant_id)))
}

fn host_view(
    host: &agent_control::HostRecord,
    agents: &[agent_control::AgentRecord],
) -> v1::HostView {
    let agents = agents
        .iter()
        .filter(|agent| agent.host_id == host.host_id)
        .take(MAX_AGENTS_PER_HOST)
        .map(|agent| v1::AgentView {
            agent_id: agent.agent_id.clone(),
            host_id: agent.host_id.clone(),
            environment: agent.environment.clone(),
            registered_at_unix_ms: agent.registered_at_unix_ms,
        })
        .collect();
    v1::HostView {
        tenant_id: host.tenant_id.clone(),
        host_id: host.host_id.clone(),
        environment: host.environment.clone(),
        registered_at_unix_ms: host.registered_at_unix_ms,
        agents,
    }
}

fn service_view(
    service: &ManagedService,
    metadata: Option<&InventoryMetadata>,
    metrics: &[ManagedMetricSample],
    health: &[ManagedHealthCheck],
) -> v1::ServiceView {
    v1::ServiceView {
        tenant_id: service.tenant_id.clone(),
        host_id: service.host_id.clone(),
        agent_id: service.agent_id.clone(),
        service_id: service.service_id.clone(),
        observed_at_unix_ms: service.observed_at_unix_ms,
        truncated: service.truncated,
        instance_count: service.instance_count() as u32,
        total_rss_kib: service.total_rss_kib(),
        total_fds: service.total_fds(),
        instances: service
            .instances
            .iter()
            .map(|instance| v1::ServiceInstanceView {
                instance_id: instance.instance_id.clone(),
                pid: instance.pid,
                name: instance.name.clone(),
                executable: instance.executable.clone(),
                cgroup: instance.cgroup.clone(),
                uid: instance.uid,
                state: instance.state.clone(),
                threads: instance.threads,
                rss_kib: instance.rss_kib,
                fd_count: instance.fd_count,
                uptime_ms: instance.uptime_ms,
                cpu_percent: instance.cpu_percent.unwrap_or(0.0),
                cpu_measured: instance.cpu_percent.is_some(),
                vsz_kib: instance.vsz_kib,
                io_read_bytes: instance.io_read_bytes,
                io_write_bytes: instance.io_write_bytes,
                listening_ports: instance.listening_ports.clone(),
                pressure: instance.pressure.as_ref().map(pressure_view),
                container_id: instance.container_id.clone(),
            })
            .collect(),
        systemd_units: metadata
            .into_iter()
            .flat_map(|metadata| &metadata.systemd_units)
            .map(|unit| v1::SystemdUnitView {
                unit: unit.unit.clone(),
                description: unit.description.clone(),
                state: unit.state.clone(),
                instances: unit.instances,
            })
            .collect(),
        containers: metadata
            .into_iter()
            .flat_map(|metadata| &metadata.containers)
            .map(|container| v1::ContainerView {
                container_id: container.container_id.clone(),
                service_id: container.service_id.clone(),
                name: container.name.clone(),
                image: container.image.clone(),
                state: container.state.clone(),
            })
            .collect(),
        registered_services: metadata
            .into_iter()
            .flat_map(|metadata| &metadata.registered_services)
            .map(|service| v1::RegisteredServiceView {
                service_id: service.service_id.clone(),
                display_name: service.display_name.clone(),
                description: service.description.clone(),
            })
            .collect(),
        metrics: metrics.iter().map(metric_view).collect(),
        health: health.iter().map(health_view).collect(),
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
    let shared = SharedPlan {
        job_id: plan.job_id.clone(),
        operation_id: plan.operation_id.clone(),
        operation_version: plan.operation_version,
        parameter_hash: plan.parameter_hash.clone(),
        playbook_version: plan.playbook_version,
        authorization_json: plan.authorization_json.clone(),
        expires_at_unix_ms: plan.expires_at_unix_ms,
        nonce: plan.nonce.clone(),
        arguments_json: plan.arguments_json.clone(),
    };
    Ok(shared.assignment(now_ms)?)
}

/// Versioned control API service. Clone-free on purpose: the durable store
/// holds an exclusive file lock and is owned by one service instance.
pub struct ControlApi {
    control: Mutex<ControlPlane>,
    transport: Option<TransportService>,
    dispatch_policy: DispatchFailurePolicy,
}

impl ControlApi {
    pub fn new(control: ControlPlane) -> Self {
        Self {
            control: Mutex::new(control),
            transport: None,
            dispatch_policy: DispatchFailurePolicy::default(),
        }
    }

    /// Attach the mTLS transport used by the `Dispatch` RPC. Without one,
    /// dispatch is unavailable and the API only prepares plans.
    pub fn with_transport(mut self, transport: TransportService) -> Self {
        self.transport = Some(transport);
        self
    }

    pub fn with_dispatch_failure_policy(mut self, policy: DispatchFailurePolicy) -> Self {
        self.dispatch_policy = policy;
        self
    }

    pub fn into_control(self) -> ControlPlane {
        self.control
            .into_inner()
            .expect("control state is not poisoned")
    }
}

/// The generated server type after the authentication interceptor is applied.
pub type AuthenticatedServer = tonic::service::interceptor::InterceptedService<
    v1::control_api_server::ControlApiServer<ControlApi>,
    ApiAuth,
>;

/// Build a server that authenticates every call before dispatching it.
pub fn server(service: ControlApi, auth: ApiAuth) -> AuthenticatedServer {
    tonic::service::interceptor::InterceptedService::new(
        v1::control_api_server::ControlApiServer::new(service)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES),
        auth,
    )
}

#[tonic::async_trait]
impl v1::control_api_server::ControlApi for ControlApi {
    async fn evaluate(
        &self,
        request: Request<v1::EvaluateRequest>,
    ) -> Result<Response<v1::EvaluateResponse>, Status> {
        require_version(request.get_ref().api_version)?;
        let tenant = request
            .get_ref()
            .job
            .as_ref()
            .map(|job| job.tenant_id.clone())
            .unwrap_or_default();
        require_tenant(&request, &tenant)?;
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
        let tenant = message
            .job
            .as_ref()
            .map(|job| job.tenant_id.clone())
            .unwrap_or_default();
        require_tenant(&request, &tenant)?;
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
        require_tenant(&request, &message.tenant_id)?;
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
        require_tenant(&request, &message.tenant_id)?;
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
        require_tenant(&request, &message.tenant_id)?;
        let plans = {
            let control = lock(&self.control)?;
            prepare_dispatch(control.store(), &message.tenant_id)
                .map_err(|error| ControlApiError::Dispatch(error).status())?
        };
        let plans = plans
            .into_iter()
            .map(|plan| v1::DispatchPlan {
                job_id: plan.job_id,
                operation_id: plan.operation_id,
                operation_version: plan.operation_version,
                parameter_hash: plan.parameter_hash,
                playbook_version: plan.playbook_version,
                authorization_json: plan.authorization_json,
                expires_at_unix_ms: plan.expires_at_unix_ms,
                nonce: plan.nonce,
                arguments_json: plan.arguments_json,
            })
            .collect();
        Ok(Response::new(v1::PrepareDispatchResponse {
            api_version: API_VERSION,
            plans,
        }))
    }

    async fn dispatch(
        &self,
        request: Request<v1::DispatchRequest>,
    ) -> Result<Response<v1::DispatchResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let transport = self
            .transport
            .clone()
            .ok_or_else(|| Status::failed_precondition("transport_unavailable"))?;
        let plans = {
            let control = lock(&self.control)?;
            prepare_dispatch(control.store(), &message.tenant_id)
                .map_err(|error| ControlApiError::Dispatch(error).status())?
        };

        let mut outcomes = Vec::with_capacity(plans.len());
        for plan in plans {
            let assignment = plan
                .assignment(message.now_ms)
                .map_err(|error| ControlApiError::Dispatch(error).status())?;
            {
                let mut control = lock(&self.control)?;
                mark_dispatched(
                    control.store_mut(),
                    &message.tenant_id,
                    &plan.job_id,
                    &message.session_id,
                    message.now_ms,
                )
                .map_err(|error| ControlApiError::Dispatch(error).status())?;
            }
            let status = match transport
                .assign(&message.session_id, assignment, message.now_ms)
                .await
            {
                Ok(_) => "dispatched",
                Err(_) => {
                    let mut control = lock(&self.control)?;
                    let _ = send_failure(
                        control.store_mut(),
                        &message.tenant_id,
                        &plan.job_id,
                        self.dispatch_policy,
                        message.now_ms,
                    );
                    "send_failed"
                }
            };
            outcomes.push(v1::DispatchOutcomeView {
                job_id: plan.job_id,
                status: status.to_owned(),
                uncertain: false,
            });
        }
        Ok(Response::new(v1::DispatchResponse {
            api_version: API_VERSION,
            outcomes,
        }))
    }

    async fn reconcile(
        &self,
        request: Request<v1::ReconcileRequest>,
    ) -> Result<Response<v1::ReconcileResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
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
        require_tenant(&request, &message.tenant_id)?;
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

    async fn get_job_lease(
        &self,
        request: Request<v1::GetJobLeaseRequest>,
    ) -> Result<Response<v1::JobLeaseResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let lease = lock(&self.control)?
            .store()
            .lease(&message.tenant_id, &message.job_id, message.now_ms)
            .cloned();
        Ok(Response::new(v1::JobLeaseResponse {
            api_version: API_VERSION,
            lease: lease.map(|lease| v1::JobLeaseView {
                tenant_id: lease.tenant_id,
                job_id: lease.job_id,
                holder_id: lease.holder_id,
                epoch: lease.epoch,
                acquired_at_unix_ms: lease.acquired_at_unix_ms,
                expires_at_unix_ms: lease.expires_at_unix_ms,
            }),
        }))
    }

    async fn verify(
        &self,
        request: Request<v1::VerifyRequest>,
    ) -> Result<Response<v1::JobResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let outcome = match message.outcome.as_str() {
            "succeeded" => agent_control::ControlJobState::Succeeded,
            "failed" => agent_control::ControlJobState::Failed,
            "unknown_outcome" => agent_control::ControlJobState::UnknownOutcome,
            _ => return Err(Status::invalid_argument("outcome_invalid")),
        };
        let job = lock(&self.control)?
            .record_verification(
                &message.tenant_id,
                &message.job_id,
                outcome,
                &message.evidence_ref,
                optional(message.reason_code.clone()).as_deref(),
                message.now_ms,
            )
            .map_err(|error| ControlApiError::Control(error).status())?;
        Ok(Response::new(v1::JobResponse {
            api_version: API_VERSION,
            job: Some(job_view(&job)),
        }))
    }

    async fn list_services(
        &self,
        request: Request<v1::ListServicesRequest>,
    ) -> Result<Response<v1::ListServicesResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let services = list_service_views(lock(&self.control)?.store(), &message.tenant_id);
        Ok(Response::new(v1::ListServicesResponse {
            api_version: API_VERSION,
            services,
        }))
    }

    async fn get_service(
        &self,
        request: Request<v1::GetServiceRequest>,
    ) -> Result<Response<v1::ServiceResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let control = lock(&self.control)?;
        let view = service_detail_view(control.store(), &message.tenant_id, &message.service_id)
            .ok_or_else(|| Status::not_found("service_not_found"))?;
        Ok(Response::new(v1::ServiceResponse {
            api_version: API_VERSION,
            service: Some(view),
        }))
    }

    async fn query_service_metrics(
        &self,
        request: Request<v1::QueryServiceMetricsRequest>,
    ) -> Result<Response<v1::QueryServiceMetricsResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let limit = if message.limit == 0 {
            DEFAULT_METRIC_QUERY_LIMIT
        } else {
            (message.limit as usize).min(agent_control::MAX_METRIC_QUERY_RESULTS)
        };
        let result = lock(&self.control)?
            .store()
            .query_service_metrics(
                &message.tenant_id,
                &message.service_id,
                message.from_unix_ms,
                (message.to_unix_ms != 0).then_some(message.to_unix_ms),
                limit,
            )
            .map_err(|error| ControlApiError::Control(error.into()).status())?;
        Ok(Response::new(v1::QueryServiceMetricsResponse {
            api_version: API_VERSION,
            metrics: result.samples.iter().map(metric_view).collect(),
            truncated: result.truncated,
            scanned_records: result.scanned_records,
        }))
    }

    async fn query_service_logs(
        &self,
        request: Request<v1::QueryServiceLogsRequest>,
    ) -> Result<Response<v1::QueryServiceLogsResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let limit = if message.limit == 0 {
            DEFAULT_LOG_QUERY_LIMIT
        } else {
            (message.limit as usize).min(agent_control::MAX_LOG_HISTORY)
        };
        let lines = lock(&self.control)?.store().service_logs(
            &message.tenant_id,
            &message.service_id,
            limit,
        );
        Ok(Response::new(v1::QueryServiceLogsResponse {
            api_version: API_VERSION,
            lines: lines.iter().map(log_view).collect(),
        }))
    }

    async fn list_hosts(
        &self,
        request: Request<v1::ListHostsRequest>,
    ) -> Result<Response<v1::ListHostsResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let hosts = list_host_views(lock(&self.control)?.store(), &message.tenant_id);
        Ok(Response::new(v1::ListHostsResponse {
            api_version: API_VERSION,
            hosts,
        }))
    }

    async fn get_host(
        &self,
        request: Request<v1::GetHostRequest>,
    ) -> Result<Response<v1::HostResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let host = host_detail_view(
            lock(&self.control)?.store(),
            &message.tenant_id,
            &message.host_id,
        )
        .ok_or_else(|| Status::not_found("host_not_found"))?;
        Ok(Response::new(v1::HostResponse {
            api_version: API_VERSION,
            host: Some(host),
        }))
    }

    async fn get_revocation_list(
        &self,
        request: Request<v1::GetRevocationListRequest>,
    ) -> Result<Response<v1::GetRevocationListResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
        let transport = self
            .transport
            .as_ref()
            .ok_or_else(|| Status::unavailable("transport_unavailable"))?;
        let crl = transport
            .revocation_list(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|duration| duration.as_millis() as u64)
                    .unwrap_or(0),
            )
            .map_err(|error| Status::internal(error.code()))?
            .unwrap_or_default();
        Ok(Response::new(v1::GetRevocationListResponse {
            api_version: API_VERSION,
            crl_pem: crl,
        }))
    }

    async fn cancel(
        &self,
        request: Request<v1::CancelRequest>,
    ) -> Result<Response<v1::JobResponse>, Status> {
        let message = request.get_ref();
        require_version(message.api_version)?;
        require_tenant(&request, &message.tenant_id)?;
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
    use agent_dispatch::DispatchFailurePolicy;
    use agent_enrollment::EnrollmentAuthority;
    use agent_journal::Journal;
    use agent_transport::TransportService;
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    };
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

    const TOKEN_A: &str = "ctl_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const TOKEN_B: &str = "ctl_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn authed<T>(message: T, token: &str) -> Request<T> {
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {token}").parse().expect("metadata value"),
        );
        request
    }

    async fn start_api(
        store: ControlStore,
        effect: PolicyEffect,
    ) -> (
        v1::control_api_client::ControlApiClient<tonic::transport::Channel>,
        TrustedKey,
    ) {
        start_api_with(store, effect, None, DispatchFailurePolicy::default()).await
    }

    async fn start_api_with(
        store: ControlStore,
        effect: PolicyEffect,
        transport: Option<TransportService>,
        policy: DispatchFailurePolicy,
    ) -> (
        v1::control_api_client::ControlApiClient<tonic::transport::Channel>,
        TrustedKey,
    ) {
        let (authorizer, trusted) = authorizer(effect);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let mut api = ControlApi::new(ControlPlane::from_store(store, authorizer))
            .with_dispatch_failure_policy(policy);
        if let Some(transport) = transport {
            api = api.with_transport(transport);
        }
        let auth = ApiAuth::new([("tenant-a", TOKEN_A), ("tenant-b", TOKEN_B)]).expect("auth");
        let router = tonic::transport::Server::builder().add_service(server(api, auth));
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
    async fn hosts_and_their_agents_are_listed_per_tenant() {
        let dir = TempDir::new();
        let (mut client, _) = start_api(seeded(&dir.store_path()), PolicyEffect::Allow).await;

        let listed = client
            .list_hosts(authed(
                v1::ListHostsRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect("list hosts")
            .into_inner();
        assert_eq!(listed.api_version, API_VERSION);
        assert_eq!(listed.hosts.len(), 1);
        let host = &listed.hosts[0];
        assert_eq!(host.host_id, "host-1");
        assert_eq!(host.environment, "prod");
        assert_eq!(host.agents.len(), 1);
        assert_eq!(host.agents[0].agent_id, "agent-1");
        assert_eq!(host.agents[0].host_id, "host-1");
        assert!(host.registered_at_unix_ms > 0);

        // Another tenant sees nothing.
        let other = client
            .list_hosts(authed(
                v1::ListHostsRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-b".to_owned(),
                },
                TOKEN_B,
            ))
            .await
            .expect("other tenant")
            .into_inner();
        assert!(other.hosts.is_empty());

        let single = client
            .get_host(authed(
                v1::GetHostRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    host_id: "host-1".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect("get host")
            .into_inner();
        assert_eq!(single.host.expect("host").agents.len(), 1);

        let missing = client
            .get_host(authed(
                v1::GetHostRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    host_id: "missing".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect_err("missing host");
        assert_eq!(missing.code(), tonic::Code::NotFound);

        let mismatch = client
            .list_hosts(authed(
                v1::ListHostsRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_B,
            ))
            .await
            .expect_err("tenant mismatch");
        assert_eq!(mismatch.code(), tonic::Code::PermissionDenied);

        let version = client
            .list_hosts(authed(
                v1::ListHostsRequest {
                    api_version: API_VERSION + 1,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect_err("version");
        assert_eq!(version.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn revocation_list_is_signed_served_and_tenant_scoped() {
        let dir = TempDir::new();
        let journal = Journal::open(dir.path.join("journal.jsonl")).expect("journal");
        let authority =
            agent_pki::CertificateAuthority::generate("control-api-test-ca").expect("ca");
        let transport = TransportService::new(EnrollmentAuthority::new(), journal)
            .with_certificate_authority(authority);
        let (mut client, _) = start_api_with(
            seeded(&dir.store_path()),
            PolicyEffect::Allow,
            Some(transport),
            DispatchFailurePolicy::default(),
        )
        .await;

        let response = client
            .get_revocation_list(authed(
                v1::GetRevocationListRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect("revocation list")
            .into_inner();
        assert_eq!(response.api_version, API_VERSION);
        assert!(response.crl_pem.starts_with("-----BEGIN X509 CRL-----"));
        assert!(response.crl_pem.ends_with("-----END X509 CRL-----\n"));

        let mismatch = client
            .get_revocation_list(authed(
                v1::GetRevocationListRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_B,
            ))
            .await
            .expect_err("tenant mismatch");
        assert_eq!(mismatch.code(), tonic::Code::PermissionDenied);

        let version = client
            .get_revocation_list(authed(
                v1::GetRevocationListRequest {
                    api_version: API_VERSION + 1,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect_err("version");
        assert_eq!(version.code(), tonic::Code::InvalidArgument);

        // Without a transport the API refuses explicitly instead of
        // pretending an empty CRL is authoritative.
        let plain_dir = TempDir::new();
        let (mut plain, _) = start_api(seeded(&plain_dir.store_path()), PolicyEffect::Allow).await;
        let unavailable = plain
            .get_revocation_list(authed(
                v1::GetRevocationListRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect_err("no transport");
        assert_eq!(unavailable.code(), tonic::Code::Unavailable);
        assert_eq!(unavailable.message(), "transport_unavailable");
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
        let error = client
            .submit(authed(request.clone(), TOKEN_A))
            .await
            .expect_err("version");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("api_version_unsupported"));

        request.api_version = API_VERSION;
        let response = client
            .submit(authed(request, TOKEN_A))
            .await
            .expect("submit")
            .into_inner();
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
            .submit(authed(
                v1::SubmitRequest {
                    api_version: API_VERSION,
                    job: Some(identity("job-1")),
                    ttl_ms: TTL,
                    now_ms: NOW + 1,
                    approval_json: Vec::new(),
                },
                TOKEN_A,
            ))
            .await
            .expect("submit");

        let pending = client
            .pending_jobs(authed(
                v1::PendingJobsRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect("pending")
            .into_inner();
        assert_eq!(pending.jobs.len(), 1);

        let plans = client
            .prepare_dispatch(authed(
                v1::PrepareDispatchRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_A,
            ))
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
            .reconcile(authed(
                v1::ReconcileRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    job_id: "job-1".to_owned(),
                    resolution: "confirmed_delivered".to_owned(),
                    reason_code: "operator_confirmed".to_owned(),
                    now_ms: NOW + 3,
                },
                TOKEN_A,
            ))
            .await
            .expect("reconcile")
            .into_inner();
        assert_eq!(first.job.as_ref().expect("job").state, "dispatched");
        let second = client
            .reconcile(authed(
                v1::ReconcileRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    job_id: "job-1".to_owned(),
                    resolution: "confirmed_delivered".to_owned(),
                    reason_code: "operator_confirmed".to_owned(),
                    now_ms: NOW + 4,
                },
                TOKEN_A,
            ))
            .await
            .expect("idempotent")
            .into_inner();
        assert_eq!(second, first);

        let result = client
            .record_result(authed(
                v1::RecordResultRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    job_id: "job-1".to_owned(),
                    status: "ok".to_owned(),
                    error_code: String::new(),
                    now_ms: NOW + 5,
                },
                TOKEN_A,
            ))
            .await
            .expect("result")
            .into_inner();
        assert_eq!(result.job.expect("job").state, "verifying");

        let verified = client
            .verify(authed(
                v1::VerifyRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    job_id: "job-1".to_owned(),
                    outcome: "succeeded".to_owned(),
                    evidence_ref: "verification:job-1".to_owned(),
                    reason_code: String::new(),
                    now_ms: NOW + 6,
                },
                TOKEN_A,
            ))
            .await
            .expect("verify")
            .into_inner();
        assert_eq!(verified.job.expect("job").state, "succeeded");

        let error = client
            .reconcile(authed(
                v1::ReconcileRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    job_id: "job-1".to_owned(),
                    resolution: "unknown_outcome".to_owned(),
                    reason_code: String::new(),
                    now_ms: NOW + 6,
                },
                TOKEN_A,
            ))
            .await
            .expect_err("terminal job cannot be reconciled");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    struct TestPki {
        ca_pem: String,
        server_cert_pem: String,
        server_key_pem: String,
        client_cert_pem: String,
        client_key_pem: String,
    }

    impl TestPki {
        fn generate() -> Self {
            let ca_key = KeyPair::generate().expect("ca key");
            let mut ca_params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
            ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            ca_params
                .distinguished_name
                .push(DnType::CommonName, "control-api-test-ca");
            ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
            let ca_cert = ca_params.self_signed(&ca_key).expect("ca cert");
            let ca_issuer = Issuer::new(ca_params, ca_key);

            let server_key = KeyPair::generate().expect("server key");
            let server_params =
                CertificateParams::new(vec!["localhost".to_owned()]).expect("server params");
            let server_cert = server_params
                .signed_by(&server_key, &ca_issuer)
                .expect("server cert");
            let client_key = KeyPair::generate().expect("client key");
            let client_params =
                CertificateParams::new(vec!["control-client".to_owned()]).expect("client params");
            let client_cert = client_params
                .signed_by(&client_key, &ca_issuer)
                .expect("client cert");
            Self {
                ca_pem: ca_cert.pem(),
                server_cert_pem: server_cert.pem(),
                server_key_pem: server_key.serialize_pem(),
                client_cert_pem: client_cert.pem(),
                client_key_pem: client_key.serialize_pem(),
            }
        }
    }

    #[tokio::test]
    async fn tokens_are_tenant_bound_and_never_logged() {
        let auth = ApiAuth::new([("tenant-a", TOKEN_A)]).expect("auth");
        assert_eq!(auth.token_count(), 1);
        let rendered = format!("{auth:?}");
        assert!(!rendered.contains(TOKEN_A));
        assert!(rendered.contains("<redacted>"));
        assert_eq!(ApiAuth::hash_for(TOKEN_A).len(), 64);
        assert_ne!(ApiAuth::hash_for(TOKEN_A), TOKEN_A);

        let dir = TempDir::new();
        let (authorizer, _) = authorizer(PolicyEffect::Allow);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let control = ControlPlane::from_store(seeded(&dir.store_path()), authorizer);
        let router =
            tonic::transport::Server::builder().add_service(server(ControlApi::new(control), auth));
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
        let mut client = v1::control_api_client::ControlApiClient::new(channel);
        let message = || v1::SubmitRequest {
            api_version: API_VERSION,
            job: Some(identity("job-1")),
            ttl_ms: TTL,
            now_ms: NOW + 1,
            approval_json: Vec::new(),
        };

        let error = client.submit(message()).await.expect_err("no token");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        let unauthenticated = Request::new(message());
        let error = client.submit(unauthenticated).await.expect_err("no token");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);

        let error = client
            .submit(authed(message(), TOKEN_B))
            .await
            .expect_err("unknown token");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);

        let mut cross_tenant = message();
        cross_tenant.job.as_mut().expect("job").tenant_id = "tenant-b".to_owned();
        let error = client
            .submit(authed(cross_tenant, TOKEN_A))
            .await
            .expect_err("tenant mismatch");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);

        client
            .submit(authed(message(), TOKEN_A))
            .await
            .expect("authorized submit");
    }

    #[tokio::test]
    async fn mtls_loopback_requires_a_client_certificate() {
        let dir = TempDir::new();
        let (authorizer, _) = authorizer(PolicyEffect::Allow);
        let pki = TestPki::generate();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let control = ControlPlane::from_store(seeded(&dir.store_path()), authorizer);
        let auth = ApiAuth::new([("tenant-a", TOKEN_A)]).expect("auth");
        let tls = server_tls_config(&pki.server_cert_pem, &pki.server_key_pem, &pki.ca_pem);
        let router = tonic::transport::Server::builder()
            .tls_config(tls)
            .expect("server tls")
            .add_service(server(ControlApi::new(control), auth));
        tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });

        let client_tls = tonic::transport::ClientTlsConfig::new()
            .ca_certificate(tonic::transport::Certificate::from_pem(&pki.ca_pem))
            .identity(tonic::transport::Identity::from_pem(
                &pki.client_cert_pem,
                &pki.client_key_pem,
            ))
            .domain_name("localhost");
        let channel =
            tonic::transport::Channel::from_shared(format!("https://localhost:{}", address.port()))
                .expect("endpoint")
                .tls_config(client_tls)
                .expect("client tls")
                .connect()
                .await
                .expect("mtls connect");
        let mut client = v1::control_api_client::ControlApiClient::new(channel);
        client
            .submit(authed(
                v1::SubmitRequest {
                    api_version: API_VERSION,
                    job: Some(identity("job-1")),
                    ttl_ms: TTL,
                    now_ms: NOW + 1,
                    approval_json: Vec::new(),
                },
                TOKEN_A,
            ))
            .await
            .expect("mtls submit");

        // No client certificate means no gRPC channel and no API call.
        let anonymous = tonic::transport::ClientTlsConfig::new()
            .ca_certificate(tonic::transport::Certificate::from_pem(&pki.ca_pem))
            .domain_name("localhost");
        let channel =
            tonic::transport::Channel::from_shared(format!("https://localhost:{}", address.port()))
                .expect("endpoint")
                .tls_config(anonymous)
                .expect("client tls")
                .connect()
                .await;
        match channel {
            Err(_) => {}
            Ok(channel) => {
                let mut client = v1::control_api_client::ControlApiClient::new(channel);
                let result = client
                    .get_job(authed(
                        v1::GetJobRequest {
                            api_version: API_VERSION,
                            tenant_id: "tenant-a".to_owned(),
                            job_id: "job-1".to_owned(),
                        },
                        TOKEN_A,
                    ))
                    .await;
                assert!(
                    result.is_err(),
                    "a client without a certificate must be rejected"
                );
            }
        }
    }

    fn transport_for_test(label: &str) -> TransportService {
        let path = std::env::temp_dir().join(format!(
            "agent-control-api-dispatch-{label}-{}-{}-{}",
            std::process::id(),
            NOW,
            std::process::id()
        ));
        let journal = Journal::open(path).expect("journal");
        TransportService::new(EnrollmentAuthority::new(), journal)
    }

    async fn submit_job(
        client: &mut v1::control_api_client::ControlApiClient<tonic::transport::Channel>,
        job_id: &str,
    ) {
        client
            .submit(authed(
                v1::SubmitRequest {
                    api_version: API_VERSION,
                    job: Some(identity(job_id)),
                    ttl_ms: TTL,
                    now_ms: NOW + 1,
                    approval_json: Vec::new(),
                },
                TOKEN_A,
            ))
            .await
            .expect("submit");
    }

    #[tokio::test]
    async fn dispatch_rpc_uses_the_shared_coordinator_and_reconciles_failure() {
        let dir = TempDir::new();
        let (mut client, _) = start_api_with(
            seeded(&dir.store_path()),
            PolicyEffect::Allow,
            Some(transport_for_test("default")),
            DispatchFailurePolicy::LeaveDispatched,
        )
        .await;
        submit_job(&mut client, "job-1").await;

        let response = client
            .dispatch(authed(
                v1::DispatchRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    session_id: "ses_missing".to_owned(),
                    now_ms: NOW + 2,
                },
                TOKEN_A,
            ))
            .await
            .expect("dispatch")
            .into_inner();
        assert_eq!(response.api_version, API_VERSION);
        assert_eq!(response.outcomes.len(), 1);
        assert_eq!(response.outcomes[0].status, "send_failed");
        assert!(!response.outcomes[0].uncertain);

        let job = client
            .get_job(authed(
                v1::GetJobRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    job_id: "job-1".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect("get job")
            .into_inner()
            .job
            .expect("job");
        assert_eq!(job.state, "dispatched");

        let resolved = client
            .reconcile(authed(
                v1::ReconcileRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    job_id: "job-1".to_owned(),
                    resolution: "unknown_outcome".to_owned(),
                    reason_code: "operator_unconfirmed".to_owned(),
                    now_ms: NOW + 3,
                },
                TOKEN_A,
            ))
            .await
            .expect("reconcile")
            .into_inner();
        assert_eq!(resolved.job.expect("job").state, "unknown_outcome");
    }

    #[tokio::test]
    async fn dispatch_rpc_can_terminate_a_failed_send_automatically() {
        let dir = TempDir::new();
        let (mut client, _) = start_api_with(
            seeded(&dir.store_path()),
            PolicyEffect::Allow,
            Some(transport_for_test("policy")),
            DispatchFailurePolicy::MarkUnknownOutcome,
        )
        .await;
        submit_job(&mut client, "job-1").await;

        let response = client
            .dispatch(authed(
                v1::DispatchRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    session_id: "ses_missing".to_owned(),
                    now_ms: NOW + 2,
                },
                TOKEN_A,
            ))
            .await
            .expect("dispatch")
            .into_inner();
        assert_eq!(response.outcomes[0].status, "send_failed");

        let job = client
            .get_job(authed(
                v1::GetJobRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    job_id: "job-1".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect("get job")
            .into_inner()
            .job
            .expect("job");
        assert_eq!(job.state, "unknown_outcome");
        assert_eq!(job.error_code, "transport_send_failed");
    }

    #[tokio::test]
    async fn dispatch_requires_an_attached_transport() {
        let dir = TempDir::new();
        let (mut client, _) = start_api(seeded(&dir.store_path()), PolicyEffect::Allow).await;
        submit_job(&mut client, "job-1").await;
        let error = client
            .dispatch(authed(
                v1::DispatchRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    session_id: "ses_missing".to_owned(),
                    now_ms: NOW + 2,
                },
                TOKEN_A,
            ))
            .await
            .expect_err("no transport");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn services_are_listed_read_and_tenant_scoped() {
        use agent_control::{ManagedService, ManagedServiceInstance};

        let dir = TempDir::new();
        let mut store = seeded(&dir.store_path());
        store
            .record_service_inventory(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW,
                false,
                vec![ManagedService {
                    tenant_id: "tenant-a".to_owned(),
                    host_id: "host-1".to_owned(),
                    agent_id: "agent-1".to_owned(),
                    service_id: "unit:worker".to_owned(),
                    observed_at_unix_ms: NOW,
                    truncated: false,
                    instances: vec![ManagedServiceInstance {
                        instance_id: "inst-1".to_owned(),
                        pid: 123,
                        name: "worker".to_owned(),
                        executable: "/usr/bin/worker".to_owned(),
                        cgroup: "/system.slice/worker.service".to_owned(),
                        uid: 1000,
                        state: "sleeping".to_owned(),
                        threads: 4,
                        rss_kib: 2048,
                        fd_count: 9,
                        uptime_ms: 60_000,
                        cpu_percent: Some(3.5),
                        vsz_kib: 4_096,
                        io_read_bytes: 0,
                        io_write_bytes: 0,
                        listening_ports: Vec::new(),
                        pressure: None,
                        container_id: String::new(),
                    }],
                }],
            )
            .expect("record services");

        let (mut client, _) = start_api(store, PolicyEffect::Allow).await;
        let listed = client
            .list_services(authed(
                v1::ListServicesRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect("list")
            .into_inner();
        assert_eq!(listed.services.len(), 1);
        let view = &listed.services[0];
        assert_eq!(view.service_id, "unit:worker");
        assert_eq!(view.instance_count, 1);
        assert_eq!(view.total_rss_kib, 2048);
        assert_eq!(view.total_fds, 9);
        assert_eq!(view.instances[0].cpu_percent, 3.5);
        assert!(view.instances[0].cpu_measured);

        let got = client
            .get_service(authed(
                v1::GetServiceRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    service_id: "unit:worker".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect("get")
            .into_inner()
            .service
            .expect("service");
        assert_eq!(got.agent_id, "agent-1");

        let missing = client
            .get_service(authed(
                v1::GetServiceRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    service_id: "unit:missing".to_owned(),
                },
                TOKEN_A,
            ))
            .await
            .expect_err("missing");
        assert_eq!(missing.code(), tonic::Code::NotFound);

        let other = client
            .list_services(authed(
                v1::ListServicesRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                },
                TOKEN_B,
            ))
            .await;
        assert_eq!(
            other.expect_err("tenant mismatch").code(),
            tonic::Code::PermissionDenied
        );
    }

    #[tokio::test]
    async fn durable_metric_query_is_bounded_and_tenant_scoped() {
        use agent_control::{ManagedMetricSample, ManagedPressure};

        fn sample(at: u64) -> ManagedMetricSample {
            ManagedMetricSample {
                service_id: "unit:worker".to_owned(),
                instance_id: "inst-1".to_owned(),
                pid: 10,
                sampled_at_unix_ms: at,
                cpu_percent: Some(1.25),
                rss_kib: Some(2_048),
                threads: Some(4),
                fd_count: Some(7),
                uptime_ms: Some(60_000),
                vsz_kib: Some(4_096),
                io_read_bytes: Some(100),
                io_write_bytes: Some(200),
                pressure: Some(ManagedPressure {
                    cpu_some_avg10: Some(0.5),
                    memory_some_avg10: None,
                    io_some_avg10: Some(1.0),
                }),
            }
        }

        let dir = TempDir::new();
        let mut store = seeded(&dir.store_path());
        for index in 0..5u64 {
            let at = NOW + index;
            store
                .record_service_metrics("tenant-a", "host-1", "agent-1", at, vec![sample(at)])
                .expect("metrics");
        }

        let (mut client, _) = start_api(store, PolicyEffect::Allow).await;
        let bounded = client
            .query_service_metrics(authed(
                v1::QueryServiceMetricsRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    service_id: "unit:worker".to_owned(),
                    from_unix_ms: NOW,
                    to_unix_ms: 0,
                    limit: 2,
                },
                TOKEN_A,
            ))
            .await
            .expect("query")
            .into_inner();
        assert_eq!(bounded.metrics.len(), 2);
        assert!(bounded.truncated);
        assert_eq!(bounded.metrics[0].sampled_at_unix_ms, NOW);
        assert_eq!(bounded.metrics[0].rss_kib, 2_048);
        assert_eq!(
            bounded.metrics[0]
                .pressure
                .as_ref()
                .expect("pressure")
                .cpu_some_avg10,
            0.5
        );

        let all = client
            .query_service_metrics(authed(
                v1::QueryServiceMetricsRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    service_id: "unit:worker".to_owned(),
                    from_unix_ms: NOW,
                    to_unix_ms: NOW + 3,
                    limit: 0,
                },
                TOKEN_A,
            ))
            .await
            .expect("range")
            .into_inner();
        assert_eq!(all.metrics.len(), 4);
        assert!(!all.truncated);

        let reversed = client
            .query_service_metrics(authed(
                v1::QueryServiceMetricsRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    service_id: "unit:worker".to_owned(),
                    from_unix_ms: NOW + 5,
                    to_unix_ms: NOW,
                    limit: 10,
                },
                TOKEN_A,
            ))
            .await
            .expect_err("reversed");
        assert_eq!(reversed.code(), tonic::Code::InvalidArgument);

        let other = client
            .query_service_metrics(authed(
                v1::QueryServiceMetricsRequest {
                    api_version: API_VERSION,
                    tenant_id: "tenant-a".to_owned(),
                    service_id: "unit:worker".to_owned(),
                    from_unix_ms: NOW,
                    to_unix_ms: 0,
                    limit: 10,
                },
                TOKEN_B,
            ))
            .await;
        assert_eq!(
            other.expect_err("tenant mismatch").code(),
            tonic::Code::PermissionDenied
        );
    }

    #[test]
    fn oidc_interceptor_maps_verification_failures_to_unauthenticated() {
        struct NoFetch;

        impl agent_authn::JwksFetcher for NoFetch {
            fn fetch(&self, _uri: &str) -> Result<Vec<u8>, agent_authn::AuthError> {
                Err(agent_authn::AuthError::JwksUnavailable)
            }
        }

        let config = agent_authn::OidcConfig::new(
            "https://issuer.test",
            "control-api",
            "https://issuer.test/.well-known/jwks.json",
        )
        .expect("config");
        let verifier = Arc::new(agent_authn::OidcVerifier::new(config, Arc::new(NoFetch)));
        let mut auth = OidcAuth::new(verifier);

        let error = auth.call(Request::new(())).expect_err("missing token");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert_eq!(error.message(), "token_required");

        let mut request = Request::new(());
        request
            .metadata_mut()
            .insert("authorization", "Bearer not-a-jwt".parse().unwrap());
        let error = auth.call(request).expect_err("malformed token");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert_eq!(error.message(), "token_malformed");
    }
}
