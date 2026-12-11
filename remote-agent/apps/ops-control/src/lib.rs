//! Read-only ControlApi subset over a running agent transport.
//!
//! The full API lives in `agent-control-api`; this subset exists so the
//! operator MCP gateway can read the same store the agent writes to without a
//! second store handle (the JSONL store is exclusively locked).

use agent_control::ControlStore;
use agent_control_api::{AuthenticatedTenant, v1};
use agent_metrics::MetricsSource;
use agent_transport::{TransportService, now_unix_ms};

/// Read-only ControlApi subset over the running transport's store.
///
/// The full API lives in `agent-control-api`; this subset exists so the
/// operator MCP gateway can read the same store the agent writes to without a
/// second store handle (the JSONL store is exclusively locked).
pub struct StoreControlApi {
    transport: TransportService,
}

impl StoreControlApi {
    pub fn new(transport: TransportService) -> Self {
        Self { transport }
    }

    fn tenant(request: &tonic::Request<impl TenantMessage>) -> Result<String, tonic::Status> {
        let message = request.get_ref();
        if message.api_version() != 1 {
            return Err(tonic::Status::invalid_argument("api_version_unsupported"));
        }
        let tenant = request
            .extensions()
            .get::<AuthenticatedTenant>()
            .ok_or_else(|| tonic::Status::unauthenticated("api_token_required"))?;
        if tenant.0 != message.tenant_id_value() {
            return Err(tonic::Status::permission_denied("tenant_mismatch"));
        }
        Ok(tenant.0.clone())
    }

    fn store<E>(
        &self,
        work: impl FnOnce(&mut ControlStore) -> Result<agent_control::ControlJob, E>,
    ) -> Result<agent_control::ControlJob, tonic::Status>
    where
        E: std::fmt::Display,
    {
        self.transport
            .with_control_store_mut(work)
            .map_err(|error| tonic::Status::internal(error.to_string()))?
            .map_err(|error| tonic::Status::internal(error.to_string()))
    }

    fn store_value<T>(
        &self,
        work: impl FnOnce(&mut ControlStore) -> T,
    ) -> Result<T, tonic::Status> {
        self.transport
            .with_control_store_mut(work)
            .map_err(|error| tonic::Status::internal(error.code()))
    }
}

trait TenantMessage {
    fn api_version(&self) -> u32;
    fn tenant_id_value(&self) -> &str;
}

impl TenantMessage for v1::ListServicesRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

impl TenantMessage for v1::GetServiceRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

impl TenantMessage for v1::QueryServiceMetricsRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

impl TenantMessage for v1::ListHostsRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

impl TenantMessage for v1::GetHostRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

impl TenantMessage for v1::GetRevocationListRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

impl TenantMessage for v1::GetJobLeaseRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

impl TenantMessage for v1::VerifyRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

impl TenantMessage for v1::QueryServiceLogsRequest {
    fn api_version(&self) -> u32 {
        self.api_version
    }
    fn tenant_id_value(&self) -> &str {
        &self.tenant_id
    }
}

#[tonic::async_trait]
impl v1::control_api_server::ControlApi for StoreControlApi {
    async fn list_services(
        &self,
        request: tonic::Request<v1::ListServicesRequest>,
    ) -> Result<tonic::Response<v1::ListServicesResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let services =
            self.store_value(|store| agent_control_api::list_service_views(store, &tenant))?;
        Ok(tonic::Response::new(v1::ListServicesResponse {
            api_version: 1,
            services,
        }))
    }

    async fn get_service(
        &self,
        request: tonic::Request<v1::GetServiceRequest>,
    ) -> Result<tonic::Response<v1::ServiceResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let service_id = request.get_ref().service_id.clone();
        let view = self.store_value(|store| {
            agent_control_api::service_detail_view(store, &tenant, &service_id)
        })?;
        Ok(tonic::Response::new(v1::ServiceResponse {
            api_version: 1,
            service: view,
        }))
    }

    async fn query_service_metrics(
        &self,
        request: tonic::Request<v1::QueryServiceMetricsRequest>,
    ) -> Result<tonic::Response<v1::QueryServiceMetricsResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let message = request.get_ref();
        let limit = if message.limit == 0 {
            agent_control_api::DEFAULT_METRIC_QUERY_LIMIT
        } else {
            (message.limit as usize).min(agent_control::MAX_METRIC_QUERY_RESULTS)
        };
        let result = self.store_value(|store| {
            store.query_service_metrics(
                &tenant,
                &message.service_id,
                message.from_unix_ms,
                (message.to_unix_ms != 0).then_some(message.to_unix_ms),
                limit,
            )
        })?;
        let result = result.map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        Ok(tonic::Response::new(v1::QueryServiceMetricsResponse {
            api_version: 1,
            metrics: result
                .samples
                .iter()
                .map(agent_control_api::metric_view_from)
                .collect(),
            truncated: result.truncated,
            scanned_records: result.scanned_records,
        }))
    }

    async fn query_service_logs(
        &self,
        request: tonic::Request<v1::QueryServiceLogsRequest>,
    ) -> Result<tonic::Response<v1::QueryServiceLogsResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let message = request.get_ref();
        let limit = if message.limit == 0 {
            agent_control_api::DEFAULT_LOG_QUERY_LIMIT
        } else {
            (message.limit as usize).min(agent_control::MAX_LOG_HISTORY)
        };
        let lines =
            self.store_value(|store| store.service_logs(&tenant, &message.service_id, limit))?;
        Ok(tonic::Response::new(v1::QueryServiceLogsResponse {
            api_version: 1,
            lines: lines
                .iter()
                .map(|line| v1::ServiceLogView {
                    service_id: line.service_id.clone(),
                    source: line.source.clone(),
                    observed_at_unix_ms: line.observed_at_unix_ms,
                    line: line.line.clone(),
                })
                .collect(),
        }))
    }

    async fn list_hosts(
        &self,
        request: tonic::Request<v1::ListHostsRequest>,
    ) -> Result<tonic::Response<v1::ListHostsResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let hosts = self.store_value(|store| agent_control_api::list_host_views(store, &tenant))?;
        Ok(tonic::Response::new(v1::ListHostsResponse {
            api_version: 1,
            hosts,
        }))
    }

    async fn get_host(
        &self,
        request: tonic::Request<v1::GetHostRequest>,
    ) -> Result<tonic::Response<v1::HostResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let host_id = request.get_ref().host_id.clone();
        let host = self
            .store_value(|store| agent_control_api::host_detail_view(store, &tenant, &host_id))?;
        Ok(tonic::Response::new(v1::HostResponse {
            api_version: 1,
            host,
        }))
    }

    async fn get_job_lease(
        &self,
        request: tonic::Request<v1::GetJobLeaseRequest>,
    ) -> Result<tonic::Response<v1::JobLeaseResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let message = request.get_ref();
        let lease = self.store_value(|store| {
            store
                .lease(&tenant, &message.job_id, message.now_ms)
                .cloned()
        })?;
        Ok(tonic::Response::new(v1::JobLeaseResponse {
            api_version: 1,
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
        request: tonic::Request<v1::VerifyRequest>,
    ) -> Result<tonic::Response<v1::JobResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let message = request.get_ref();
        let outcome = match message.outcome.as_str() {
            "succeeded" => agent_control::ControlJobState::Succeeded,
            "failed" => agent_control::ControlJobState::Failed,
            "unknown_outcome" => agent_control::ControlJobState::UnknownOutcome,
            _ => return Err(tonic::Status::invalid_argument("outcome_invalid")),
        };
        let reason = if message.reason_code.is_empty() {
            None
        } else {
            Some(message.reason_code.as_str())
        };
        let job = self.store(|store| {
            store.record_verification(
                &tenant,
                &message.job_id,
                outcome,
                &message.evidence_ref,
                reason,
                message.now_ms,
            )
        })?;
        Ok(tonic::Response::new(v1::JobResponse {
            api_version: 1,
            job: Some(agent_control_api::job_view_from(&job)),
        }))
    }

    async fn get_revocation_list(
        &self,
        request: tonic::Request<v1::GetRevocationListRequest>,
    ) -> Result<tonic::Response<v1::GetRevocationListResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let _ = tenant;
        let crl = self
            .transport
            .revocation_list(now_unix_ms())
            .map_err(|error| tonic::Status::internal(error.code()))?
            .unwrap_or_default();
        Ok(tonic::Response::new(v1::GetRevocationListResponse {
            api_version: 1,
            crl_pem: crl,
        }))
    }

    // Mutating RPCs stay with the full ControlApi in agent-control-api.
    async fn evaluate(
        &self,
        _request: tonic::Request<v1::EvaluateRequest>,
    ) -> Result<tonic::Response<v1::EvaluateResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }

    async fn submit(
        &self,
        _request: tonic::Request<v1::SubmitRequest>,
    ) -> Result<tonic::Response<v1::SubmitResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }

    async fn get_job(
        &self,
        _request: tonic::Request<v1::GetJobRequest>,
    ) -> Result<tonic::Response<v1::JobResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }

    async fn pending_jobs(
        &self,
        _request: tonic::Request<v1::PendingJobsRequest>,
    ) -> Result<tonic::Response<v1::PendingJobsResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }

    async fn prepare_dispatch(
        &self,
        _request: tonic::Request<v1::PrepareDispatchRequest>,
    ) -> Result<tonic::Response<v1::PrepareDispatchResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }

    async fn dispatch(
        &self,
        _request: tonic::Request<v1::DispatchRequest>,
    ) -> Result<tonic::Response<v1::DispatchResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }

    async fn reconcile(
        &self,
        _request: tonic::Request<v1::ReconcileRequest>,
    ) -> Result<tonic::Response<v1::ReconcileResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }

    async fn record_result(
        &self,
        _request: tonic::Request<v1::RecordResultRequest>,
    ) -> Result<tonic::Response<v1::JobResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }

    async fn cancel(
        &self,
        _request: tonic::Request<v1::CancelRequest>,
    ) -> Result<tonic::Response<v1::JobResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("read_only_subset"))
    }
}

/// Prometheus exposition backed by the running control store and transport
/// counters. Service gauges are tenant-scoped; counters are process-local.
pub struct StoreMetrics {
    transport: TransportService,
    tenant_id: String,
}

impl StoreMetrics {
    pub fn new(transport: TransportService, tenant_id: impl Into<String>) -> Self {
        Self {
            transport,
            tenant_id: tenant_id.into(),
        }
    }
}

impl MetricsSource for StoreMetrics {
    fn render_prometheus(&self) -> String {
        let (mut output, pending) = self
            .transport
            .with_control_store_mut(|store| {
                (
                    store.render_prometheus(&self.tenant_id),
                    store.pending_jobs(&self.tenant_id).len() as u64,
                )
            })
            .unwrap_or_default();
        let snapshot = self.transport.metrics_snapshot().unwrap_or_default();
        let average = if snapshot.heartbeat_latency_samples == 0 {
            0.0
        } else {
            snapshot.heartbeat_latency_ms_sum as f64 / snapshot.heartbeat_latency_samples as f64
        };
        output.push_str(&format!(
            "# TYPE agent_sessions_connected gauge\nagent_sessions_connected {}\n\
             # TYPE agent_jobs_pending gauge\nagent_jobs_pending {pending}\n\
             # TYPE agent_sessions_opened_total counter\nagent_sessions_opened_total {}\n\
             # TYPE agent_sessions_closed_total counter\nagent_sessions_closed_total {}\n\
             # TYPE agent_heartbeats_total counter\nagent_heartbeats_total {}\n\
             # TYPE agent_heartbeat_latency_ms_max gauge\nagent_heartbeat_latency_ms_max {}\n\
             # TYPE agent_heartbeat_latency_ms_avg gauge\nagent_heartbeat_latency_ms_avg {average:.3}\n\
             # TYPE agent_assignments_sent_total counter\nagent_assignments_sent_total {}\n\
             # TYPE agent_results_accepted_total counter\nagent_results_accepted_total {}\n\
             # TYPE agent_results_rejected_total counter\nagent_results_rejected_total {}\n\
             # TYPE agent_dispatch_failures_total counter\nagent_dispatch_failures_total {}\n\
             # TYPE agent_grant_verification_failures_total counter\nagent_grant_verification_failures_total {}\n\
             # TYPE agent_cancellations_sent_total counter\nagent_cancellations_sent_total {}\n",
            snapshot.sessions_connected,
            snapshot.sessions_opened_total,
            snapshot.sessions_closed_total,
            snapshot.heartbeats_total,
            snapshot.heartbeat_latency_ms_max,
            snapshot.assignments_sent_total,
            snapshot.results_accepted_total,
            snapshot.results_rejected_total,
            snapshot.dispatch_failures_total,
            snapshot.verification_failures_total,
            snapshot.cancellations_sent_total,
        ));
        output
    }
}
