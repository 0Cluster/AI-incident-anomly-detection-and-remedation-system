//! Read-only ControlApi subset over a running agent transport.
//!
//! The full API lives in `agent-control-api`; this subset exists so the
//! operator MCP gateway can read the same store the agent writes to without a
//! second store handle (the JSONL store is exclusively locked).

use agent_control::ControlStore;
use agent_control_api::{AuthenticatedTenant, v1};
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

    fn store<T>(&self, work: impl FnOnce(&mut ControlStore) -> T) -> Result<T, tonic::Status> {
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

#[tonic::async_trait]
impl v1::control_api_server::ControlApi for StoreControlApi {
    async fn list_services(
        &self,
        request: tonic::Request<v1::ListServicesRequest>,
    ) -> Result<tonic::Response<v1::ListServicesResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let services = self.store(|store| agent_control_api::list_service_views(store, &tenant))?;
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
        let view = self
            .store(|store| agent_control_api::service_detail_view(store, &tenant, &service_id))?;
        Ok(tonic::Response::new(v1::ServiceResponse {
            api_version: 1,
            service: view,
        }))
    }

    async fn list_hosts(
        &self,
        request: tonic::Request<v1::ListHostsRequest>,
    ) -> Result<tonic::Response<v1::ListHostsResponse>, tonic::Status> {
        let tenant = Self::tenant(&request)?;
        let hosts = self.store(|store| agent_control_api::list_host_views(store, &tenant))?;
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
        let host =
            self.store(|store| agent_control_api::host_detail_view(store, &tenant, &host_id))?;
        Ok(tonic::Response::new(v1::HostResponse {
            api_version: 1,
            host,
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
