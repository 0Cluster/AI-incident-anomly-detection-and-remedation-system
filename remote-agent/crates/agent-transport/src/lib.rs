//! gRPC transport for the unprivileged node agent.
//!
//! The transport is a thin adapter over [`agent_session::AgentSession`]: it
//! authenticates an agent with a single-use enrollment token, keeps the session
//! alive with heartbeats, and persists every assignment in the local journal
//! before sending it to the connected agent.
//!
//! Security properties of this increment:
//!
//! - Server and client use rustls with mTLS; the server requires a client
//!   certificate signed by the configured CA.
//! - One `AgentHello` is accepted per stream, and the protocol version is closed.
//! - The enrollment token is consumed through the authority and never logged.
//! - Assignment is written to the journal before it is sent on the wire.
//! - A transport loss does not rewrite a running job; the caller must reconcile
//!   it as `unknown_outcome` if the local outcome is not known.
//!
//! The durable enrollment mode uses the R1a/R1b control store. An optional
//! authorization requirement can be enabled with [`TransportService::require_authorization`]:
//! every assignment must then carry a [`GrantEnvelope`] that verifies against the
//! connected session's binding and is fresh. [`TransportService::dispatch_pending_authorized`]
//! is the adapter from persisted grants to that wire path.
//!
//! This is still not a deployed control plane. It has no HTTP API, replication,
//! signing-key custody, or reconciliation UI, and a failed send leaves the job
//! in `dispatched` state for explicit reconciliation.

pub mod pb {
    pub use agent_contracts::v1::*;
}

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use agent_authorization::GrantVerifier;
use agent_contracts::v1::agent_message;
use agent_contracts::v1::agent_transport_client::AgentTransportClient;
use agent_contracts::v1::agent_transport_server::{AgentTransport, AgentTransportServer};
use agent_contracts::v1::server_message;
use agent_contracts::{
    AgentMessage, JobAssignment, MAX_MESSAGE_BYTES, PROTOCOL_VERSION, ResultStatus, ServerError,
    ServerHello, ServerMessage,
};
use agent_control::{
    ControlError, ControlJob, ControlStore, ManagedService, ManagedServiceInstance,
};
use agent_dispatch::{
    DispatchError, DispatchFailurePolicy, DispatchOutcome, DispatchPlan, mark_dispatched,
    prepare as prepare_dispatch, reconcile as reconcile_job_in_store, send_failure,
};
use agent_enrollment::{
    EnrollmentAuthority, EnrollmentBinding, EnrollmentConsumer, EnrollmentError, EnrollmentIdentity,
};
use agent_gate::{SessionBinding, verify_assignment};
use agent_journal::{JobState, Journal};
use agent_pki::{CertificateAuthority, CertificateRecord, CertificateUse, RevocationReasonCode};
use agent_session::{AgentSession, AssignmentOutcome, SessionConfig, SessionError};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity, ServerTlsConfig};
use tonic::{Request, Response, Status, Streaming};

pub use agent_contracts::v1::agent_transport_server::AgentTransportServer as ServerService;
pub use agent_dispatch::DispatchFailurePolicy as DispatchPolicy;

pub type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

const SESSION_CHANNEL_CAPACITY: usize = 32;

/// A once-returned enrollment secret plus the persisted hash. The transport does
/// not care which authority produced it.
pub struct PublishedEnrollment {
    secret: String,
    token_hash: String,
}

impl std::fmt::Debug for PublishedEnrollment {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PublishedEnrollment")
            .field("token_hash", &self.token_hash)
            .field("secret", &"<redacted>")
            .finish()
    }
}

impl PublishedEnrollment {
    pub fn expose_secret(&self) -> &str {
        &self.secret
    }

    pub fn token_hash(&self) -> &str {
        &self.token_hash
    }
}

/// Where enrollment grants live. `Memory` is the Day 15 authority and loses
/// state on restart. `Durable` is the R1a/R1b control store and survives a
/// restart. Both use the same single-use semantics.
// Constructed once per service; the store is intentionally inline so the
// durable path does not add an allocation and indirection per call.
#[allow(clippy::large_enum_variant)]
pub enum EnrollmentSource {
    Memory(EnrollmentAuthority),
    Durable(ControlStore),
}

impl EnrollmentSource {
    pub fn is_durable(&self) -> bool {
        matches!(self, Self::Durable(_))
    }

    /// Persist a session identity. In-memory mode has no durable session
    /// registry, so resume is unavailable there; registration is a no-op.
    fn register_session(
        &mut self,
        identity: &agent_enrollment::EnrollmentIdentity,
        session_id: &str,
        resume_token_hash: &str,
        expires_at_unix_ms: u64,
        now_ms: u64,
    ) -> Result<(), EnrollmentError> {
        match self {
            Self::Memory(_) => Ok(()),
            Self::Durable(store) => store
                .register_session(
                    identity,
                    session_id,
                    resume_token_hash,
                    expires_at_unix_ms,
                    now_ms,
                )
                .map(|_| ())
                .map_err(|error| match error {
                    agent_control::ControlError::InvalidField(field) => {
                        EnrollmentError::InvalidField(field)
                    }
                    agent_control::ControlError::NotFound { .. } => {
                        EnrollmentError::InvalidField("session")
                    }
                    _ => EnrollmentError::Unavailable,
                }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn issue(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        environment: &str,
        agent_id: &str,
        capabilities: std::collections::BTreeSet<String>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<PublishedEnrollment, EnrollmentError> {
        match self {
            Self::Memory(authority) => {
                let issued = authority.issue(
                    tenant_id,
                    host_id,
                    environment,
                    capabilities,
                    ttl_ms,
                    now_ms,
                )?;
                Ok(PublishedEnrollment {
                    secret: issued.expose_secret().to_owned(),
                    token_hash: issued.token_hash().to_owned(),
                })
            }
            Self::Durable(store) => {
                let issued = store
                    .issue_enrollment(tenant_id, host_id, agent_id, capabilities, ttl_ms, now_ms)
                    .map_err(|error| match error {
                        agent_control::ControlError::NotFound { kind, .. } => {
                            EnrollmentError::InvalidField(match kind {
                                "agent" => "agent_id",
                                "host" => "host_id",
                                _ => "binding",
                            })
                        }
                        agent_control::ControlError::InvalidField(field) => {
                            EnrollmentError::InvalidField(field)
                        }
                        agent_control::ControlError::InvalidOperation(_) => {
                            EnrollmentError::InvalidField("capabilities")
                        }
                        agent_control::ControlError::InvalidPublicKey => {
                            EnrollmentError::InvalidField("public_key")
                        }
                        _ => EnrollmentError::Unavailable,
                    })?;
                Ok(PublishedEnrollment {
                    secret: issued.expose_secret().to_owned(),
                    token_hash: issued.token_hash().to_owned(),
                })
            }
        }
    }
}

impl EnrollmentConsumer for EnrollmentSource {
    fn consume(
        &mut self,
        token: &str,
        binding: &EnrollmentBinding,
        session_id: &str,
        now_ms: u64,
    ) -> Result<EnrollmentIdentity, EnrollmentError> {
        match self {
            Self::Memory(authority) => {
                EnrollmentConsumer::consume(authority, token, binding, session_id, now_ms)
            }
            Self::Durable(store) => {
                EnrollmentConsumer::consume(store, token, binding, session_id, now_ms)
            }
        }
    }
}

impl agent_enrollment::SessionResumer for EnrollmentSource {
    fn resume(
        &mut self,
        token: &str,
        session_id: &str,
        new_token_hash: &str,
        binding: &agent_enrollment::EnrollmentBinding,
        now_ms: u64,
    ) -> Result<agent_enrollment::SessionResumeIdentity, agent_enrollment::SessionResumeError> {
        match self {
            Self::Memory(_) => Err(agent_enrollment::SessionResumeError::Unavailable),
            Self::Durable(store) => agent_enrollment::SessionResumer::resume(
                store,
                token,
                session_id,
                new_token_hash,
                binding,
                now_ms,
            ),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error(transparent)]
    Enrollment(#[from] agent_enrollment::EnrollmentError),
    #[error(transparent)]
    Control(#[from] ControlError),
    #[error(transparent)]
    Dispatch(#[from] DispatchError),
    #[error("assignment is not authorized: {0}")]
    Unauthorized(&'static str),
    #[error("a durable control store is required for authorized dispatch")]
    DurableStoreRequired,
    #[error("session `{0}` is not connected")]
    UnknownSession(String),
    #[error("session `{0}` closed before the message could be sent")]
    SessionClosed(String),
    #[error("transport state lock is poisoned")]
    Poisoned,
    #[error("TLS configuration is invalid: {0}")]
    Tls(String),
    #[error("certificate authority is unavailable")]
    CertificateAuthorityUnavailable,
    #[error("certificate authority rejected the request: {0}")]
    CertificateAuthorityRejected(String),
    #[error("cancellation could not be queued")]
    CancellationQueueFull,
}

impl TransportError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Session(error) => error.code(),
            Self::Control(error) => error.code(),
            Self::Dispatch(error) => error.code(),
            Self::Unauthorized(code) => code,
            Self::DurableStoreRequired => "durable_store_required",
            Self::Enrollment(_) => "enrollment_error",
            Self::UnknownSession(_) => "unknown_session",
            Self::SessionClosed(_) => "session_closed",
            Self::Poisoned => "state_poisoned",
            Self::Tls(_) => "tls_invalid",
            Self::CertificateAuthorityUnavailable => "certificate_authority_unavailable",
            Self::CertificateAuthorityRejected(_) => "certificate_authority_rejected",
            Self::CancellationQueueFull => "cancellation_queue_full",
        }
    }
}

struct SessionHandle {
    session: Arc<Mutex<AgentSession>>,
    sender: mpsc::Sender<Result<ServerMessage, Status>>,
}

/// Process-local transport counters exported through Prometheus.
#[derive(Debug, Default)]
pub struct TransportMetrics {
    sessions_opened: std::sync::atomic::AtomicU64,
    sessions_closed: std::sync::atomic::AtomicU64,
    heartbeats: std::sync::atomic::AtomicU64,
    heartbeat_latency_sum_ms: std::sync::atomic::AtomicU64,
    heartbeat_latency_max_ms: std::sync::atomic::AtomicU64,
    heartbeat_latency_samples: std::sync::atomic::AtomicU64,
    assignments_sent: std::sync::atomic::AtomicU64,
    results_accepted: std::sync::atomic::AtomicU64,
    results_rejected: std::sync::atomic::AtomicU64,
    dispatch_failures: std::sync::atomic::AtomicU64,
    verification_failures: std::sync::atomic::AtomicU64,
    cancellations_sent: std::sync::atomic::AtomicU64,
}

/// Point-in-time copy of [`TransportMetrics`] plus the connected gauge.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportMetricsSnapshot {
    pub sessions_connected: u64,
    pub sessions_opened_total: u64,
    pub sessions_closed_total: u64,
    pub heartbeats_total: u64,
    pub heartbeat_latency_ms_sum: u64,
    pub heartbeat_latency_ms_max: u64,
    pub heartbeat_latency_samples: u64,
    pub assignments_sent_total: u64,
    pub results_accepted_total: u64,
    pub results_rejected_total: u64,
    pub dispatch_failures_total: u64,
    pub verification_failures_total: u64,
    pub cancellations_sent_total: u64,
}

impl TransportMetrics {
    fn increment(counter: &std::sync::atomic::AtomicU64) {
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn observe_latency(&self, latency_ms: u64) {
        self.heartbeat_latency_sum_ms
            .fetch_add(latency_ms, std::sync::atomic::Ordering::Relaxed);
        self.heartbeat_latency_max_ms
            .fetch_max(latency_ms, std::sync::atomic::Ordering::Relaxed);
        Self::increment(&self.heartbeat_latency_samples);
    }

    fn snapshot(&self, sessions_connected: u64) -> TransportMetricsSnapshot {
        use std::sync::atomic::Ordering::Relaxed;
        TransportMetricsSnapshot {
            sessions_connected,
            sessions_opened_total: self.sessions_opened.load(Relaxed),
            sessions_closed_total: self.sessions_closed.load(Relaxed),
            heartbeats_total: self.heartbeats.load(Relaxed),
            heartbeat_latency_ms_sum: self.heartbeat_latency_sum_ms.load(Relaxed),
            heartbeat_latency_ms_max: self.heartbeat_latency_max_ms.load(Relaxed),
            heartbeat_latency_samples: self.heartbeat_latency_samples.load(Relaxed),
            assignments_sent_total: self.assignments_sent.load(Relaxed),
            results_accepted_total: self.results_accepted.load(Relaxed),
            results_rejected_total: self.results_rejected.load(Relaxed),
            dispatch_failures_total: self.dispatch_failures.load(Relaxed),
            verification_failures_total: self.verification_failures.load(Relaxed),
            cancellations_sent_total: self.cancellations_sent.load(Relaxed),
        }
    }
}

struct Inner {
    authority: Mutex<EnrollmentSource>,
    journal: Mutex<Journal>,
    sessions: Mutex<HashMap<String, SessionHandle>>,
    authorization: Mutex<Option<GrantVerifier>>,
    dispatch_policy: Mutex<DispatchFailurePolicy>,
    certificate_authority: Mutex<Option<Arc<Mutex<CertificateAuthority>>>>,
    session_config: Mutex<SessionConfig>,
    metrics: TransportMetrics,
    /// Optional downstream projection of received metrics. It is never part
    /// of the authoritative control store or of result acknowledgement.
    metric_publisher: Mutex<Option<std::sync::Arc<dyn agent_kafka::MetricPublisher>>>,
}

/// Cloneable gRPC service and control-side handle.
#[derive(Clone)]
pub struct TransportService {
    inner: Arc<Inner>,
}

impl TransportService {
    /// Build a service over the in-memory Day 15 enrollment authority.
    pub fn new(authority: EnrollmentAuthority, journal: Journal) -> Self {
        Self::with_enrollment_source(EnrollmentSource::Memory(authority), journal)
    }

    /// Build a service over the durable R1a control store. The host and agent
    /// must be registered there before enrollment can be issued.
    pub fn with_control_store(store: ControlStore, journal: Journal) -> Self {
        Self::with_enrollment_source(EnrollmentSource::Durable(store), journal)
    }

    fn with_enrollment_source(source: EnrollmentSource, journal: Journal) -> Self {
        Self {
            inner: Arc::new(Inner {
                authority: Mutex::new(source),
                journal: Mutex::new(journal),
                sessions: Mutex::new(HashMap::new()),
                authorization: Mutex::new(None),
                dispatch_policy: Mutex::new(DispatchFailurePolicy::default()),
                certificate_authority: Mutex::new(None),
                session_config: Mutex::new(SessionConfig::default()),
                metrics: TransportMetrics::default(),
                metric_publisher: Mutex::new(None),
            }),
        }
    }

    /// Require a valid signed grant on every newly accepted assignment.
    ///
    /// This is a transport-level check in addition to the agent-side gate. A
    /// verifier owns a nonce replay cache, so each `TransportService` clones
    /// gets the same shared verifier through `Arc<Inner>`.
    pub fn require_authorization(self, verifier: GrantVerifier) -> Self {
        if let Ok(mut authorization) = self.inner.authorization.lock() {
            *authorization = Some(verifier);
        }
        self
    }

    /// Require presented client certificates to be known, unrevoked, and
    /// inside their validity window according to this CA's authoritative
    /// records. This enforces the CRL/revocation decision at the gRPC boundary
    /// in addition to rustls chain validation.
    pub fn with_certificate_authority(self, authority: CertificateAuthority) -> Self {
        if let Ok(mut current) = self.inner.certificate_authority.lock() {
            *current = Some(Arc::new(Mutex::new(authority)));
        }
        self
    }

    /// Override the server-side session parameters. Primarily a deterministic
    /// test seam; the defaults are used in production.
    pub fn with_session_config(self, config: SessionConfig) -> Result<Self, SessionError> {
        config.validate()?;
        if let Ok(mut current) = self.inner.session_config.lock() {
            *current = config;
        }
        Ok(self)
    }

    /// Add a downstream metric publisher. Publication is best effort: a
    /// broker failure is logged but never rewrites the durable control store
    /// or changes an agent result.
    pub fn with_metric_publisher(
        self,
        publisher: std::sync::Arc<dyn agent_kafka::MetricPublisher>,
    ) -> Self {
        if let Ok(mut current) = self.inner.metric_publisher.lock() {
            *current = Some(publisher);
        }
        self
    }

    /// Choose how a failed send is reflected in durable job state.
    pub fn with_dispatch_failure_policy(self, policy: DispatchFailurePolicy) -> Self {
        if let Ok(mut current) = self.inner.dispatch_policy.lock() {
            *current = policy;
        }
        self
    }

    pub fn authorization_is_required(&self) -> bool {
        self.inner
            .authorization
            .lock()
            .map(|authorization| authorization.is_some())
            .unwrap_or(false)
    }

    pub fn enrollment_is_durable(&self) -> bool {
        self.inner
            .authority
            .lock()
            .map(|authority| authority.is_durable())
            .unwrap_or(false)
    }

    /// Issue an enrollment token. The plaintext secret is returned once.
    ///
    /// With the durable source this requires the agent to already be
    /// registered on the host, and it persists only the token hash.
    #[allow(clippy::too_many_arguments)]
    pub fn issue_enrollment(
        &self,
        tenant_id: impl Into<String>,
        host_id: impl Into<String>,
        environment: impl Into<String>,
        agent_id: impl Into<String>,
        capabilities: std::collections::BTreeSet<String>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<PublishedEnrollment, TransportError> {
        let mut authority = self
            .inner
            .authority
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        Ok(authority.issue(
            &tenant_id.into(),
            &host_id.into(),
            &environment.into(),
            &agent_id.into(),
            capabilities,
            ttl_ms,
            now_ms,
        )?)
    }

    pub fn job_state(&self, job_id: &str) -> Result<Option<JobState>, TransportError> {
        let journal = self
            .inner
            .journal
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        Ok(journal.get(job_id).map(|record| record.state))
    }

    /// Process-local counters plus the connected-session gauge.
    pub fn metrics_snapshot(&self) -> Result<TransportMetricsSnapshot, TransportError> {
        let connected = self.connected_sessions()? as u64;
        Ok(self.inner.metrics.snapshot(connected))
    }

    pub fn connected_sessions(&self) -> Result<usize, TransportError> {
        let sessions = self
            .inner
            .sessions
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        Ok(sessions.len())
    }

    /// Connected session IDs, sorted for determinism.
    pub fn connected_session_ids(&self) -> Result<Vec<String>, TransportError> {
        let sessions = self
            .inner
            .sessions
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        let mut ids: Vec<String> = sessions.keys().cloned().collect();
        ids.sort();
        Ok(ids)
    }

    /// Connected session IDs paired with their bound agent IDs, sorted by
    /// session ID. This is a read-only operator/diagnostic view; it performs
    /// no I/O and never exposes credentials.
    pub fn connected_session_agents(&self) -> Result<Vec<(String, String)>, TransportError> {
        let sessions = self
            .inner
            .sessions
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        let mut pairs = Vec::with_capacity(sessions.len());
        for (session_id, handle) in sessions.iter() {
            let session = handle
                .session
                .lock()
                .map_err(|_| TransportError::Poisoned)?;
            pairs.push((session_id.clone(), session.agent_id().to_owned()));
        }
        pairs.sort();
        Ok(pairs)
    }

    /// Best-effort cancellation of one job on a connected session.
    ///
    /// The store is marked `cancelled` and one bounded cancellation frame is
    /// queued to the agent. The agent acknowledges the intent; it cannot revoke
    /// an already verified grant or roll back a completed side effect. A full
    /// session queue is reported, never retried in a loop.
    pub async fn cancel_job(
        &self,
        session_id: &str,
        job_id: &str,
        reason_code: &str,
        now_ms: u64,
    ) -> Result<bool, TransportError> {
        let sender = {
            let sessions = self
                .inner
                .sessions
                .lock()
                .map_err(|_| TransportError::Poisoned)?;
            sessions
                .get(session_id)
                .map(|handle| handle.sender.clone())
                .ok_or_else(|| TransportError::UnknownSession(session_id.to_owned()))?
        };
        let message = ServerMessage {
            protocol_version: PROTOCOL_VERSION,
            body: Some(server_message::Body::Cancellation(
                agent_contracts::v1::JobCancellation {
                    job_id: job_id.to_owned(),
                    reason_code: reason_code.to_owned(),
                    requested_at_unix_ms: now_ms,
                },
            )),
        };
        sender
            .try_send(Ok(message))
            .map_err(|_| TransportError::CancellationQueueFull)?;
        TransportMetrics::increment(&self.inner.metrics.cancellations_sent);

        // The durable store records the operator intent before the agent acts.
        let tenant = self
            .session_identity(session_id)
            .ok()
            .map(|identity| identity.0);
        if let Some(tenant) = tenant
            && let Ok(mut authority) = self.inner.authority.lock()
            && let EnrollmentSource::Durable(store) = &mut *authority
        {
            let _ = store.cancel_job(&tenant, job_id, Some(reason_code), now_ms);
        }
        Ok(true)
    }

    /// Mark an accepted assignment as running on the agent side. A future
    /// executor calls this immediately before invoking the operation.
    pub fn mark_running(
        &self,
        session_id: &str,
        job_id: &str,
        now_ms: u64,
    ) -> Result<JobState, TransportError> {
        let session = {
            let sessions = self
                .inner
                .sessions
                .lock()
                .map_err(|_| TransportError::Poisoned)?;
            let handle = sessions
                .get(session_id)
                .ok_or_else(|| TransportError::UnknownSession(session_id.to_owned()))?;
            Arc::clone(&handle.session)
        };
        let mut session = session.lock().map_err(|_| TransportError::Poisoned)?;
        let mut journal = self
            .inner
            .journal
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        Ok(session.mark_running(job_id, &mut journal, now_ms)?.state)
    }

    /// Accept and persist an assignment, then send it to the connected agent.
    ///
    /// The journal write happens before the send. If the send fails, the local
    /// record remains `assigned`; the caller must retry with the same job intent
    /// or reconcile the job explicitly.
    pub async fn assign(
        &self,
        session_id: &str,
        assignment: JobAssignment,
        now_ms: u64,
    ) -> Result<AssignmentOutcome, TransportError> {
        let (session, sender) = {
            let sessions = self
                .inner
                .sessions
                .lock()
                .map_err(|_| TransportError::Poisoned)?;
            let handle = sessions
                .get(session_id)
                .ok_or_else(|| TransportError::UnknownSession(session_id.to_owned()))?;
            (Arc::clone(&handle.session), handle.sender.clone())
        };

        // An already-journaled job is an idempotent duplicate. Re-verifying it
        // would consume the single-use grant nonce a second time, so only new
        // jobs pass the authorization boundary.
        let already_assigned = self
            .inner
            .journal
            .lock()
            .map_err(|_| TransportError::Poisoned)?
            .get(&assignment.job_id)
            .is_some();
        if !already_assigned {
            let mut authorization = self
                .inner
                .authorization
                .lock()
                .map_err(|_| TransportError::Poisoned)?;
            if let Some(verifier) = authorization.as_mut() {
                let identity = self.session_identity(session_id)?;
                let binding = SessionBinding {
                    tenant_id: &identity.0,
                    host_id: &identity.1,
                    environment: &identity.2,
                    agent_id: &identity.3,
                };
                if let Err(error) = verify_assignment(&binding, &assignment, verifier, now_ms) {
                    TransportMetrics::increment(&self.inner.metrics.verification_failures);
                    return Err(TransportError::Unauthorized(error.code()));
                }
            }
        }

        let outcome = {
            let mut session = session.lock().map_err(|_| TransportError::Poisoned)?;
            let mut journal = self
                .inner
                .journal
                .lock()
                .map_err(|_| TransportError::Poisoned)?;
            session.accept_assignment(&assignment, &mut journal, now_ms)?
        };

        if outcome.should_dispatch() {
            let message = ServerMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(server_message::Body::Assignment(assignment)),
            };
            sender
                .send(Ok(message))
                .await
                .map_err(|_| TransportError::SessionClosed(session_id.to_owned()))?;
            TransportMetrics::increment(&self.inner.metrics.assignments_sent);
        }
        Ok(outcome)
    }

    /// Run a closure against the durable control store. Requires durable mode.
    pub fn with_control_store_mut<R>(
        &self,
        f: impl FnOnce(&mut ControlStore) -> R,
    ) -> Result<R, TransportError> {
        let mut authority = self
            .inner
            .authority
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        match &mut *authority {
            EnrollmentSource::Durable(store) => Ok(f(store)),
            EnrollmentSource::Memory(_) => Err(TransportError::DurableStoreRequired),
        }
    }

    /// Dispatch every authorized, never-dispatched job for one tenant over the
    /// connected session. Planning, dispatch-state ordering, and failure
    /// reconciliation come from the shared `agent-dispatch` coordinator.
    pub async fn dispatch_pending_authorized(
        &self,
        tenant_id: &str,
        session_id: &str,
        now_ms: u64,
    ) -> Result<Vec<DispatchOutcome>, TransportError> {
        let plans = self.with_control_store_mut(|store| prepare_dispatch(store, tenant_id))??;
        let mut outcomes = Vec::with_capacity(plans.len());
        for plan in plans {
            outcomes.push(
                self.dispatch_plan(tenant_id, session_id, now_ms, &plan)
                    .await,
            );
        }
        Ok(outcomes)
    }

    async fn dispatch_plan(
        &self,
        tenant_id: &str,
        session_id: &str,
        now_ms: u64,
        plan: &DispatchPlan,
    ) -> DispatchOutcome {
        let assignment = match plan.assignment(now_ms) {
            Ok(assignment) => assignment,
            Err(_) => {
                return DispatchOutcome::SendFailed {
                    job_id: plan.job_id.clone(),
                    uncertain: false,
                };
            }
        };

        // Persist before any transport call. A later failure leaves a durable
        // `dispatched` record for reconciliation, never an automatic retry.
        if self
            .with_control_store_mut(|store| {
                mark_dispatched(store, tenant_id, &plan.job_id, session_id, now_ms)
            })
            .is_err()
        {
            return DispatchOutcome::SendFailed {
                job_id: plan.job_id.clone(),
                uncertain: false,
            };
        }

        // A job for a different tenant, host, or agent must never be sent to
        // this stream.
        let (session_tenant, session_host, _, session_agent) =
            match self.session_identity(session_id) {
                Ok(identity) => identity,
                Err(_) => return self.post_dispatch_failure(tenant_id, &plan.job_id, now_ms),
            };
        let expected = self.with_control_store_mut(|store| {
            store
                .job(tenant_id, &plan.job_id)
                .map(|job| (job.host_id.clone(), job.agent_id.clone()))
        });
        let Ok(Some((job_host, job_agent))) = expected else {
            return self.post_dispatch_failure(tenant_id, &plan.job_id, now_ms);
        };
        if session_tenant != tenant_id || session_host != job_host || session_agent != job_agent {
            return self.post_dispatch_failure(tenant_id, &plan.job_id, now_ms);
        }

        match self.assign(session_id, assignment, now_ms).await {
            Ok(_) => DispatchOutcome::Dispatched {
                job_id: plan.job_id.clone(),
            },
            Err(_) => self.post_dispatch_failure(tenant_id, &plan.job_id, now_ms),
        }
    }

    fn post_dispatch_failure(&self, tenant_id: &str, job_id: &str, now_ms: u64) -> DispatchOutcome {
        TransportMetrics::increment(&self.inner.metrics.dispatch_failures);
        let policy = self
            .inner
            .dispatch_policy
            .lock()
            .map(|policy| *policy)
            .unwrap_or_default();
        self.with_control_store_mut(|store| send_failure(store, tenant_id, job_id, policy, now_ms))
            .unwrap_or(DispatchOutcome::SendFailed {
                job_id: job_id.to_owned(),
                uncertain: false,
            })
    }

    /// Resolve a dispatched job explicitly through the shared reconciler.
    pub fn reconcile_job(
        &self,
        tenant_id: &str,
        job_id: &str,
        resolution: agent_control::ReconciliationResolution,
        reason_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, TransportError> {
        Ok(self.with_control_store_mut(|store| {
            reconcile_job_in_store(store, tenant_id, job_id, resolution, reason_code, now_ms)
        })??)
    }

    /// Sign a fresh CRL from the configured certificate authority. Returns
    /// `None` when this transport has no authority. The CA mutex means the
    /// CRL number advances exactly once per call.
    pub fn revocation_list(&self, now_ms: u64) -> Result<Option<String>, TransportError> {
        let authority = self
            .inner
            .certificate_authority
            .lock()
            .map_err(|_| TransportError::Poisoned)?
            .clone();
        let Some(authority) = authority else {
            return Ok(None);
        };
        let mut authority = authority.lock().map_err(|_| TransportError::Poisoned)?;
        authority
            .revocation_list(now_ms)
            .map(Some)
            .map_err(|_| TransportError::CertificateAuthorityUnavailable)
    }

    /// Revoke one certificate in the configured authority.
    ///
    /// Revocation is enforced when a new gRPC session is opened. It never
    /// rewrites a result already accepted on an open stream, and it does not
    /// roll back a completed side effect; the control plane resolves those
    /// through normal reconciliation.
    pub fn revoke_certificate(
        &self,
        serial_hex: &str,
        reason: RevocationReasonCode,
        now_ms: u64,
    ) -> Result<(), TransportError> {
        let authority = self
            .inner
            .certificate_authority
            .lock()
            .map_err(|_| TransportError::Poisoned)?
            .clone()
            .ok_or(TransportError::CertificateAuthorityUnavailable)?;
        let mut authority = authority.lock().map_err(|_| TransportError::Poisoned)?;
        authority
            .revoke(serial_hex, reason, now_ms)
            .map(|_| ())
            .map_err(|error| TransportError::CertificateAuthorityRejected(error.to_string()))
    }

    /// Services currently recorded in the durable control store.
    pub fn services(&self, tenant_id: &str) -> Result<Vec<ManagedService>, TransportError> {
        self.with_control_store_mut(|store| store.services(tenant_id))
    }

    /// Read one job from the durable control store, not the agent journal.
    pub fn control_job(
        &self,
        tenant_id: &str,
        job_id: &str,
    ) -> Result<Option<ControlJob>, TransportError> {
        self.with_control_store_mut(|store| store.job(tenant_id, job_id).cloned())
    }

    pub fn reconciliations(
        &self,
        tenant_id: &str,
        job_id: &str,
    ) -> Result<Vec<agent_control::ReconciliationRecord>, TransportError> {
        self.with_control_store_mut(|store| store.reconciliations(tenant_id, job_id).to_vec())
    }

    fn session_config(&self) -> SessionConfig {
        self.inner
            .session_config
            .lock()
            .map(|config| *config)
            .unwrap_or_default()
    }

    /// The binding of a connected session, read without performing any I/O.
    fn session_identity(
        &self,
        session_id: &str,
    ) -> Result<(String, String, String, String), TransportError> {
        let sessions = self
            .inner
            .sessions
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        let handle = sessions
            .get(session_id)
            .ok_or_else(|| TransportError::UnknownSession(session_id.to_owned()))?;
        let session = handle
            .session
            .lock()
            .map_err(|_| TransportError::Poisoned)?;
        Ok((
            session.tenant_id().to_owned(),
            session.host_id().to_owned(),
            session.environment().to_owned(),
            session.agent_id().to_owned(),
        ))
    }

    async fn run_connection(
        self,
        mut stream: Streaming<AgentMessage>,
        sender: mpsc::Sender<Result<ServerMessage, Status>>,
        certificate_identity: Option<CertificateRecord>,
    ) {
        let first = match stream.message().await {
            Ok(Some(message)) => message,
            _ => return,
        };

        if first.protocol_version != PROTOCOL_VERSION {
            let _ = sender
                .send(Ok(denial_hello("protocol_version_unsupported")))
                .await;
            return;
        }
        let body = match first.body {
            Some(body) => body,
            None => {
                let _ = sender.send(Ok(denial_hello("hello_required"))).await;
                return;
            }
        };
        let now_ms = now_unix_ms();
        if !matches!(
            body,
            agent_message::Body::Hello(_) | agent_message::Body::Resume(_)
        ) {
            let _ = sender.send(Ok(denial_hello("hello_required"))).await;
            return;
        }

        let established = match self.inner.authority.lock() {
            Ok(mut authority) => match body {
                agent_message::Body::Hello(hello) => {
                    let session = AgentSession::establish(
                        first.protocol_version,
                        &hello,
                        &mut *authority,
                        self.session_config(),
                        now_ms,
                    );
                    match session {
                        Ok(session) => {
                            let registered = authority.register_session(
                                &agent_enrollment::EnrollmentIdentity {
                                    tenant_id: session.tenant_id().to_owned(),
                                    host_id: session.host_id().to_owned(),
                                    environment: session.environment().to_owned(),
                                    agent_id: session.agent_id().to_owned(),
                                    capabilities: session.capabilities().clone(),
                                },
                                session.session_id(),
                                &session.resume_token_hash(),
                                session.expires_at_unix_ms(),
                                now_ms,
                            );
                            match registered {
                                Ok(()) => Some(Ok(session)),
                                Err(error) => Some(Err(TransportError::from(error))),
                            }
                        }
                        Err(error) => Some(Err(error.into())),
                    }
                }
                agent_message::Body::Resume(resume) => {
                    let session = AgentSession::resume(
                        first.protocol_version,
                        &resume,
                        &mut *authority,
                        self.session_config(),
                        now_ms,
                    );
                    Some(session.map_err(TransportError::from))
                }
                _ => unreachable!("handshake body was checked before locking"),
            },
            Err(_) => None,
        };
        let session = match established {
            Some(Ok(session)) => session,
            Some(Err(error)) => {
                let code = match &error {
                    TransportError::Session(error) => error.code().to_owned(),
                    other => other.code().to_owned(),
                };
                let _ = sender.send(Ok(denial_hello(&code))).await;
                return;
            }
            None => {
                let _ = sender.send(Ok(denial_hello("authority_unavailable"))).await;
                return;
            }
        };

        if let Some(certificate) = &certificate_identity
            && (certificate.tenant_id != session.tenant_id()
                || certificate.host_id != session.host_id()
                || certificate.agent_id != session.agent_id())
        {
            let _ = sender
                .send(Ok(denial_hello("certificate_binding_mismatch")))
                .await;
            return;
        }

        let session_id = session.session_id().to_owned();
        let session = Arc::new(Mutex::new(session));
        let inserted = match self.inner.sessions.lock() {
            Ok(mut sessions) => {
                if sessions.contains_key(&session_id) {
                    false
                } else {
                    TransportMetrics::increment(&self.inner.metrics.sessions_opened);
                    sessions.insert(
                        session_id.clone(),
                        SessionHandle {
                            session: Arc::clone(&session),
                            sender: sender.clone(),
                        },
                    );
                    true
                }
            }
            Err(_) => false,
        };
        if !inserted {
            let _ = sender
                .send(Ok(denial_hello("session_already_active")))
                .await;
            return;
        }

        let hello = match session.lock() {
            Ok(session) => Some(session.server_hello(now_unix_ms())),
            Err(_) => None,
        };
        let Some(hello) = hello else {
            self.remove_session(&session_id);
            let _ = sender.send(Ok(denial_hello("session_unavailable"))).await;
            return;
        };
        if sender
            .send(Ok(server_message(server_message::Body::Hello(hello))))
            .await
            .is_err()
        {
            self.remove_session(&session_id);
            return;
        }

        loop {
            let message = match stream.message().await {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(_) => break,
            };
            if let Some(response) = self.handle_message(&session, message).await
                && sender.send(Ok(response)).await.is_err()
            {
                break;
            }
        }
        self.remove_session(&session_id);
    }

    async fn handle_message(
        &self,
        session: &Arc<Mutex<AgentSession>>,
        message: AgentMessage,
    ) -> Option<ServerMessage> {
        if message.protocol_version != PROTOCOL_VERSION {
            return Some(server_error("protocol_version_unsupported", ""));
        }

        let body = match message.body {
            Some(body) => body,
            None => return Some(server_error("missing_body", "")),
        };

        match body {
            agent_message::Body::Heartbeat(heartbeat) => {
                let now = now_unix_ms();
                TransportMetrics::increment(&self.inner.metrics.heartbeats);
                // Clock skew or a zero timestamp is not a latency sample; a
                // future timestamp is clamped to zero rather than underflowing.
                if heartbeat.sent_at_unix_ms > 0 {
                    self.inner
                        .metrics
                        .observe_latency(now.saturating_sub(heartbeat.sent_at_unix_ms).min(60_000));
                }
                let result = {
                    let mut session = session.lock().ok()?;
                    session.heartbeat(&heartbeat, now_unix_ms())
                };
                Some(match result {
                    Ok(ack) => server_message(server_message::Body::HeartbeatAck(ack)),
                    Err(error) => server_error(error.code(), &heartbeat.session_id),
                })
            }
            agent_message::Body::Result(result) => {
                let status =
                    ResultStatus::try_from(result.status).unwrap_or(ResultStatus::Unspecified);
                let error_code =
                    (!result.error_code.is_empty()).then_some(result.error_code.as_str());
                let now_ms = now_unix_ms();
                let (outcome, tenant) = {
                    let mut session = session.lock().ok()?;
                    let tenant = session.tenant_id().to_owned();
                    let mut journal = self.inner.journal.lock().ok()?;
                    // A result is the first proof the agent ran the job. If the
                    // server never observed a start, record it before the
                    // terminal transition rather than rejecting a real result.
                    if journal
                        .get(&result.job_id)
                        .is_some_and(|record| record.state == JobState::Assigned)
                    {
                        let _ = session.mark_running(&result.job_id, &mut journal, now_ms);
                    }
                    (
                        session.record_result(
                            &result.job_id,
                            status,
                            error_code,
                            &mut journal,
                            now_ms,
                        ),
                        tenant,
                    )
                };
                // Mirror an accepted agent result into the durable control
                // store so the control-plane lifecycle is not journal-only.
                // A store failure is reported but cannot rewrite the agent's
                // local result.
                if outcome.is_ok() {
                    TransportMetrics::increment(&self.inner.metrics.results_accepted);
                } else {
                    TransportMetrics::increment(&self.inner.metrics.results_rejected);
                }
                if outcome.is_ok()
                    && let Ok(mut authority) = self.inner.authority.lock()
                    && let EnrollmentSource::Durable(store) = &mut *authority
                {
                    // A cancelled or already terminal job must not be rewritten
                    // by a late agent result. The journal keeps its local truth.
                    let terminal = store
                        .job(&tenant, &result.job_id)
                        .is_some_and(|job| crate::is_terminal_state(job.state));
                    if !terminal
                        && let Err(error) =
                            store.record_result(&tenant, &result.job_id, status, error_code, now_ms)
                    {
                        return Some(server_error(error.code(), &result.job_id));
                    }
                    if !terminal {
                        // Record the exact result identity and the bounded
                        // acknowledgement used to bind this delivery. Store
                        // failures are logged, never reported as a bad result.
                        let hash = agent_control::result_hash(&result.payload_json);
                        let attempt = format!("{}-{}", result.job_id, hash);
                        if let Ok(recorded) = store.record_attempt(
                            &tenant,
                            &result.job_id,
                            &format!("{status:?}"),
                            &hash,
                            error_code,
                            now_ms,
                        ) {
                            let _ = store.acknowledge_attempt(
                                &tenant,
                                &result.job_id,
                                recorded.attempt,
                                &attempt,
                                now_ms,
                            );
                        }
                    }
                }
                Some(match outcome {
                    Ok(ack) => server_message(server_message::Body::ResultAck(ack)),
                    Err(error) => server_error(error.code(), &result.job_id),
                })
            }
            agent_message::Body::ServiceInventory(report) => {
                if agent_contracts::validate_service_inventory(&report).is_err() {
                    return Some(server_error("invalid_service_inventory", ""));
                }
                let identity = {
                    let session = session.lock().ok()?;
                    (
                        session.tenant_id().to_owned(),
                        session.host_id().to_owned(),
                        session.agent_id().to_owned(),
                    )
                };
                let mut grouped: std::collections::BTreeMap<String, Vec<ManagedServiceInstance>> =
                    std::collections::BTreeMap::new();
                for instance in &report.instances {
                    grouped
                        .entry(instance.service_id.clone())
                        .or_default()
                        .push(ManagedServiceInstance {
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
                            cpu_percent: instance.cpu_percent,
                            vsz_kib: instance.vsz_kib,
                            io_read_bytes: instance.io_read_bytes,
                            io_write_bytes: instance.io_write_bytes,
                            listening_ports: instance.listening_ports.clone(),
                            pressure: instance.pressure.as_ref().map(|pressure| {
                                agent_control::ManagedPressure {
                                    cpu_some_avg10: pressure.cpu_some_avg10,
                                    memory_some_avg10: pressure.memory_some_avg10,
                                    io_some_avg10: pressure.io_some_avg10,
                                }
                            }),
                            container_id: instance.container_id.clone(),
                        });
                }
                let services: Vec<ManagedService> = grouped
                    .into_iter()
                    .map(|(service_id, instances)| ManagedService {
                        tenant_id: identity.0.clone(),
                        host_id: identity.1.clone(),
                        agent_id: identity.2.clone(),
                        service_id,
                        observed_at_unix_ms: report.generated_at_unix_ms,
                        truncated: report.truncated,
                        instances,
                    })
                    .collect();
                let systemd_units = report
                    .systemd_units
                    .iter()
                    .map(|unit| agent_control::ManagedSystemdUnit {
                        unit: unit.unit.clone(),
                        description: unit.description.clone(),
                        state: unit.state.clone(),
                        instances: unit.instances,
                    })
                    .collect();
                let containers = report
                    .containers
                    .iter()
                    .map(|container| agent_control::ManagedContainer {
                        container_id: container.container_id.clone(),
                        service_id: container.service_id.clone(),
                        name: container.name.clone(),
                        image: container.image.clone(),
                        state: container.state.clone(),
                    })
                    .collect();
                let registered_services = report
                    .registered_services
                    .iter()
                    .map(|service| agent_control::ManagedRegisteredService {
                        service_id: service.service_id.clone(),
                        display_name: service.display_name.clone(),
                        description: service.description.clone(),
                    })
                    .collect();
                let mut authority = self.inner.authority.lock().ok()?;
                let EnrollmentSource::Durable(store) = &mut *authority else {
                    return Some(server_error("service_inventory_requires_durable_store", ""));
                };
                match store.record_service_inventory_with_metadata(
                    &identity.0,
                    &identity.1,
                    &identity.2,
                    report.generated_at_unix_ms,
                    report.truncated,
                    services,
                    systemd_units,
                    containers,
                    registered_services,
                ) {
                    Ok(_) => None,
                    Err(error) => Some(server_error(error.code(), "")),
                }
            }
            agent_message::Body::ServiceMetrics(report) => {
                if agent_contracts::validate_service_metrics(&report).is_err() {
                    return Some(server_error("invalid_service_metrics", ""));
                }
                let observed = report
                    .samples
                    .iter()
                    .map(|sample| sample.sampled_at_unix_ms)
                    .max()?;
                let identity = {
                    let session = session.lock().ok()?;
                    (
                        session.tenant_id().to_owned(),
                        session.host_id().to_owned(),
                        session.agent_id().to_owned(),
                    )
                };
                let samples: Vec<agent_control::ManagedMetricSample> = report
                    .samples
                    .iter()
                    .take(agent_kafka::MAX_SAMPLES_PER_REPORT)
                    .map(|sample| agent_control::ManagedMetricSample {
                        service_id: sample.service_id.clone(),
                        instance_id: sample.instance_id.clone(),
                        pid: sample.pid,
                        sampled_at_unix_ms: sample.sampled_at_unix_ms,
                        cpu_percent: sample.cpu_percent,
                        rss_kib: sample.rss_kib,
                        threads: sample.threads,
                        fd_count: sample.fd_count,
                        uptime_ms: sample.uptime_ms,
                        vsz_kib: sample.vsz_kib,
                        io_read_bytes: sample.io_read_bytes,
                        io_write_bytes: sample.io_write_bytes,
                        pressure: sample.pressure.as_ref().map(|pressure| {
                            agent_control::ManagedPressure {
                                cpu_some_avg10: pressure.cpu_some_avg10,
                                memory_some_avg10: pressure.memory_some_avg10,
                                io_some_avg10: pressure.io_some_avg10,
                            }
                        }),
                    })
                    .collect();
                let publisher = self.inner.metric_publisher.lock().ok()?.clone();
                let outcome = {
                    let mut authority = self.inner.authority.lock().ok()?;
                    let EnrollmentSource::Durable(store) = &mut *authority else {
                        return Some(server_error("service_metrics_requires_durable_store", ""));
                    };
                    store.record_service_metrics(
                        &identity.0,
                        &identity.1,
                        &identity.2,
                        observed,
                        samples.clone(),
                    )
                };
                if let Err(error) = outcome {
                    return Some(server_error(error.code(), ""));
                }
                // Downstream projection only. A failed publish never rewrites
                // the durable record or the agent's acknowledgement.
                if let Some(publisher) = publisher {
                    for stored in &samples {
                        for (key, payload) in
                            agent_kafka::service_metric_payload(&identity.0, &identity.1, stored)
                        {
                            if let Err(error) = publisher
                                .publish(agent_kafka::SERVICES_METRICS_TOPIC, &key, &payload)
                                .await
                            {
                                eprintln!("service metric publication failed: {error}");
                            }
                        }
                    }
                }
                None
            }
            agent_message::Body::ServiceHealth(report) => {
                if agent_contracts::validate_service_health(&report).is_err() {
                    return Some(server_error("invalid_service_health", ""));
                }
                let identity = {
                    let session = session.lock().ok()?;
                    (
                        session.tenant_id().to_owned(),
                        session.host_id().to_owned(),
                        session.agent_id().to_owned(),
                    )
                };
                let checks = report
                    .checks
                    .iter()
                    .map(|check| agent_control::ManagedHealthCheck {
                        observed_at_unix_ms: check.observed_at_unix_ms,
                        check_id: check.check_id.clone(),
                        service_id: check.service_id.clone(),
                        status: check.status.clone(),
                        consecutive_failures: check.consecutive_failures,
                        consecutive_successes: check.consecutive_successes,
                        last_success: check.last_success,
                        latency_ms: check.latency_ms,
                        status_code: check.status_code,
                        error_code: check.error_code.clone(),
                    })
                    .collect();
                let observed = now_unix_ms();
                let mut authority = self.inner.authority.lock().ok()?;
                let EnrollmentSource::Durable(store) = &mut *authority else {
                    return Some(server_error("service_health_requires_durable_store", ""));
                };
                match store.record_service_health(
                    &identity.0,
                    &identity.1,
                    &identity.2,
                    observed,
                    checks,
                ) {
                    Ok(_) => None,
                    Err(error) => Some(server_error(error.code(), "")),
                }
            }
            agent_message::Body::ServiceLogs(report) => {
                if agent_contracts::validate_service_logs(&report).is_err() {
                    return Some(server_error("invalid_service_logs", ""));
                }
                let identity = {
                    let session = session.lock().ok()?;
                    (
                        session.tenant_id().to_owned(),
                        session.host_id().to_owned(),
                        session.agent_id().to_owned(),
                    )
                };
                let observed = report
                    .lines
                    .iter()
                    .map(|line| line.observed_at_unix_ms)
                    .max()
                    .unwrap_or_else(now_unix_ms);
                let lines: Vec<agent_control::ManagedLogLine> = report
                    .lines
                    .iter()
                    .map(|line| agent_control::ManagedLogLine {
                        service_id: line.service_id.clone(),
                        source: line.source.clone(),
                        observed_at_unix_ms: line.observed_at_unix_ms,
                        line: line.line.clone(),
                    })
                    .collect();
                let mut authority = self.inner.authority.lock().ok()?;
                let EnrollmentSource::Durable(store) = &mut *authority else {
                    return Some(server_error("service_logs_requires_durable_store", ""));
                };
                match store.record_service_logs(
                    &identity.0,
                    &identity.1,
                    &identity.2,
                    observed,
                    lines,
                ) {
                    Ok(_) => None,
                    Err(error) => Some(server_error(error.code(), "")),
                }
            }
            // Progress and capability advertisements are informational until a
            // later contract version defines an acknowledgement.
            agent_message::Body::Progress(_) | agent_message::Body::Capabilities(_) => None,
            // The peer already acknowledged a cancellation; nothing to add.
            agent_message::Body::CancellationAck(_) => None,
            // A transport-level error is not a job result. The agent must send an
            // explicit `JobResult` so the journal can record a terminal state.
            agent_message::Body::Error(_) => None,
            agent_message::Body::Hello(_) => Some(server_error("duplicate_hello", "")),
            agent_message::Body::Resume(_) => Some(server_error("duplicate_resume", "")),
        }
    }

    fn remove_session(&self, session_id: &str) {
        if let Ok(mut sessions) = self.inner.sessions.lock()
            && sessions.remove(session_id).is_some()
        {
            TransportMetrics::increment(&self.inner.metrics.sessions_closed);
        }
    }
}

#[tonic::async_trait]
impl AgentTransport for TransportService {
    type OpenStream = BoxStream<ServerMessage>;

    async fn open(
        &self,
        request: Request<Streaming<AgentMessage>>,
    ) -> Result<Response<Self::OpenStream>, Status> {
        let authority = self
            .inner
            .certificate_authority
            .lock()
            .map_err(|_| Status::internal("certificate_authority_unavailable"))?
            .clone();
        let certificate_identity = if let Some(authority) = authority {
            let der = request
                .peer_certs()
                .and_then(|certificates| {
                    certificates
                        .first()
                        .map(|certificate| certificate.as_ref().to_vec())
                })
                .ok_or_else(|| Status::unauthenticated("client_certificate_required"))?;
            let authority = authority
                .lock()
                .map_err(|_| Status::internal("certificate_authority_unavailable"))?;
            let now_ms = now_unix_ms();
            let record = authority
                .verify_der(&der, now_ms)
                .map_err(|error| Status::unauthenticated(error.code()))?;
            if record.use_case != CertificateUse::Client {
                return Err(Status::unauthenticated("certificate_use_mismatch"));
            }
            Some(record)
        } else {
            None
        };

        let (sender, receiver) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
        let service = self.clone();
        let stream = request.into_inner();
        tokio::spawn(async move {
            service
                .run_connection(stream, sender, certificate_identity)
                .await;
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

/// Build a server TLS configuration that requires a client certificate signed by
/// the supplied CA.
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

/// Build a client TLS configuration with a pinned CA and a client identity.
pub fn client_tls_config(
    ca_pem: impl AsRef<[u8]>,
    certificate_pem: impl AsRef<[u8]>,
    private_key_pem: impl AsRef<[u8]>,
    domain: &str,
) -> ClientTlsConfig {
    ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca_pem.as_ref()))
        .identity(Identity::from_pem(
            certificate_pem.as_ref(),
            private_key_pem.as_ref(),
        ))
        .domain_name(domain)
}

/// Build the server service wrapper. Callers can then serve it with tonic.
pub fn server(service: TransportService) -> AgentTransportServer<TransportService> {
    AgentTransportServer::new(service)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

/// Build a client over a channel.
pub fn client(channel: Channel) -> AgentTransportClient<Channel> {
    AgentTransportClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

fn server_message(body: server_message::Body) -> ServerMessage {
    ServerMessage {
        protocol_version: PROTOCOL_VERSION,
        body: Some(body),
    }
}

fn server_error(code: &str, job_id: &str) -> ServerMessage {
    server_message(server_message::Body::Error(ServerError {
        code: code.to_owned(),
        message: String::new(),
        job_id: job_id.to_owned(),
        retryable: false,
    }))
}

fn denial_hello(code: &str) -> ServerMessage {
    server_message(server_message::Body::Hello(ServerHello {
        session_id: String::new(),
        tenant_id: String::new(),
        host_id: String::new(),
        environment: String::new(),
        granted_capabilities: Vec::new(),
        server_time_unix_ms: now_unix_ms(),
        heartbeat_interval_ms: 0,
        session_expires_at_unix_ms: 0,
        server_nonce: String::new(),
        denial_code: code.to_owned(),
        session_resume_token: String::new(),
        resumed: false,
    }))
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

/// Terminal control-job states used to protect against late results.
pub(crate) fn is_terminal_state(state: agent_control::ControlJobState) -> bool {
    use agent_control::ControlJobState as State;
    matches!(
        state,
        State::Succeeded | State::Failed | State::Cancelled | State::UnknownOutcome
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{
        AuthorizationRequest, Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet,
        TrustedKey,
    };
    use agent_contracts::v1::{AgentHello, JobResult, ResumeHello};
    use agent_control::{ControlJobState, ReconciliationResolution};
    use agent_enrollment::MIN_TTL_MS;
    use agent_gate::{SessionBinding, verify_assignment};
    use agent_pki::{
        CertificateAuthority, CertificateStore, CertificateUse, MIN_CERT_TTL_MS,
        RevocationReasonCode,
    };
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    };
    use std::collections::BTreeSet;
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    pub(super) struct TestPki {
        pub(super) ca_pem: String,
        pub(super) server_cert_pem: String,
        pub(super) server_key_pem: String,
        pub(super) client_cert_pem: String,
        pub(super) client_key_pem: String,
    }

    impl TestPki {
        pub(super) fn generate() -> Self {
            let ca_key = KeyPair::generate().expect("ca key");
            let mut ca_params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
            ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            ca_params
                .distinguished_name
                .push(DnType::CommonName, "agent-test-ca");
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
                CertificateParams::new(vec!["agent-1".to_owned()]).expect("client params");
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

    struct TestServer {
        address: std::net::SocketAddr,
        service: TransportService,
        pki: TestPki,
        handle: tokio::task::JoinHandle<()>,
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    async fn start_server(label: &str) -> TestServer {
        let directory = std::env::temp_dir().join(format!(
            "agent-transport-{label}-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let journal = Journal::open(directory.join("journal.jsonl")).expect("journal");
        let service = TransportService::new(EnrollmentAuthority::new(), journal);
        let pki = TestPki::generate();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("addr");
        let tls = server_tls_config(&pki.server_cert_pem, &pki.server_key_pem, &pki.ca_pem);
        let router = tonic::transport::Server::builder()
            .tls_config(tls)
            .expect("tls")
            .add_service(server(service.clone()));
        let handle = tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        TestServer {
            address,
            service,
            pki,
            handle,
        }
    }

    async fn start_durable_server(label: &str) -> (TestServer, std::path::PathBuf) {
        let directory = std::env::temp_dir().join(format!(
            "agent-transport-durable-{label}-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let control_path = directory.join("control.jsonl");
        let mut store = ControlStore::open(&control_path).expect("control store");
        store
            .register_host("tenant-a", "host-1", "prod", now_unix_ms())
            .expect("host");
        store
            .register_agent(
                "tenant-a",
                "host-1",
                "agent-1",
                "a".repeat(64),
                now_unix_ms() + 1,
            )
            .expect("agent");
        let journal = Journal::open(directory.join("journal.jsonl")).expect("journal");
        let service = TransportService::with_control_store(store, journal);
        let pki = TestPki::generate();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("addr");
        let tls = server_tls_config(&pki.server_cert_pem, &pki.server_key_pem, &pki.ca_pem);
        let router = tonic::transport::Server::builder()
            .tls_config(tls)
            .expect("tls")
            .add_service(server(service.clone()));
        let handle = tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (
            TestServer {
                address,
                service,
                pki,
                handle,
            },
            control_path,
        )
    }

    fn capabilities(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    pub(super) fn hello(token: &str) -> AgentMessage {
        AgentMessage {
            protocol_version: PROTOCOL_VERSION,
            body: Some(agent_message::Body::Hello(AgentHello {
                agent_id: "agent-1".to_owned(),
                tenant_id: "tenant-a".to_owned(),
                host_id: "host-1".to_owned(),
                environment: "prod".to_owned(),
                enrollment_token: token.to_owned(),
                requested_capabilities: vec!["host.uptime.inspect".to_owned()],
                nonce: "hello-nonce".to_owned(),
                sent_at_unix_ms: now_unix_ms(),
            })),
        }
    }

    fn assignment(job_id: &str) -> JobAssignment {
        let now = now_unix_ms();
        JobAssignment {
            job_id: job_id.to_owned(),
            operation_id: "host.uptime.inspect".to_owned(),
            operation_version: 1,
            parameter_hash: agent_session::canonical_empty_parameter_hash(),
            arguments_json: b"{}".to_vec(),
            issued_at_unix_ms: now,
            expires_at_unix_ms: now + 60_000,
            nonce: format!("assignment-{job_id}"),
            playbook_version: 0,
            authorization_json: Vec::new(),
        }
    }

    async fn connect(
        server: &TestServer,
        token: &str,
    ) -> (
        AgentTransportClient<Channel>,
        mpsc::Sender<AgentMessage>,
        tonic::Streaming<ServerMessage>,
        ServerHello,
    ) {
        connect_with(server, hello(token)).await
    }

    async fn connect_with(
        server: &TestServer,
        message: AgentMessage,
    ) -> (
        AgentTransportClient<Channel>,
        mpsc::Sender<AgentMessage>,
        tonic::Streaming<ServerMessage>,
        ServerHello,
    ) {
        let tls = client_tls_config(
            &server.pki.ca_pem,
            &server.pki.client_cert_pem,
            &server.pki.client_key_pem,
            "localhost",
        );
        let channel = Channel::from_shared(format!("https://localhost:{}", server.address.port()))
            .expect("endpoint")
            .tls_config(tls)
            .expect("client tls")
            .connect()
            .await
            .expect("connect");
        let mut client = client(channel);
        let (sender, receiver) = mpsc::channel(8);
        sender.send(message).await.expect("send hello");
        let response = client
            .open(ReceiverStream::new(receiver))
            .await
            .expect("open stream");
        let mut stream = response.into_inner();
        let server_hello = match stream.message().await.expect("hello response") {
            Some(ServerMessage {
                body: Some(server_message::Body::Hello(hello)),
                ..
            }) => hello,
            other => panic!("expected server hello, got {other:?}"),
        };
        (client, sender, stream, server_hello)
    }

    #[tokio::test]
    async fn mtls_stream_establishes_a_session_and_wires_the_journal() {
        let server = start_server("happy").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");

        let (_client, sender, mut stream, hello) = connect(&server, issued.expose_secret()).await;
        assert!(hello.denial_code.is_empty());
        assert!(hello.session_id.starts_with("ses_"));
        assert_eq!(hello.granted_capabilities, vec!["host.uptime.inspect"]);
        assert_eq!(server.service.connected_sessions().expect("sessions"), 1);

        let outcome = server
            .service
            .assign(&hello.session_id, assignment("job-1"), now_unix_ms())
            .await
            .expect("assign");
        assert!(outcome.should_dispatch());

        let assignment = match stream.message().await.expect("assignment") {
            Some(ServerMessage {
                body: Some(server_message::Body::Assignment(assignment)),
                ..
            }) => assignment,
            other => panic!("expected assignment, got {other:?}"),
        };
        assert_eq!(assignment.job_id, "job-1");
        assert_eq!(
            server.service.job_state("job-1").expect("state"),
            Some(JobState::Assigned)
        );
        assert_eq!(
            server
                .service
                .mark_running(&hello.session_id, "job-1", now_unix_ms())
                .expect("mark running"),
            JobState::Running
        );

        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::Heartbeat(
                    agent_contracts::v1::Heartbeat {
                        session_id: hello.session_id.clone(),
                        sequence: 1,
                        sent_at_unix_ms: now_unix_ms(),
                    },
                )),
            })
            .await
            .expect("heartbeat");
        match stream.message().await.expect("heartbeat ack") {
            Some(ServerMessage {
                body: Some(server_message::Body::HeartbeatAck(ack)),
                ..
            }) => assert_eq!(ack.sequence, 1),
            other => panic!("expected heartbeat ack, got {other:?}"),
        }

        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::Result(JobResult {
                    job_id: "job-1".to_owned(),
                    status: ResultStatus::Ok as i32,
                    observed_at_unix_ms: now_unix_ms(),
                    duration_ms: 3,
                    payload_json: br#"{"uptime_seconds":1}"#.to_vec(),
                    truncated: false,
                    error_code: String::new(),
                })),
            })
            .await
            .expect("result");
        match stream.message().await.expect("result ack") {
            Some(ServerMessage {
                body: Some(server_message::Body::ResultAck(ack)),
                ..
            }) => assert!(ack.accepted),
            other => panic!("expected result ack, got {other:?}"),
        }
        assert_eq!(
            server.service.job_state("job-1").expect("state"),
            Some(JobState::Succeeded)
        );
    }

    #[tokio::test]
    async fn protocol_version_mismatch_is_denied_before_token_consumption() {
        let server = start_server("protocol-version").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");

        let mut message = hello(issued.expose_secret());
        message.protocol_version = PROTOCOL_VERSION + 1;
        let (_client, _sender, _stream, denied) = connect_with(&server, message).await;
        assert_eq!(denied.denial_code, "protocol_version_unsupported");

        // The rejected stream must not consume the legitimate enrollment grant.
        let (_client, _sender, _stream, accepted) = connect(&server, issued.expose_secret()).await;
        assert!(accepted.denial_code.is_empty());
    }

    #[tokio::test]
    async fn unknown_enrollment_token_is_denied_with_a_machine_code() {
        let server = start_server("denied").await;
        let (_client, _sender, _stream, hello) = connect(
            &server,
            "enr_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        )
        .await;
        assert_eq!(hello.denial_code, "enrollment_unknown_token");
        assert!(hello.session_id.is_empty());
        assert_eq!(server.service.connected_sessions().expect("sessions"), 0);
    }

    #[tokio::test]
    async fn a_client_without_a_certificate_is_rejected() {
        let server = start_server("no-client-cert").await;
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(server.pki.ca_pem.as_bytes()))
            .domain_name("localhost");
        let channel = Channel::from_shared(format!("https://localhost:{}", server.address.port()))
            .expect("endpoint")
            .tls_config(tls)
            .expect("client tls")
            .connect()
            .await;

        match channel {
            Err(_) => {}
            Ok(channel) => {
                let mut client = client(channel);
                let (_sender, receiver) = mpsc::channel(1);
                let result = client.open(ReceiverStream::new(receiver)).await;
                assert!(
                    result.is_err(),
                    "a client without a certificate must not open a stream"
                );
            }
        }
        assert_eq!(server.service.connected_sessions().expect("sessions"), 0);
    }

    #[tokio::test]
    async fn a_second_stream_cannot_reuse_the_enrollment_token() {
        let server = start_server("reuse").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");

        let (_client, _sender, _stream, hello) = connect(&server, issued.expose_secret()).await;
        assert!(hello.denial_code.is_empty());

        let (_client, _sender, _stream, second) = connect(&server, issued.expose_secret()).await;
        assert_eq!(second.denial_code, "enrollment_already_consumed");
    }

    #[test]
    fn published_enrollment_debug_redacts_the_secret() {
        let published = PublishedEnrollment {
            secret: "enr_secret_must_not_appear".to_owned(),
            token_hash: "a".repeat(64),
        };
        let rendered = format!("{published:?}");
        assert!(!rendered.contains("enr_secret_must_not_appear"));
        assert!(rendered.contains("<redacted>"));
    }

    #[tokio::test]
    async fn durable_enrollment_is_hashed_and_single_use_over_the_wire() {
        let (server, control_path) = start_durable_server("durable").await;
        assert!(server.service.enrollment_is_durable());

        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");
        let secret = issued.expose_secret().to_owned();
        let token_hash = issued.token_hash().to_owned();

        let raw = std::fs::read_to_string(&control_path).expect("read control log");
        assert!(raw.contains(&token_hash));
        assert!(!raw.contains(&secret));
        assert!(!raw.contains("enr_"));

        let (_client, _sender, _stream, hello) = connect(&server, &secret).await;
        assert!(hello.denial_code.is_empty());
        assert!(hello.session_id.starts_with("ses_"));
        let session_id = hello.session_id.clone();

        let (_client, _sender, _stream, second) = connect(&server, &secret).await;
        assert_eq!(second.denial_code, "enrollment_already_consumed");

        let raw = std::fs::read_to_string(&control_path).expect("read consumed log");
        assert!(raw.contains(&token_hash));
        assert!(raw.contains("\"type\":\"enrollment_consumed\""));
        assert!(raw.contains(&format!("\"session_id\":\"{session_id}\"")));
        assert!(!raw.contains(&secret));
    }

    #[tokio::test]
    async fn durable_enrollment_requires_a_registered_agent() {
        let (server, _control_path) = start_durable_server("durable-unknown").await;
        let error = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-9",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect_err("unregistered agent");
        assert!(matches!(
            error,
            TransportError::Enrollment(EnrollmentError::InvalidField("agent_id"))
        ));
    }

    fn resume_message(hello: &ServerHello, token: &str) -> AgentMessage {
        AgentMessage {
            protocol_version: PROTOCOL_VERSION,
            body: Some(agent_message::Body::Resume(ResumeHello {
                session_id: hello.session_id.clone(),
                agent_id: "agent-1".to_owned(),
                tenant_id: "tenant-a".to_owned(),
                host_id: "host-1".to_owned(),
                environment: "prod".to_owned(),
                resume_token: token.to_owned(),
                requested_capabilities: vec!["host.uptime.inspect".to_owned()],
                nonce: "resume-nonce".to_owned(),
                sent_at_unix_ms: now_unix_ms(),
            })),
        }
    }

    async fn wait_until_no_sessions(service: &TransportService) {
        for _ in 0..200 {
            if service.connected_sessions().expect("sessions") == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("session did not close");
    }

    #[tokio::test]
    async fn durable_session_resume_rotates_the_token_and_rejects_replay() {
        let (server, control_path) = start_durable_server("resume").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");

        let (client1, sender1, stream1, hello1) = connect(&server, issued.expose_secret()).await;
        assert!(hello1.denial_code.is_empty());
        assert!(!hello1.resumed);
        assert!(hello1.session_resume_token.starts_with("sres_"));
        let first_resume_token = hello1.session_resume_token.clone();

        drop(client1);
        drop(sender1);
        drop(stream1);
        wait_until_no_sessions(&server.service).await;

        let (client2, sender2, stream2, hello2) =
            connect_with(&server, resume_message(&hello1, &first_resume_token)).await;
        assert!(hello2.denial_code.is_empty(), "{}", hello2.denial_code);
        assert!(hello2.resumed);
        assert_eq!(hello2.session_id, hello1.session_id);
        assert_ne!(hello2.session_resume_token, first_resume_token);
        let second_resume_token = hello2.session_resume_token.clone();

        let raw = std::fs::read_to_string(&control_path).expect("read log");
        assert!(raw.contains("\"type\":\"session_registered\""));
        assert!(raw.contains("\"type\":\"session_resumed\""));
        assert!(!raw.contains(&first_resume_token));
        assert!(!raw.contains(&second_resume_token));

        drop(client2);
        drop(sender2);
        drop(stream2);
        wait_until_no_sessions(&server.service).await;

        // The first token was rotated and cannot be replayed.
        let (_client3, _sender3, _stream3, denied) =
            connect_with(&server, resume_message(&hello1, &first_resume_token)).await;
        assert_eq!(denied.denial_code, "session_resume_unknown_token");
        assert!(denied.session_id.is_empty());

        wait_until_no_sessions(&server.service).await;
        let (_client4, _sender4, _stream4, resumed) =
            connect_with(&server, resume_message(&hello2, &second_resume_token)).await;
        assert!(resumed.denial_code.is_empty(), "{}", resumed.denial_code);
        assert!(resumed.resumed);
        assert_eq!(resumed.session_id, hello1.session_id);
    }

    #[tokio::test]
    async fn memory_mode_rejects_session_resume_as_unavailable() {
        let (server, _control_path) = start_durable_server("memory-resume").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");
        let (client, sender, stream, hello) = connect(&server, issued.expose_secret()).await;
        drop(client);
        drop(sender);
        drop(stream);
        wait_until_no_sessions(&server.service).await;
        let (memory_server, _) = (start_server("memory-mode").await, ());
        let denied = connect_with(
            &memory_server,
            resume_message(&hello, &hello.session_resume_token),
        )
        .await;
        assert_eq!(denied.3.denial_code, "session_resume_unavailable");
    }

    async fn start_authorized_server(
        label: &str,
        extra_jobs: &[&str],
    ) -> (TestServer, TrustedKey, u64) {
        let directory = std::env::temp_dir().join(format!(
            "agent-transport-authorized-{label}-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let now = now_unix_ms();
        let mut store = ControlStore::open(directory.join("control.jsonl")).expect("control store");
        store
            .register_host("tenant-a", "host-1", "prod", now)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "a".repeat(64), now + 1)
            .expect("agent");

        let issuer = GrantIssuer::from_seed("key-1", [7u8; 32]).expect("issuer");
        let trusted =
            TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted key");
        let policy = PolicySet::new(
            7,
            vec![
                PolicyRule::new(
                    "tenant-a",
                    "prod",
                    "host.uptime.inspect",
                    1,
                    PolicyEffect::Allow,
                )
                .expect("policy rule"),
            ],
        )
        .expect("policy");
        let authorizer = Authorizer::new(policy, issuer);
        let request = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-authorized",
            "host.uptime.inspect",
            1,
            agent_session::canonical_empty_parameter_hash(),
            3,
        )
        .expect("authorization request");
        let grant = authorizer
            .authorize(&request, None, now, 60_000)
            .expect("grant");
        store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-authorized",
                "host.uptime.inspect",
                1,
                &request.parameter_hash,
                now,
            )
            .expect("job");
        store
            .authorize_job(grant, None, now)
            .expect("authorization");
        for job_id in extra_jobs {
            let extra = AuthorizationRequest::new(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                (*job_id).to_owned(),
                "host.uptime.inspect",
                1,
                agent_session::canonical_empty_parameter_hash(),
                3,
            )
            .expect("extra request");
            let extra_grant = authorizer
                .authorize(&extra, None, now, 60_000)
                .expect("extra grant");
            store
                .create_job(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    job_id,
                    "host.uptime.inspect",
                    1,
                    &extra.parameter_hash,
                    now,
                )
                .expect("extra job");
            store
                .authorize_job(extra_grant, None, now)
                .expect("extra authorization");
        }

        let journal = Journal::open(directory.join("journal.jsonl")).expect("journal");
        let service = TransportService::with_control_store(store, journal)
            .require_authorization(GrantVerifier::new(trusted.clone()));
        let pki = TestPki::generate();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("addr");
        let tls = server_tls_config(&pki.server_cert_pem, &pki.server_key_pem, &pki.ca_pem);
        let router = tonic::transport::Server::builder()
            .tls_config(tls)
            .expect("tls")
            .add_service(server(service.clone()));
        let handle = tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (
            TestServer {
                address,
                service,
                pki,
                handle,
            },
            trusted,
            now,
        )
    }

    #[tokio::test]
    async fn a_persisted_grant_verifies_after_crossing_the_mtls_stream() {
        let (server, trusted, now) = start_authorized_server("wire", &[]).await;
        assert!(server.service.authorization_is_required());

        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now,
            )
            .expect("issue enrollment");
        let (_client, _sender, mut stream, hello) = connect(&server, issued.expose_secret()).await;
        assert!(hello.denial_code.is_empty());

        let outcomes = server
            .service
            .dispatch_pending_authorized("tenant-a", &hello.session_id, now)
            .await
            .expect("dispatch");
        assert_eq!(
            outcomes,
            vec![DispatchOutcome::Dispatched {
                job_id: "job-authorized".to_owned()
            }]
        );

        let assignment = match stream.message().await.expect("assignment") {
            Some(ServerMessage {
                body: Some(server_message::Body::Assignment(assignment)),
                ..
            }) => assignment,
            other => panic!("expected authorized assignment, got {other:?}"),
        };
        assert_eq!(assignment.job_id, "job-authorized");
        assert_eq!(assignment.playbook_version, 3);
        assert!(!assignment.authorization_json.is_empty());

        let binding = SessionBinding {
            tenant_id: &hello.tenant_id,
            host_id: &hello.host_id,
            environment: &hello.environment,
            agent_id: "agent-1",
        };
        let mut agent_verifier = GrantVerifier::new(trusted);
        let verified = verify_assignment(&binding, &assignment, &mut agent_verifier, now + 1)
            .expect("agent-side verification");
        assert_eq!(verified.authorization.job_id, "job-authorized");
        assert_eq!(verified.envelope.grant.binding.playbook_version, 3);
        assert_eq!(
            server.service.job_state("job-authorized").expect("state"),
            Some(JobState::Assigned)
        );
    }

    #[tokio::test]
    async fn an_unauthorized_assignment_is_not_journaled_or_delivered() {
        let (server, _trusted, now) = start_authorized_server("denied-assignment", &[]).await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now,
            )
            .expect("issue enrollment");
        let (_client, sender, mut stream, hello) = connect(&server, issued.expose_secret()).await;

        let error = server
            .service
            .assign(&hello.session_id, assignment("job-unauthorized"), now)
            .await
            .expect_err("unauthorized");
        assert_eq!(error.code(), "gate_authorization_required");
        assert_eq!(
            server.service.job_state("job-unauthorized").expect("state"),
            None
        );
        assert_eq!(
            server
                .service
                .metrics_snapshot()
                .expect("metrics")
                .verification_failures_total,
            1
        );

        // The next stream message is the heartbeat ack, proving no assignment
        // was queued for delivery.
        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::Heartbeat(
                    agent_contracts::v1::Heartbeat {
                        session_id: hello.session_id.clone(),
                        sequence: 1,
                        sent_at_unix_ms: now_unix_ms(),
                    },
                )),
            })
            .await
            .expect("heartbeat");
        match stream.message().await.expect("next message") {
            Some(ServerMessage {
                body: Some(server_message::Body::HeartbeatAck(ack)),
                ..
            }) => assert_eq!(ack.sequence, 1),
            other => panic!("expected heartbeat ack, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn failed_send_is_reconciled_only_when_the_policy_requires_it() {
        // Default: a failed send leaves a durable `dispatched` record with no
        // operator decision recorded.
        let (server, _, now) = start_authorized_server("reconcile-default", &["job-fail-1"]).await;
        let outcomes = server
            .service
            .dispatch_pending_authorized("tenant-a", "ses_missing", now)
            .await
            .expect("dispatch");
        assert!(outcomes.iter().any(|outcome| matches!(
            outcome,
            DispatchOutcome::SendFailed {
                uncertain: false,
                ..
            }
        )));
        assert_eq!(
            server
                .service
                .control_job("tenant-a", "job-fail-1")
                .expect("control job")
                .expect("job")
                .state,
            ControlJobState::Dispatched
        );
        assert!(
            server
                .service
                .reconciliations("tenant-a", "job-fail-1")
                .expect("reconciliations")
                .is_empty()
        );

        // Explicit operator resolution is terminal and idempotent.
        let resolved = server
            .service
            .reconcile_job(
                "tenant-a",
                "job-fail-1",
                ReconciliationResolution::UnknownOutcome,
                Some("operator_unconfirmed"),
                now + 1,
            )
            .expect("reconcile");
        assert_eq!(resolved.state, ControlJobState::UnknownOutcome);
        assert_eq!(
            server
                .service
                .reconcile_job(
                    "tenant-a",
                    "job-fail-1",
                    ReconciliationResolution::UnknownOutcome,
                    Some("operator_unconfirmed"),
                    now + 2,
                )
                .expect("idempotent")
                .state,
            ControlJobState::UnknownOutcome
        );

        // With the automatic policy, a failed send terminates as
        // unknown_outcome and records the machine reason.
        let (server, _, now) = start_authorized_server("reconcile-auto", &["job-fail-2"]).await;
        let service = server
            .service
            .clone()
            .with_dispatch_failure_policy(DispatchFailurePolicy::MarkUnknownOutcome);
        let outcomes = service
            .dispatch_pending_authorized("tenant-a", "ses_missing", now)
            .await
            .expect("dispatch");
        assert!(outcomes.iter().any(|outcome| matches!(
            outcome,
            DispatchOutcome::SendFailed {
                uncertain: false,
                ..
            }
        )));
        eprintln!(
            "AUTO OUTCOMES: {outcomes:?} STATE: {:?}",
            service.control_job("tenant-a", "job-fail-2").expect("job")
        );
        let records = service
            .reconciliations("tenant-a", "job-fail-2")
            .expect("records");
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].reason_code.as_deref(),
            Some("transport_send_failed")
        );
        assert_eq!(
            service
                .control_job("tenant-a", "job-fail-2")
                .expect("job")
                .expect("job")
                .state,
            ControlJobState::UnknownOutcome
        );
    }

    async fn start_ca_server(
        label: &str,
        revoke_client: bool,
        client_agent: &str,
    ) -> (TestServer, String, String, String) {
        let directory = std::env::temp_dir().join(format!(
            "agent-transport-ca-{label}-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let now = now_unix_ms();
        let store = CertificateStore::open(directory.join("certs.jsonl")).expect("cert store");
        let mut ca = CertificateAuthority::generate("agent-test-ca")
            .expect("ca")
            .with_store(store)
            .expect("with store");
        let ca_pem = ca.ca_certificate_pem().to_owned();

        let server_cert = ca
            .issue(
                "tenant-a",
                "host-1",
                "agent-1",
                "localhost",
                CertificateUse::Server,
                MIN_CERT_TTL_MS,
                now,
            )
            .expect("server cert");
        let server_cert_pem = server_cert.certificate_pem().to_owned();
        let server_key_pem = server_cert.expose_private_key_pem().to_owned();
        let client_cert = ca
            .issue(
                "tenant-a",
                "host-1",
                client_agent,
                client_agent,
                CertificateUse::Client,
                MIN_CERT_TTL_MS,
                now,
            )
            .expect("client cert");
        let client_cert_pem = client_cert.certificate_pem().to_owned();
        let client_key_pem = client_cert.expose_private_key_pem().to_owned();
        let client_serial = client_cert.record.serial_hex.clone();
        if revoke_client {
            ca.revoke(
                &client_cert.record.serial_hex,
                RevocationReasonCode::KeyCompromise,
                now + 1,
            )
            .expect("revoke");
        }

        let journal = Journal::open(directory.join("journal.jsonl")).expect("journal");
        let service = TransportService::new(EnrollmentAuthority::new(), journal)
            .with_certificate_authority(ca);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("addr");
        let tls = server_tls_config(&server_cert_pem, &server_key_pem, &ca_pem);
        let router = tonic::transport::Server::builder()
            .tls_config(tls)
            .expect("tls")
            .add_service(server(service.clone()));
        let handle = tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (
            TestServer {
                address,
                service,
                pki: TestPki {
                    ca_pem,
                    server_cert_pem,
                    server_key_pem,
                    client_cert_pem: client_cert_pem.clone(),
                    client_key_pem: client_key_pem.clone(),
                },
                handle,
            },
            client_cert_pem,
            client_key_pem,
            client_serial,
        )
    }

    #[tokio::test]
    async fn ca_verifier_accepts_a_known_client_certificate() {
        let (server, _, _, _) = start_ca_server("known", false, "agent-1").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");
        let (_client, _sender, _stream, hello) = connect(&server, issued.expose_secret()).await;
        assert!(hello.denial_code.is_empty());
    }

    #[tokio::test]
    async fn ca_verifier_rejects_a_revoked_client_certificate() {
        let (server, client_cert_pem, client_key_pem, _) =
            start_ca_server("revoked", true, "agent-1").await;
        let tls = client_tls_config(
            &server.pki.ca_pem,
            &client_cert_pem,
            &client_key_pem,
            "localhost",
        );
        let channel = Channel::from_shared(format!("https://localhost:{}", server.address.port()))
            .expect("endpoint")
            .tls_config(tls)
            .expect("client tls")
            .connect()
            .await
            .expect("connect");
        let mut client = client(channel);
        let (sender, receiver) = mpsc::channel(4);
        sender
            .send(hello(
                "enr_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ))
            .await
            .expect("hello queued");
        let error = client
            .open(ReceiverStream::new(receiver))
            .await
            .expect_err("revoked certificate");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert!(error.message().contains("pki_certificate_revoked"));
    }

    #[tokio::test]
    async fn revocation_during_an_open_session_rejects_new_connections_not_completed_work() {
        let (server, client_cert_pem, client_key_pem, serial) =
            start_ca_server("revoke-during", false, "agent-1").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");
        let (_client, sender, mut stream, server_hello) =
            connect(&server, issued.expose_secret()).await;

        let outcome = server
            .service
            .assign(&server_hello.session_id, assignment("job-1"), now_unix_ms())
            .await
            .expect("assign");
        assert!(outcome.should_dispatch());
        match stream.message().await.expect("assignment") {
            Some(ServerMessage {
                body: Some(server_message::Body::Assignment(assignment)),
                ..
            }) => assert_eq!(assignment.job_id, "job-1"),
            other => panic!("expected assignment, got {other:?}"),
        }
        server
            .service
            .mark_running(&server_hello.session_id, "job-1", now_unix_ms())
            .expect("running");

        // Revoke the client certificate while the accepted job is in flight.
        server
            .service
            .revoke_certificate(
                &serial,
                RevocationReasonCode::KeyCompromise,
                now_unix_ms() + 1,
            )
            .expect("revoke");

        // The already-open stream still delivers and records the result. A
        // completed side effect is never rewritten by later revocation.
        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::Result(JobResult {
                    job_id: "job-1".to_owned(),
                    status: ResultStatus::Ok as i32,
                    observed_at_unix_ms: now_unix_ms(),
                    duration_ms: 3,
                    payload_json: br#"{"uptime_seconds":1}"#.to_vec(),
                    truncated: false,
                    error_code: String::new(),
                })),
            })
            .await
            .expect("result");
        match stream.message().await.expect("result ack") {
            Some(ServerMessage {
                body: Some(server_message::Body::ResultAck(ack)),
                ..
            }) => assert!(ack.accepted),
            other => panic!("expected result ack, got {other:?}"),
        }
        assert_eq!(
            server.service.job_state("job-1").expect("state"),
            Some(JobState::Succeeded)
        );

        // A fresh connection with the revoked certificate is denied before it
        // can open a session.
        let tls = client_tls_config(
            &server.pki.ca_pem,
            &client_cert_pem,
            &client_key_pem,
            "localhost",
        );
        let channel = Channel::from_shared(format!("https://localhost:{}", server.address.port()))
            .expect("endpoint")
            .tls_config(tls)
            .expect("client tls")
            .connect()
            .await
            .expect("connect");
        let mut client = client(channel);
        let (sender, receiver) = mpsc::channel(4);
        sender
            .send(hello(
                "enr_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            ))
            .await
            .expect("hello queued");
        let error = client
            .open(ReceiverStream::new(receiver))
            .await
            .expect_err("revoked certificate");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert!(error.message().contains("pki_certificate_revoked"));
    }

    #[tokio::test]
    async fn ca_verifier_rejects_a_certificate_bound_to_another_agent() {
        let (server, client_cert_pem, client_key_pem, _) =
            start_ca_server("wrong-agent", false, "agent-2").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");
        let tls = client_tls_config(
            &server.pki.ca_pem,
            &client_cert_pem,
            &client_key_pem,
            "localhost",
        );
        let channel = Channel::from_shared(format!("https://localhost:{}", server.address.port()))
            .expect("endpoint")
            .tls_config(tls)
            .expect("client tls")
            .connect()
            .await
            .expect("connect");
        let mut client = client(channel);
        let (sender, receiver) = mpsc::channel(4);
        sender
            .send(hello(issued.expose_secret()))
            .await
            .expect("hello queued");
        let mut stream = client
            .open(ReceiverStream::new(receiver))
            .await
            .expect("open")
            .into_inner();
        let response = stream.message().await.expect("denial").expect("message");
        let denial = match response.body {
            Some(server_message::Body::Hello(hello)) => hello,
            other => panic!("expected denial hello, got {other:?}"),
        };
        assert_eq!(denial.denial_code, "certificate_binding_mismatch");
        assert_eq!(server.service.connected_sessions().expect("sessions"), 0);
    }

    fn service_inventory(now: u64) -> agent_contracts::ServiceInventoryReport {
        agent_contracts::ServiceInventoryReport {
            generated_at_unix_ms: now,
            truncated: false,
            instances: vec![agent_contracts::ServiceInstanceReport {
                service_id: "unit:worker".to_owned(),
                instance_id: "inst-1".to_owned(),
                pid: 1234,
                name: "worker".to_owned(),
                executable: "/usr/bin/worker".to_owned(),
                cgroup: "/system.slice/worker.service".to_owned(),
                uid: 1000,
                state: "sleeping".to_owned(),
                threads: 4,
                rss_kib: 2048,
                fd_count: 7,
                uptime_ms: 60_000,
                cpu_percent: Some(2.5),
                vsz_kib: 4096,
                io_read_bytes: 10,
                io_write_bytes: 20,
                listening_ports: vec![8080],
                pressure: None,
                container_id: String::new(),
            }],
            systemd_units: vec![agent_contracts::SystemdUnitReport {
                unit: "worker.service".to_owned(),
                description: "Worker".to_owned(),
                state: "active".to_owned(),
                instances: 1,
            }],
            containers: Vec::new(),
            registered_services: Vec::new(),
        }
    }

    #[tokio::test]
    async fn a_durable_session_records_a_bounded_service_inventory() {
        let (server, _path) = start_durable_server("service-inventory").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");
        let (_client, sender, _stream, hello) = connect(&server, issued.expose_secret()).await;
        assert!(hello.denial_code.is_empty());
        let now = now_unix_ms();
        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::ServiceInventory(service_inventory(
                    now,
                ))),
            })
            .await
            .expect("send inventory");

        let mut services = Vec::new();
        for _ in 0..200 {
            services = server.service.services("tenant-a").expect("services");
            if !services.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(services.len(), 1);
        let service = &services[0];
        assert_eq!(service.service_id, "unit:worker");
        assert_eq!(service.host_id, "host-1");
        assert_eq!(service.agent_id, "agent-1");
        assert_eq!(service.instances.len(), 1);
        assert_eq!(service.instances[0].cpu_percent, Some(2.5));
        assert_eq!(service.total_rss_kib(), 2048);
        assert_eq!(service.total_fds(), 7);
        // Status queries are tenant-scoped.
        assert!(
            server
                .service
                .services("tenant-b")
                .expect("services")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn memory_mode_refuses_service_inventory() {
        let server = start_server("service-inventory-memory").await;
        let issued = server
            .service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("issue");
        let (_client, sender, mut stream, _hello) = connect(&server, issued.expose_secret()).await;
        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::ServiceInventory(service_inventory(
                    now_unix_ms(),
                ))),
            })
            .await
            .expect("send inventory");
        let response = stream.message().await.expect("response").expect("message");
        match response.body {
            Some(server_message::Body::Error(error)) => {
                assert_eq!(error.code, "service_inventory_requires_durable_store");
            }
            other => panic!("expected server error, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod kafka_publisher_tests {
    use super::*;
    use agent_enrollment::MIN_TTL_MS;
    use agent_kafka::{MetricPublisher, PublishError};
    use async_trait::async_trait;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    use super::tests::{TestPki, hello};

    #[derive(Default)]
    struct RecordingPublisher {
        records: Mutex<Vec<(String, String, Vec<u8>)>>,
    }

    #[async_trait]
    impl MetricPublisher for RecordingPublisher {
        async fn publish(
            &self,
            topic: &str,
            key: &str,
            payload: &[u8],
        ) -> Result<(), PublishError> {
            self.records.lock().expect("lock").push((
                topic.to_owned(),
                key.to_owned(),
                payload.to_vec(),
            ));
            Ok(())
        }
    }

    #[tokio::test]
    async fn received_metrics_are_projected_to_the_metrics_topic() {
        let directory = std::env::temp_dir().join(format!(
            "agent-transport-metrics-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let mut store = ControlStore::open(directory.join("control.jsonl")).expect("store");
        store
            .register_host("tenant-a", "host-1", "prod", now_unix_ms())
            .expect("host");
        store
            .register_agent(
                "tenant-a",
                "host-1",
                "agent-1",
                "a".repeat(64),
                now_unix_ms(),
            )
            .expect("agent");
        let journal = Journal::open(directory.join("journal.jsonl")).expect("journal");
        let recording = Arc::new(RecordingPublisher::default());
        let service = TransportService::with_control_store(store, journal)
            .with_metric_publisher(recording.clone());

        let issued = service
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                std::collections::BTreeSet::from(["host.uptime.inspect".to_owned()]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("enrollment");
        let token = issued.expose_secret().to_owned();

        let pki = TestPki::generate();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("addr");
        let tls = server_tls_config(&pki.server_cert_pem, &pki.server_key_pem, &pki.ca_pem);
        let router = tonic::transport::Server::builder()
            .tls_config(tls)
            .expect("tls")
            .add_service(server(service));
        let handle = tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });

        let tls = client_tls_config(
            &pki.ca_pem,
            &pki.client_cert_pem,
            &pki.client_key_pem,
            "localhost",
        );
        let channel = Channel::from_shared(format!("https://localhost:{}", address.port()))
            .expect("endpoint")
            .tls_config(tls)
            .expect("client tls")
            .connect()
            .await
            .expect("connect");
        let mut client = client(channel);
        let (sender, receiver) = mpsc::channel(8);
        sender.send(hello(&token)).await.expect("hello");
        let mut stream = client
            .open(ReceiverStream::new(receiver))
            .await
            .expect("open")
            .into_inner();
        let _server_hello = stream
            .message()
            .await
            .expect("server hello")
            .expect("frame");

        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::ServiceMetrics(
                    agent_contracts::v1::ServiceMetricsReport {
                        samples: vec![agent_contracts::v1::ServiceMetricSample {
                            service_id: "unit:worker".to_owned(),
                            instance_id: "worker-1".to_owned(),
                            pid: 42,
                            sampled_at_unix_ms: now_unix_ms(),
                            cpu_percent: Some(12.5),
                            rss_kib: Some(8192),
                            threads: None,
                            fd_count: None,
                            uptime_ms: None,
                            vsz_kib: None,
                            io_read_bytes: None,
                            io_write_bytes: None,
                            pressure: None,
                        }],
                    },
                )),
            })
            .await
            .expect("metrics report");

        tokio::time::sleep(Duration::from_millis(100)).await;
        let records = recording.records.lock().expect("lock").clone();
        handle.abort();
        let _ = std::fs::remove_dir_all(&directory);

        assert_eq!(
            records.len(),
            2,
            "expected cpu and rss samples: {records:?}"
        );
        assert!(
            records
                .iter()
                .all(|(topic, _, _)| topic == agent_kafka::SERVICES_METRICS_TOPIC)
        );
        assert!(
            records
                .iter()
                .all(|(_, key, _)| key.starts_with("tenant-a|host-1|unit:worker|worker-1|"))
        );
    }
}
