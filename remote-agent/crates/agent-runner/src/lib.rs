//! Agent-side runner: connect, receive assignments, verify and execute them,
//! and report bounded results.
//!
//! The runner is the loop that consumes transport assignments through the
//! local grant gate. It never approves an operation, never widens the local
//! allowlist, and never retries an uncertain assignment. It stops after a
//! caller-supplied number of accepted results so a test or supervisor can
//! bound the run.

use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent_authorization::{Approval, AuthorizationRequest, ExecutionGrant, GrantVerifier};
use agent_contracts::v1::agent_message;
use agent_contracts::v1::agent_transport_client::AgentTransportClient;
use agent_contracts::v1::server_message;
use agent_contracts::{AgentMessage, JobResult, PROTOCOL_VERSION, ResultStatus, ServerMessage};
use agent_core::AgentRuntime;
use agent_gate::{AuthorizedExecutor, GateError, PrivilegedForwarder, SessionBinding};
use agent_helper::{HELPER_SCHEMA_VERSION, HelperRequest, HelperStatus, call_helper};
use agent_protocol::{OperationResult, OperationStatus};
use agent_services::{
    DiscoveryConfig, HealthCheckConfig, HealthStatus, MonitorOptions, ServiceError, ServiceMonitor,
};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

pub const MAX_RESULT_PAYLOAD_BYTES: usize = 64 * 1024;
pub const SESSION_CHANNEL_CAPACITY: usize = 8;
pub const MIN_SERVICE_REPORT_INTERVAL_MS: u64 = 1_000;
pub const MAX_SERVICE_REPORT_INTERVAL_MS: u64 = 10 * 60 * 1_000;
/// Bound on one helper round trip. The helper's own restart timeout is
/// validated separately; this also covers socket connect and response read.
pub const HELPER_CALL_TIMEOUT_MS: u64 = 35_000;

/// Forwards the verified `service.restart` assignment to the privileged helper
/// over its Unix socket. The helper re-verifies the grant and enforces its own
/// exact unit allowlist; the unprivileged agent never executes the operation.
struct UnixHelperForwarder {
    socket: PathBuf,
    timeout: Duration,
}

impl UnixHelperForwarder {
    fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
            timeout: Duration::from_millis(HELPER_CALL_TIMEOUT_MS),
        }
    }
}

impl PrivilegedForwarder for UnixHelperForwarder {
    fn forward(
        &mut self,
        request_id: &str,
        authorization: &AuthorizationRequest,
        grant: &ExecutionGrant,
        approval: Option<&Approval>,
        arguments: &Value,
        now_ms: u64,
    ) -> Result<OperationResult, String> {
        let request = HelperRequest {
            schema_version: HELPER_SCHEMA_VERSION,
            request_id: request_id.to_owned(),
            authorization: authorization.clone(),
            grant: grant.clone(),
            approval: approval.cloned(),
            arguments: arguments.clone(),
            requested_at_unix_ms: now_ms,
        };
        let response = call_helper(&self.socket, &request, self.timeout)
            .map_err(|error| error.code().to_owned())?;
        match response.status {
            HelperStatus::Completed => response
                .result
                .ok_or_else(|| "helper_response_invalid".to_owned()),
            HelperStatus::Denied | HelperStatus::Error => Err(response
                .error_code
                .unwrap_or_else(|| "helper_denied".to_owned())),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RunnerError {
    #[error("transport failed: {0}")]
    Transport(String),
    #[error("server denied the session: {0}")]
    Denied(String),
    #[error("server closed the stream before {0} result(s) were accepted")]
    Incomplete(usize),
    #[error(transparent)]
    Gate(#[from] GateError),
    #[error("result was rejected: {0}")]
    ResultRejected(String),
    #[error("assignment result could not be serialized")]
    Serialization,
}

/// What the runner needs to establish a session. The token is a secret and is
/// redacted from `Debug`.
pub struct RunnerConfig {
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub requested_capabilities: Vec<String>,
    enrollment_token: String,
    pub nonce: String,
}

impl std::fmt::Debug for RunnerConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RunnerConfig")
            .field("tenant_id", &self.tenant_id)
            .field("host_id", &self.host_id)
            .field("environment", &self.environment)
            .field("agent_id", &self.agent_id)
            .field("requested_capabilities", &self.requested_capabilities)
            .field("enrollment_token", &"<redacted>")
            .field("nonce", &self.nonce)
            .finish()
    }
}

impl RunnerConfig {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        tenant_id: impl Into<String>,
        host_id: impl Into<String>,
        environment: impl Into<String>,
        agent_id: impl Into<String>,
        requested_capabilities: Vec<String>,
        enrollment_token: impl Into<String>,
        nonce: impl Into<String>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            host_id: host_id.into(),
            environment: environment.into(),
            agent_id: agent_id.into(),
            requested_capabilities,
            enrollment_token: enrollment_token.into(),
            nonce: nonce.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerSummary {
    pub session_id: String,
    pub assignments_executed: usize,
    pub results_accepted: usize,
    pub heartbeats_acknowledged: u64,
    pub services_reported: usize,
    pub service_report_error: Option<String>,
}

/// Deterministic frame-level faults for the in-process fleet harness.
///
/// Production code never enables these. They only change which protocol frames
/// the runner observes or sends; they do not widen authority or alter the
/// journal/verification semantics. Faults are matched by frame kind rather than
/// by index so a heartbeat cadence cannot make a test flaky.
#[derive(Debug, Clone, Default)]
pub struct FrameFaults {
    /// Drop the next N inbound assignment frames (server -> agent).
    pub drop_assignments: usize,
    /// Deliver each inbound assignment frame twice.
    pub duplicate_assignments: bool,
    /// Delay inbound assignment frames before processing them.
    pub delay_assignments: Option<Duration>,
    /// Deliver a heartbeat acknowledgement before the next assignment.
    pub swap_heartbeat_before_assignment: bool,
    /// Drop the next N outbound result frames (agent -> server).
    pub drop_results: usize,
    /// Deliver each outbound result frame twice.
    pub duplicate_results: bool,
    /// Drop the next N inbound result acknowledgements (server -> agent).
    pub drop_result_acks: usize,
}

impl FrameFaults {
    pub fn drop_assignments(mut self, count: usize) -> Self {
        self.drop_assignments = count;
        self
    }

    pub fn duplicate_assignments(mut self) -> Self {
        self.duplicate_assignments = true;
        self
    }

    pub fn delay_assignments(mut self, duration: Duration) -> Self {
        self.delay_assignments = Some(duration);
        self
    }

    pub fn swap_heartbeat_before_assignment(mut self) -> Self {
        self.swap_heartbeat_before_assignment = true;
        self
    }

    pub fn drop_results(mut self, count: usize) -> Self {
        self.drop_results = count;
        self
    }

    pub fn duplicate_results(mut self) -> Self {
        self.duplicate_results = true;
        self
    }

    pub fn drop_result_acks(mut self, count: usize) -> Self {
        self.drop_result_acks = count;
        self
    }
}

#[derive(Debug, Default)]
struct FrameFaultState {
    faults: FrameFaults,
    dropped_assignments: usize,
    dropped_results: usize,
    dropped_result_acks: usize,
    pending: VecDeque<ServerMessage>,
    deferred_heartbeat: Option<ServerMessage>,
}

impl FrameFaultState {
    fn new(faults: FrameFaults) -> Self {
        Self {
            faults,
            ..Self::default()
        }
    }

    /// Read one server frame, applying inbound faults.
    async fn recv(
        &mut self,
        stream: &mut tonic::Streaming<ServerMessage>,
    ) -> Result<Option<ServerMessage>, tonic::Status> {
        if let Some(frame) = self.pending.pop_front() {
            return Ok(Some(frame));
        }
        loop {
            let frame = match stream.message().await {
                Ok(Some(frame)) => frame,
                Ok(None) => return Ok(None),
                Err(error) => return Err(error),
            };
            match &frame.body {
                Some(server_message::Body::Assignment(_)) => {
                    if self.dropped_assignments < self.faults.drop_assignments {
                        self.dropped_assignments += 1;
                        continue;
                    }
                    if let Some(delay) = self.faults.delay_assignments {
                        tokio::time::sleep(delay).await;
                    }
                    // Reordering: a heartbeat ack that arrived first is held
                    // back, so the assignment is observed before it.
                    if let Some(heartbeat) = self.deferred_heartbeat.take() {
                        self.pending.push_back(heartbeat);
                    }
                    if self.faults.duplicate_assignments {
                        self.pending.push_back(frame.clone());
                    }
                    return Ok(Some(frame));
                }
                Some(server_message::Body::ResultAck(_)) => {
                    if self.dropped_result_acks < self.faults.drop_result_acks {
                        self.dropped_result_acks += 1;
                        continue;
                    }
                    return Ok(Some(frame));
                }
                Some(server_message::Body::HeartbeatAck(_)) => {
                    if self.faults.swap_heartbeat_before_assignment
                        && self.deferred_heartbeat.is_none()
                    {
                        self.deferred_heartbeat = Some(frame);
                        continue;
                    }
                    return Ok(Some(frame));
                }
                _ => return Ok(Some(frame)),
            }
        }
    }

    /// Apply outbound faults to one agent frame. Returns the frames to send.
    fn send(&mut self, frame: AgentMessage) -> Vec<AgentMessage> {
        if matches!(frame.body, Some(agent_message::Body::Result(_))) {
            if self.dropped_results < self.faults.drop_results {
                self.dropped_results += 1;
                return Vec::new();
            }
            let mut frames = vec![frame.clone()];
            if self.faults.duplicate_results {
                frames.push(frame);
            }
            return frames;
        }
        vec![frame]
    }
}

async fn recv_frame(
    stream: &mut tonic::Streaming<ServerMessage>,
    faults: Option<&mut FrameFaultState>,
) -> Result<Option<ServerMessage>, tonic::Status> {
    match faults {
        Some(faults) => faults.recv(stream).await,
        None => match stream.message().await {
            Ok(Some(frame)) => Ok(Some(frame)),
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        },
    }
}

async fn send_frame(
    sender: &mpsc::Sender<AgentMessage>,
    faults: Option<&mut FrameFaultState>,
    frame: AgentMessage,
) -> Result<(), RunnerError> {
    let frames = match faults {
        Some(faults) => faults.send(frame),
        None => vec![frame],
    };
    for frame in frames {
        sender
            .send(frame)
            .await
            .map_err(|_| RunnerError::Transport("frame send failed".to_owned()))?;
    }
    Ok(())
}

/// One bounded agent session.
pub struct AgentRunner {
    config: RunnerConfig,
    executor: AuthorizedExecutor,
    session_id: Option<String>,
    binding: Option<(String, String, String)>,
    service_reporting: Option<DiscoveryConfig>,
    service_health_checks: Vec<HealthCheckConfig>,
    service_log_sources: Vec<agent_services::LogSource>,
    service_report_interval: Option<Duration>,
    frame_faults: Option<FrameFaults>,
}

impl AgentRunner {
    pub fn new(config: RunnerConfig, verifier: GrantVerifier, runtime: AgentRuntime) -> Self {
        Self {
            config,
            executor: AuthorizedExecutor::new(verifier, runtime),
            session_id: None,
            binding: None,
            service_reporting: None,
            service_health_checks: Vec::new(),
            service_log_sources: Vec::new(),
            service_report_interval: None,
            frame_faults: None,
        }
    }

    /// Report a bounded service inventory once the session is established.
    /// Discovery failure never drops the session; it is recorded in the summary.
    pub fn with_service_reporting(mut self, config: DiscoveryConfig) -> Self {
        self.service_reporting = Some(config);
        self
    }

    /// Tail operator-configured log files and report new lines with the
    /// periodic service report. Sources are validated when loaded; the runner
    /// never accepts a path at runtime.
    pub fn with_service_logs(mut self, sources: Vec<agent_services::LogSource>) -> Self {
        self.service_log_sources = sources;
        self
    }

    /// Add bounded, thresholded TCP/HTTP/HTTPS/DNS health checks to the
    /// periodic service report. Checks are never executed as shell commands.
    pub fn with_service_health_checks(mut self, checks: Vec<HealthCheckConfig>) -> Self {
        self.service_health_checks = checks;
        self
    }

    /// Periodically repeat the service inventory/metrics/health report. An
    /// interval outside `[1s, 10min]` disables periodic reporting.
    pub fn with_service_report_interval(mut self, interval: Duration) -> Self {
        let millis = interval.as_millis() as u64;
        self.service_report_interval = (MIN_SERVICE_REPORT_INTERVAL_MS
            ..=MAX_SERVICE_REPORT_INTERVAL_MS)
            .contains(&millis)
            .then_some(interval);
        self
    }

    /// Route `service.restart` assignments to the privileged helper socket.
    /// Without this, the runner denies the operation locally.
    pub fn with_helper_socket(mut self, socket: impl Into<PathBuf>) -> Self {
        self.executor
            .set_forwarder(Box::new(UnixHelperForwarder::new(socket)));
        self
    }

    /// Inject deterministic frame-level faults. Test seam only; production
    /// callers leave this unset.
    pub fn with_frame_faults(mut self, faults: FrameFaults) -> Self {
        self.frame_faults = Some(faults);
        self
    }

    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    /// Run until `max_results` results are accepted by the server or the stream
    /// ends. A denial or a rejected result is an error, never a silent success.
    pub async fn run(
        mut self,
        channel: Channel,
        max_results: usize,
    ) -> Result<RunnerSummary, RunnerError> {
        let mut client = agent_transport_client(channel);
        let (sender, receiver) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
        let mut faults = self.frame_faults.take().map(FrameFaultState::new);
        send_frame(
            &sender,
            faults.as_mut(),
            AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::Hello(
                    agent_contracts::v1::AgentHello {
                        agent_id: self.config.agent_id.clone(),
                        tenant_id: self.config.tenant_id.clone(),
                        host_id: self.config.host_id.clone(),
                        environment: self.config.environment.clone(),
                        enrollment_token: self.config.enrollment_token.clone(),
                        requested_capabilities: self.config.requested_capabilities.clone(),
                        nonce: self.config.nonce.clone(),
                        sent_at_unix_ms: now_unix_ms(),
                    },
                )),
            },
        )
        .await?;

        let mut stream = client
            .open(ReceiverStream::new(receiver))
            .await
            .map_err(|error| RunnerError::Transport(error.to_string()))?
            .into_inner();

        let hello = match recv_frame(&mut stream, faults.as_mut()).await {
            Ok(Some(agent_contracts::ServerMessage {
                body: Some(server_message::Body::Hello(hello)),
                ..
            })) => hello,
            Ok(_) => return Err(RunnerError::Transport("server hello missing".to_owned())),
            Err(error) => return Err(RunnerError::Transport(error.to_string())),
        };
        if !hello.denial_code.is_empty() {
            return Err(RunnerError::Denied(hello.denial_code));
        }
        self.session_id = Some(hello.session_id.clone());
        self.binding = Some((
            hello.tenant_id.clone(),
            hello.host_id.clone(),
            hello.environment.clone(),
        ));

        // The server sends the heartbeat cadence in ServerHello. Send
        // heartbeats from a bounded background task until the stream ends.
        let heartbeat_task = if hello.heartbeat_interval_ms > 0 {
            let sender = sender.clone();
            let session_id = hello.session_id.clone();
            let interval = std::time::Duration::from_millis(hello.heartbeat_interval_ms);
            Some(tokio::spawn(async move {
                let mut sequence = 0u64;
                loop {
                    tokio::time::sleep(interval).await;
                    sequence += 1;
                    let message = AgentMessage {
                        protocol_version: PROTOCOL_VERSION,
                        body: Some(agent_message::Body::Heartbeat(
                            agent_contracts::v1::Heartbeat {
                                session_id: session_id.clone(),
                                sequence,
                                sent_at_unix_ms: now_unix_ms(),
                            },
                        )),
                    };
                    if sender.send(message).await.is_err() {
                        break;
                    }
                }
            }))
        } else {
            None
        };
        let mut services_reported = 0usize;
        let mut service_report_error: Option<String> = None;
        let mut service_reporter: Option<tokio::task::JoinHandle<()>> = None;
        if let Some(discovery) = &self.service_reporting {
            let options = MonitorOptions {
                discovery: discovery.clone(),
                health_checks: self.service_health_checks.clone(),
                log_sources: self.service_log_sources.clone(),
                ..MonitorOptions::default()
            };
            match ServiceMonitor::new(options) {
                Ok(monitor) => {
                    let monitor = Arc::new(Mutex::new(monitor));
                    match tick_monitor(&monitor).await {
                        Ok(tick) => match send_tick(&sender, &tick).await {
                            Ok(count) => services_reported = count,
                            Err(error) => service_report_error = Some(error.to_owned()),
                        },
                        Err(error) => service_report_error = Some(error.to_owned()),
                    }
                    if let Some(interval) = self.service_report_interval {
                        service_reporter = Some(tokio::spawn(service_report_loop(
                            sender.clone(),
                            monitor,
                            interval,
                        )));
                    }
                }
                Err(error) => service_report_error = Some(error.code().to_owned()),
            }
        }

        let mut heartbeats_acknowledged = 0u64;
        let mut assignments_executed = 0usize;
        let mut results_accepted = 0usize;
        // A duplicated frame must not re-execute the same job. The transport's
        // journal protects the server side; the runner keeps the same guard on
        // the agent side so grant nonces are not consumed twice.
        let mut seen_jobs: HashSet<String> = HashSet::new();
        while results_accepted < max_results {
            let message = match recv_frame(&mut stream, faults.as_mut()).await {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(error) => return Err(RunnerError::Transport(error.to_string())),
            };
            match message.body {
                Some(server_message::Body::Assignment(assignment)) => {
                    if !seen_jobs.insert(assignment.job_id.clone()) {
                        continue;
                    }
                    let (tenant, host, environment) = self
                        .binding
                        .clone()
                        .ok_or_else(|| RunnerError::Transport("unbound session".to_owned()))?;
                    let binding = SessionBinding {
                        tenant_id: &tenant,
                        host_id: &host,
                        environment: &environment,
                        agent_id: &self.config.agent_id,
                    };
                    // Keep the execution future pinned so a cancellation frame
                    // can be received while the operation is still running.
                    let execution =
                        self.executor
                            .execute_assignment(&binding, &assignment, now_unix_ms());
                    tokio::pin!(execution);
                    let mut cancelled = false;
                    loop {
                        tokio::select! {
                            outcome = &mut execution => {
                                let mut outcome = outcome.map_err(RunnerError::Gate)?;
                                assignments_executed += 1;
                                if cancelled {
                                    outcome.status = OperationStatus::Error;
                                    outcome.data = None;
                                }
                                let mut result = assignment_result(&assignment.job_id, &outcome);
                                if cancelled {
                                    result.status = ResultStatus::Failed as i32;
                                    result.error_code = "cancelled_by_operator".to_owned();
                                    result.payload_json.clear();
                                    result.truncated = false;
                                }
                                send_frame(
                                    &sender,
                                    faults.as_mut(),
                                    AgentMessage {
                                        protocol_version: PROTOCOL_VERSION,
                                        body: Some(agent_message::Body::Result(result)),
                                    },
                                )
                                .await?;
                                break;
                            }
                            incoming = recv_frame(&mut stream, faults.as_mut()) => {
                                let incoming = match incoming {
                                    Ok(Some(message)) => message,
                                    Ok(None) => return Err(RunnerError::Transport(
                                        "stream closed during execution".to_owned(),
                                    )),
                                    Err(error) => return Err(RunnerError::Transport(
                                        error.to_string(),
                                    )),
                                };
                                match incoming.body {
                                    Some(server_message::Body::Cancellation(request))
                                        if request.job_id == assignment.job_id =>
                                    {
                                        // Best effort: acknowledge the intent and
                                        // mark the running operation. It cannot
                                        // revoke an already signed grant.
                                        cancelled = true;
                                        send_frame(
                                            &sender,
                                            faults.as_mut(),
                                            AgentMessage {
                                                protocol_version: PROTOCOL_VERSION,
                                                body: Some(agent_message::Body::CancellationAck(
                                                    agent_contracts::v1::JobCancellationAck {
                                                        job_id: request.job_id,
                                                        accepted: true,
                                                        error_code: String::new(),
                                                    },
                                                )),
                                            },
                                        )
                                        .await?;
                                    }
                                    Some(server_message::Body::Cancellation(request)) => {
                                        send_frame(
                                            &sender,
                                            faults.as_mut(),
                                            AgentMessage {
                                                protocol_version: PROTOCOL_VERSION,
                                                body: Some(agent_message::Body::CancellationAck(
                                                    agent_contracts::v1::JobCancellationAck {
                                                        job_id: request.job_id,
                                                        accepted: false,
                                                        error_code: "unknown_job".to_owned(),
                                                    },
                                                )),
                                            },
                                        )
                                        .await?;
                                    }
                                    Some(server_message::Body::HeartbeatAck(_)) => {
                                        heartbeats_acknowledged += 1;
                                    }
                                    Some(server_message::Body::Error(error)) => {
                                        return Err(RunnerError::Transport(format!(
                                            "{}: {}",
                                            error.code, error.message
                                        )));
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                Some(server_message::Body::ResultAck(ack)) => {
                    if !ack.accepted {
                        return Err(RunnerError::ResultRejected(ack.error_code));
                    }
                    results_accepted += 1;
                }
                Some(server_message::Body::Hello(hello)) => {
                    if !hello.denial_code.is_empty() {
                        return Err(RunnerError::Denied(hello.denial_code));
                    }
                }
                Some(server_message::Body::Error(error)) => {
                    return Err(RunnerError::Transport(format!(
                        "{}: {}",
                        error.code, error.message
                    )));
                }
                Some(server_message::Body::HeartbeatAck(_)) => {
                    heartbeats_acknowledged += 1;
                }
                Some(server_message::Body::Cancellation(_)) | None => {}
            }
        }
        if let Some(task) = heartbeat_task {
            task.abort();
        }
        if let Some(task) = service_reporter {
            task.abort();
        }
        if results_accepted < max_results {
            return Err(RunnerError::Incomplete(results_accepted));
        }
        Ok(RunnerSummary {
            session_id: self.session_id.unwrap_or_default(),
            assignments_executed,
            results_accepted,
            heartbeats_acknowledged,
            services_reported,
            service_report_error,
        })
    }
}

fn agent_transport_client(channel: Channel) -> AgentTransportClient<Channel> {
    AgentTransportClient::new(channel)
        .max_decoding_message_size(agent_contracts::MAX_MESSAGE_BYTES)
        .max_encoding_message_size(agent_contracts::MAX_MESSAGE_BYTES)
}

fn assignment_result(job_id: &str, outcome: &agent_gate::AssignmentExecution) -> JobResult {
    let (status, error_code) = match outcome.status {
        OperationStatus::Ok => (ResultStatus::Ok, String::new()),
        OperationStatus::Denied => (ResultStatus::Denied, "operation_denied".to_owned()),
        OperationStatus::Timeout => (ResultStatus::Timeout, "operation_timeout".to_owned()),
        OperationStatus::InvalidArguments => (
            ResultStatus::Failed,
            "operation_invalid_arguments".to_owned(),
        ),
        OperationStatus::Unsupported => (ResultStatus::Failed, "operation_unsupported".to_owned()),
        OperationStatus::Error => (ResultStatus::Failed, "operation_failed".to_owned()),
    };
    let payload = outcome
        .data
        .as_ref()
        .and_then(|data| serde_json::to_vec(data).ok())
        .unwrap_or_default();
    let truncated = payload.len() > MAX_RESULT_PAYLOAD_BYTES;
    let payload = if truncated {
        payload[..MAX_RESULT_PAYLOAD_BYTES].to_vec()
    } else {
        payload
    };
    JobResult {
        job_id: job_id.to_owned(),
        status: status as i32,
        observed_at_unix_ms: now_unix_ms(),
        duration_ms: outcome.duration_ms,
        payload_json: payload,
        truncated,
        error_code,
    }
}

/// The result payload is a JSON document, never a raw command string.
pub fn payload_value(result: &JobResult) -> Result<Value, RunnerError> {
    if result.payload_json.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_slice(&result.payload_json).map_err(|_| RunnerError::Serialization)
}

async fn tick_monitor(
    monitor: &Arc<Mutex<ServiceMonitor>>,
) -> Result<agent_services::MonitorTick, &'static str> {
    // Discovery reads /proc, cgroup, union sockets and optional DNS/TLS. Run it
    // off the async worker so heartbeats and cancellation stay responsive.
    let monitor = monitor.clone();
    tokio::task::spawn_blocking(move || {
        let mut guard = monitor.lock().map_err(|_| "service_monitor_poisoned")?;
        guard.tick().map_err(|error: ServiceError| error.code())
    })
    .await
    .map_err(|_| "service_discovery_task_failed")?
}

async fn send_tick(
    sender: &mpsc::Sender<AgentMessage>,
    tick: &agent_services::MonitorTick,
) -> Result<usize, &'static str> {
    let inventory = &tick.inventory;
    let cpu: std::collections::BTreeMap<&str, f64> = tick
        .samples
        .iter()
        .filter_map(|sample| {
            sample
                .cpu_percent
                .map(|value| (sample.instance_id.as_str(), value))
        })
        .collect();
    let instances = inventory
        .instances
        .iter()
        .take(agent_contracts::MAX_SERVICE_REPORTS)
        .map(|instance| agent_contracts::ServiceInstanceReport {
            service_id: instance.service_id.clone(),
            instance_id: instance.instance_id.clone(),
            pid: instance.pid,
            name: instance.name.clone(),
            executable: instance.executable.clone(),
            cgroup: instance.cgroup.clone(),
            uid: instance.uid,
            state: format!("{:?}", instance.state).to_lowercase(),
            threads: instance.threads,
            rss_kib: instance.rss_kib,
            fd_count: instance.fd_count,
            uptime_ms: instance.uptime_ms,
            cpu_percent: cpu.get(instance.instance_id.as_str()).copied(),
            vsz_kib: instance.vsz_kib,
            io_read_bytes: instance.io_read_bytes,
            io_write_bytes: instance.io_write_bytes,
            listening_ports: instance
                .listening_ports
                .iter()
                .map(|port| u32::from(*port))
                .collect(),
            pressure: instance
                .pressure
                .as_ref()
                .map(|pressure| agent_contracts::ServicePressure {
                    cpu_some_avg10: pressure.cpu_some_avg10,
                    memory_some_avg10: pressure.memory_some_avg10,
                    io_some_avg10: pressure.io_some_avg10,
                }),
            container_id: instance.container_id.clone().unwrap_or_default(),
        })
        .collect();
    let report = agent_contracts::ServiceInventoryReport {
        generated_at_unix_ms: inventory.generated_at_unix_ms,
        truncated: inventory.truncated,
        instances,
        systemd_units: inventory
            .systemd_units
            .iter()
            .map(|unit| agent_contracts::SystemdUnitReport {
                unit: unit.unit.clone(),
                description: unit.description.clone(),
                state: unit.state.clone(),
                instances: unit.instances as u32,
            })
            .collect(),
        containers: inventory
            .containers
            .iter()
            .map(|container| agent_contracts::ContainerReport {
                container_id: container.container_id.clone(),
                service_id: container.service_id.clone(),
                name: container.name.clone(),
                image: container.image.clone(),
                state: container.state.clone(),
            })
            .collect(),
        registered_services: inventory
            .registered_services
            .iter()
            .map(|service| agent_contracts::RegisteredServiceReport {
                service_id: service.service_id.clone(),
                display_name: service.display_name.clone(),
                description: service.description.clone(),
            })
            .collect(),
    };
    agent_contracts::validate_service_inventory(&report)
        .map_err(|_| "invalid_service_inventory")?;
    sender
        .send(AgentMessage {
            protocol_version: PROTOCOL_VERSION,
            body: Some(agent_message::Body::ServiceInventory(report)),
        })
        .await
        .map_err(|_| "service_inventory_send_failed")?;

    let metrics = agent_contracts::ServiceMetricsReport {
        samples: tick
            .samples
            .iter()
            .take(agent_contracts::MAX_SERVICE_METRICS)
            .map(|sample| agent_contracts::ServiceMetricSample {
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
                    agent_contracts::ServicePressure {
                        cpu_some_avg10: pressure.cpu_some_avg10,
                        memory_some_avg10: pressure.memory_some_avg10,
                        io_some_avg10: pressure.io_some_avg10,
                    }
                }),
            })
            .collect(),
    };
    agent_contracts::validate_service_metrics(&metrics).map_err(|_| "invalid_service_metrics")?;
    sender
        .send(AgentMessage {
            protocol_version: PROTOCOL_VERSION,
            body: Some(agent_message::Body::ServiceMetrics(metrics)),
        })
        .await
        .map_err(|_| "service_metrics_send_failed")?;

    if !tick.health.is_empty() {
        let health = agent_contracts::ServiceHealthReport {
            checks: tick
                .health
                .iter()
                .take(agent_contracts::MAX_SERVICE_HEALTH_CHECKS)
                .map(|report| {
                    let status = match report.state.status {
                        HealthStatus::Up => "up",
                        HealthStatus::Down => "down",
                        HealthStatus::Unknown => "unknown",
                    };
                    let outcome = report.state.last_outcome.as_ref();
                    agent_contracts::ServiceHealthCheck {
                        check_id: report.config.check_id.clone(),
                        service_id: report.config.service_id.clone(),
                        status: status.to_owned(),
                        consecutive_failures: report.state.consecutive_failures,
                        consecutive_successes: report.state.consecutive_successes,
                        last_success: report
                            .state
                            .last_outcome
                            .as_ref()
                            .is_some_and(|o| o.success),
                        latency_ms: outcome.map(|outcome| outcome.latency_ms).unwrap_or(0),
                        observed_at_unix_ms: now_unix_ms(),
                        status_code: outcome
                            .and_then(|outcome| outcome.status_code)
                            .map(u32::from),
                        error_code: outcome
                            .and_then(|outcome| outcome.error_code.clone())
                            .unwrap_or_default(),
                    }
                })
                .collect(),
        };
        agent_contracts::validate_service_health(&health).map_err(|_| "invalid_service_health")?;
        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::ServiceHealth(health)),
            })
            .await
            .map_err(|_| "service_health_send_failed")?;
    }

    if !tick.logs.is_empty() {
        let logs = agent_contracts::ServiceLogsReport {
            lines: tick
                .logs
                .iter()
                .take(agent_contracts::MAX_SERVICE_LOG_LINES)
                .map(|line| agent_contracts::ServiceLogLine {
                    service_id: line.service_id.clone(),
                    source: line.source.clone(),
                    observed_at_unix_ms: line.observed_at_unix_ms,
                    line: line.line.clone(),
                })
                .collect(),
        };
        agent_contracts::validate_service_logs(&logs).map_err(|_| "invalid_service_logs")?;
        sender
            .send(AgentMessage {
                protocol_version: PROTOCOL_VERSION,
                body: Some(agent_message::Body::ServiceLogs(logs)),
            })
            .await
            .map_err(|_| "service_logs_send_failed")?;
    }

    Ok(inventory.services)
}

async fn service_report_loop(
    sender: mpsc::Sender<AgentMessage>,
    monitor: Arc<Mutex<ServiceMonitor>>,
    interval: Duration,
) {
    loop {
        let jitter = jitter_duration(interval);
        tokio::time::sleep(interval + jitter).await;
        let Ok(tick) = tick_monitor(&monitor).await else {
            break;
        };
        if send_tick(&sender, &tick).await.is_err() {
            break;
        }
    }
}

/// Add up to 10% jitter so a fleet does not report in lockstep.
fn jitter_duration(interval: Duration) -> Duration {
    let ceiling = interval.as_millis() as u64 / 10;
    if ceiling == 0 {
        return Duration::ZERO;
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.subsec_nanos() as u64)
        .unwrap_or(0);
    Duration::from_millis(nanos % ceiling)
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    use agent_authorization::{
        AuthorizationRequest, Authorizer, GrantEnvelope, GrantIssuer, PolicyEffect, PolicyRule,
        PolicySet, TrustedKey,
    };
    use agent_contracts::JobAssignment;
    use agent_control::{ControlJobState, ControlStore};
    use agent_diagnostics::{DiagnosticError, Diagnostics};
    use agent_enrollment::MIN_TTL_MS;
    use agent_helper::{HelperBackend, HelperError, HelperRequest, VerificationOutcome};
    use agent_journal::{JobState, Journal};
    use agent_policy::LocalPolicy;
    use agent_protocol::OperationId;
    use agent_transport::{TransportService, client_tls_config, server, server_tls_config};
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    };
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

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
                .push(DnType::CommonName, "runner-test-ca");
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

    struct FakeDiagnostics;

    impl Diagnostics for FakeDiagnostics {
        fn collect(&self, _operation: OperationId) -> Result<Value, DiagnosticError> {
            Ok(json!({"uptime_seconds": 42}))
        }
    }

    #[tokio::test]
    async fn an_assignment_is_verified_executed_and_reported_end_to_end() {
        let directory = std::env::temp_dir().join(format!(
            "agent-runner-test-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");

        let now = now_unix_ms();
        let mut store = ControlStore::open(directory.join("control.jsonl")).expect("store");
        store
            .register_host("tenant-a", "host-1", "prod", now)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "a".repeat(64), now)
            .expect("agent");
        let issuer = GrantIssuer::from_seed("key-1", [7u8; 32]).expect("issuer");
        let trusted = TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted");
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
                .expect("rule"),
            ],
        )
        .expect("policy");
        let authorizer = Authorizer::new(policy, issuer);
        let request = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "host.uptime.inspect",
            1,
            agent_session::canonical_empty_parameter_hash(),
            3,
        )
        .expect("request");
        let grant = authorizer
            .authorize(&request, None, now, 60_000)
            .expect("grant");
        store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-1",
                "host.uptime.inspect",
                1,
                &request.parameter_hash,
                now,
            )
            .expect("job");
        store.authorize_job(grant, None, now).expect("authorize");

        let journal = Journal::open(directory.join("journal.jsonl")).expect("journal");
        let service = TransportService::with_control_store(store, journal)
            .require_authorization(GrantVerifier::new(trusted.clone()))
            .with_session_config(agent_session::SessionConfig {
                heartbeat_interval_ms: 20,
                ..Default::default()
            })
            .expect("session config");

        let pki = TestPki::generate();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let tls = server_tls_config(&pki.server_cert_pem, &pki.server_key_pem, &pki.ca_pem);
        let router = tonic::transport::Server::builder()
            .tls_config(tls)
            .expect("tls")
            .add_service(server(service.clone()));
        tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });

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

        let client_tls = client_tls_config(
            &pki.ca_pem,
            &pki.client_cert_pem,
            &pki.client_key_pem,
            "localhost",
        );
        let channel = Channel::from_shared(format!("https://localhost:{}", address.port()))
            .expect("endpoint")
            .tls_config(client_tls)
            .expect("client tls")
            .connect()
            .await
            .expect("connect");

        let runtime = AgentRuntime::new(
            Arc::new(LocalPolicy::r0_diagnostics()),
            Arc::new(FakeDiagnostics),
            65_536,
        );
        let runner = AgentRunner::new(
            RunnerConfig::new(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                vec!["host.uptime.inspect".to_owned()],
                issued.expose_secret(),
                "runner-hello-nonce",
            ),
            GrantVerifier::new(trusted),
            runtime,
        )
        .with_service_reporting(agent_services::DiscoveryConfig::default());
        let handle = tokio::spawn(async move { runner.run(channel, 1).await });

        let mut session_id = None;
        for _ in 0..500 {
            let ids = service.connected_session_ids().expect("sessions");
            if let Some(id) = ids.first() {
                session_id = Some(id.clone());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let session_id = session_id.expect("session connected");
        // Let the agent send at least one heartbeat before the assignment.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let outcomes = service
            .dispatch_pending_authorized("tenant-a", &session_id, now_unix_ms())
            .await
            .expect("dispatch");
        assert_eq!(
            outcomes,
            vec![agent_dispatch::DispatchOutcome::Dispatched {
                job_id: "job-1".to_owned()
            }]
        );

        let summary = tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("runner finished")
            .expect("join")
            .expect("run");
        assert_eq!(summary.results_accepted, 1);
        assert_eq!(summary.assignments_executed, 1);
        assert!(
            summary.heartbeats_acknowledged >= 1,
            "expected a heartbeat ack, got {summary:?}"
        );
        assert_eq!(summary.session_id, session_id);

        // Both the agent journal and the durable control store recorded the
        // accepted result.
        assert_eq!(
            service.job_state("job-1").expect("journal"),
            Some(JobState::Succeeded)
        );
        assert_eq!(
            service
                .control_job("tenant-a", "job-1")
                .expect("control")
                .expect("job")
                .state,
            ControlJobState::Verifying
        );
        service
            .with_control_store_mut(|store| {
                store.record_verification(
                    "tenant-a",
                    "job-1",
                    ControlJobState::Succeeded,
                    "verification:end-to-end",
                    None,
                    now_unix_ms(),
                )
            })
            .expect("verification")
            .expect("job");
        assert_eq!(
            service
                .control_job("tenant-a", "job-1")
                .expect("control")
                .expect("job")
                .state,
            ControlJobState::Succeeded
        );
        assert!(summary.services_reported >= 1);
        assert!(summary.service_report_error.is_none());
        assert!(!service.services("tenant-a").expect("services").is_empty());
    }

    struct RecordingHelperBackend {
        seen: Arc<Mutex<Vec<String>>>,
    }

    impl HelperBackend for RecordingHelperBackend {
        fn execute(
            &mut self,
            request_id: &str,
            operation: OperationId,
            arguments: &Value,
            now_ms: u64,
        ) -> Result<OperationResult, HelperError> {
            let unit = arguments["unit"].as_str().unwrap_or("").to_owned();
            self.seen.lock().expect("lock").push(unit.clone());
            Ok(OperationResult {
                request_id: request_id.to_owned(),
                operation_id: operation.as_str().to_owned(),
                operation_version: operation.spec().version,
                status: OperationStatus::Ok,
                policy: agent_protocol::PolicyDecision::allow(
                    "helper-test-v1",
                    agent_protocol::RiskClass::R3,
                    "test",
                ),
                observed_at_unix_ms: now_ms,
                duration_ms: 1,
                data: Some(json!({"unit": unit, "restarted": true})),
                truncated: false,
                error: None,
            })
        }

        fn verify(
            &mut self,
            _request: &HelperRequest,
            _result: &OperationResult,
        ) -> VerificationOutcome {
            VerificationOutcome::Verified
        }
    }

    #[tokio::test]
    async fn service_restart_is_forwarded_over_a_real_helper_socket() {
        let directory = std::env::temp_dir().join(format!(
            "agent-runner-helper-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let socket = directory.join("helper.sock");
        let now = now_unix_ms();

        let issuer = GrantIssuer::from_seed("key-1", [5u8; 32]).expect("issuer");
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
        let parameter_hash =
            agent_gate::canonical_parameter_hash(&json!({"unit": "worker.service"}))
                .expect("parameter hash");
        let request = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-restart",
            "service.restart",
            1,
            parameter_hash,
            1,
        )
        .expect("request");
        let grant = authorizer
            .authorize(&request, None, now, 60_000)
            .expect("grant");
        let envelope = GrantEnvelope::new(grant, None).expect("envelope");
        let assignment = JobAssignment {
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
        };

        let seen = Arc::new(Mutex::new(Vec::new()));
        // SAFETY: getuid is always safe and has no preconditions.
        let uid = unsafe { libc::getuid() };
        let mut server =
            agent_helper::HelperServer::bind(&socket, uid, GrantVerifier::new(trusted.clone()))
                .expect("helper");
        let thread_seen = seen.clone();
        let helper_thread = std::thread::spawn(move || {
            let mut backend = RecordingHelperBackend { seen: thread_seen };
            server
                .accept_and_serve(&mut backend, now_unix_ms())
                .expect("serve")
        });

        let runtime = AgentRuntime::new(
            Arc::new(LocalPolicy::r0_diagnostics()),
            Arc::new(FakeDiagnostics),
            65_536,
        );
        let mut executor = AuthorizedExecutor::new(GrantVerifier::new(trusted), runtime)
            .with_forwarder(Box::new(UnixHelperForwarder::new(&socket)));
        let binding = SessionBinding {
            tenant_id: "tenant-a",
            host_id: "host-1",
            environment: "prod",
            agent_id: "agent-1",
        };
        let outcome = executor
            .execute_assignment(&binding, &assignment, now_unix_ms())
            .await
            .expect("outcome");
        assert_eq!(outcome.status, OperationStatus::Ok);
        assert_eq!(outcome.data.expect("data")["unit"], "worker.service");

        let audit = helper_thread.join().expect("join");
        assert_eq!(audit.status, agent_helper::HelperStatus::Completed);
        assert_eq!(audit.verification, VerificationOutcome::Verified);
        assert_eq!(
            seen.lock().expect("lock").as_slice(),
            ["worker.service".to_owned()]
        );
        let _ = std::fs::remove_dir_all(&directory);
    }
}
