//! Agent-side runner: connect, receive assignments, verify and execute them,
//! and report bounded results.
//!
//! The runner is the loop that consumes transport assignments through the
//! local grant gate. It never approves an operation, never widens the local
//! allowlist, and never retries an uncertain assignment. It stops after a
//! caller-supplied number of accepted results so a test or supervisor can
//! bound the run.

use std::time::{SystemTime, UNIX_EPOCH};

use agent_authorization::GrantVerifier;
use agent_contracts::v1::agent_message;
use agent_contracts::v1::agent_transport_client::AgentTransportClient;
use agent_contracts::v1::server_message;
use agent_contracts::{AgentMessage, JobResult, PROTOCOL_VERSION, ResultStatus};
use agent_core::AgentRuntime;
use agent_gate::{AuthorizedExecutor, GateError, SessionBinding};
use agent_protocol::OperationStatus;
use agent_services::{DiscoveryConfig, MonitorConfig, ProcessSampler, ServiceError, discover};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

pub const MAX_RESULT_PAYLOAD_BYTES: usize = 64 * 1024;
pub const SESSION_CHANNEL_CAPACITY: usize = 8;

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

/// One bounded agent session.
pub struct AgentRunner {
    config: RunnerConfig,
    executor: AuthorizedExecutor,
    session_id: Option<String>,
    binding: Option<(String, String, String)>,
    service_reporting: Option<DiscoveryConfig>,
}

impl AgentRunner {
    pub fn new(config: RunnerConfig, verifier: GrantVerifier, runtime: AgentRuntime) -> Self {
        Self {
            config,
            executor: AuthorizedExecutor::new(verifier, runtime),
            session_id: None,
            binding: None,
            service_reporting: None,
        }
    }

    /// Report a bounded service inventory once the session is established.
    /// Discovery failure never drops the session; it is recorded in the summary.
    pub fn with_service_reporting(mut self, config: DiscoveryConfig) -> Self {
        self.service_reporting = Some(config);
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
        sender
            .send(AgentMessage {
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
            })
            .await
            .map_err(|_| RunnerError::Transport("hello send failed".to_owned()))?;

        let mut stream = client
            .open(ReceiverStream::new(receiver))
            .await
            .map_err(|error| RunnerError::Transport(error.to_string()))?
            .into_inner();

        let hello = match stream.message().await {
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
        if let Some(discovery) = &self.service_reporting {
            match report_services(&sender, discovery).await {
                Ok(count) => services_reported = count,
                Err(error) => service_report_error = Some(error.to_owned()),
            }
        }

        let mut heartbeats_acknowledged = 0u64;
        let mut assignments_executed = 0usize;
        let mut results_accepted = 0usize;
        while results_accepted < max_results {
            let message = match stream.message().await {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(error) => return Err(RunnerError::Transport(error.to_string())),
            };
            match message.body {
                Some(server_message::Body::Assignment(assignment)) => {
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
                    let outcome = self
                        .executor
                        .execute_assignment(&binding, &assignment, now_unix_ms())
                        .await
                        .map_err(RunnerError::Gate)?;
                    assignments_executed += 1;
                    let result = assignment_result(&assignment.job_id, &outcome);
                    sender
                        .send(AgentMessage {
                            protocol_version: PROTOCOL_VERSION,
                            body: Some(agent_message::Body::Result(result)),
                        })
                        .await
                        .map_err(|_| RunnerError::Transport("result send failed".to_owned()))?;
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

async fn report_services(
    sender: &mpsc::Sender<AgentMessage>,
    config: &DiscoveryConfig,
) -> Result<usize, &'static str> {
    let inventory = discover(config).map_err(|error: ServiceError| error.code())?;
    let mut sampler = ProcessSampler::new(MonitorConfig::default());
    let samples = sampler.sample(&inventory);
    let cpu: std::collections::BTreeMap<&str, f64> = samples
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
        })
        .collect();
    let report = agent_contracts::ServiceInventoryReport {
        generated_at_unix_ms: inventory.generated_at_unix_ms,
        truncated: inventory.truncated,
        instances,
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
    Ok(inventory.services)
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
        AuthorizationRequest, Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet,
        TrustedKey,
    };
    use agent_control::{ControlJobState, ControlStore};
    use agent_diagnostics::{DiagnosticError, Diagnostics};
    use agent_enrollment::MIN_TTL_MS;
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
            ControlJobState::Succeeded
        );
        assert!(summary.services_reported >= 1);
        assert!(summary.service_report_error.is_none());
        assert!(!service.services("tenant-a").expect("services").is_empty());
    }
}
