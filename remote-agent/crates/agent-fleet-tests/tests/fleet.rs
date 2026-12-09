//! In-process fleet and fault-injection harness.
//!
//! Each agent is a real `AgentRunner` task with its own identity, enrollment,
//! nonce, runtime, and client channel. The control plane, transport, and
//! durable store are shared. No external service or privilege is used.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use agent_authorization::{
    AuthorizationRequest, Authorizer, GrantIssuer, GrantVerifier, PolicyEffect, PolicyRule,
    PolicySet, TrustedKey,
};
use agent_control::{ControlJobState, ControlStore, ReconciliationResolution};
use agent_core::AgentRuntime;
use agent_diagnostics::{DiagnosticError, Diagnostics};
use agent_dispatch::DispatchOutcome;
use agent_enrollment::MIN_TTL_MS;
use agent_journal::Journal;
use agent_policy::LocalPolicy;
use agent_protocol::OperationId;
use agent_runner::{AgentRunner, FrameFaults, RunnerConfig, RunnerError, RunnerSummary};
use agent_transport::{
    TransportService, client_tls_config, now_unix_ms, server, server_tls_config,
};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Channel;

const TENANT: &str = "tenant-a";
const HOST: &str = "host-1";
const ENVIRONMENT: &str = "prod";
const OPERATION: &str = "host.uptime.inspect";
static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TestPki {
    ca_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
    clients: Vec<(String, String)>,
}

impl TestPki {
    fn generate(agents: usize) -> Self {
        let ca_key = KeyPair::generate().expect("ca key");
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "fleet-test-ca");
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let ca_cert = ca_params.self_signed(&ca_key).expect("ca cert");
        let ca_issuer = Issuer::new(ca_params, ca_key);

        let server_key = KeyPair::generate().expect("server key");
        let server_params =
            CertificateParams::new(vec!["localhost".to_owned()]).expect("server params");
        let server_cert = server_params
            .signed_by(&server_key, &ca_issuer)
            .expect("server cert");

        let mut clients = Vec::with_capacity(agents);
        for index in 1..=agents {
            let key = KeyPair::generate().expect("client key");
            let params =
                CertificateParams::new(vec![format!("agent-{index}")]).expect("client params");
            let cert = params.signed_by(&key, &ca_issuer).expect("client cert");
            clients.push((cert.pem(), key.serialize_pem()));
        }
        Self {
            ca_pem: ca_cert.pem(),
            server_cert_pem: server_cert.pem(),
            server_key_pem: server_key.serialize_pem(),
            clients,
        }
    }
}

struct Fleet {
    service: TransportService,
    pki: TestPki,
    address: SocketAddr,
    server: JoinHandle<()>,
    trusted: TrustedKey,
    authorizer: Authorizer,
    enrollments: Vec<String>,
    directory: PathBuf,
    now: u64,
}

impl Drop for Fleet {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn agent_id(index: usize) -> String {
    format!("agent-{index}")
}

fn job_id(index: usize) -> String {
    format!("job-{index}")
}

async fn fleet(agents: usize) -> Fleet {
    let directory = std::env::temp_dir().join(format!(
        "agent-fleet-test-{}-{}-{}",
        std::process::id(),
        now_unix_ms(),
        NEXT_DIR.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&directory).expect("temp dir");
    let now = now_unix_ms();
    let mut store = ControlStore::open(directory.join("control.jsonl")).expect("store");
    store
        .register_host(TENANT, HOST, ENVIRONMENT, now)
        .expect("host");
    for index in 1..=agents {
        store
            .register_agent(TENANT, HOST, agent_id(index), format!("{index:064x}"), now)
            .expect("agent");
    }

    let issuer = GrantIssuer::from_seed("key-1", [7u8; 32]).expect("issuer");
    let trusted = TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted");
    let policy = PolicySet::new(
        7,
        vec![
            PolicyRule::new(TENANT, ENVIRONMENT, OPERATION, 1, PolicyEffect::Allow).expect("rule"),
        ],
    )
    .expect("policy");
    let authorizer = Authorizer::new(policy, issuer);

    let journal = Journal::open(directory.join("journal.jsonl")).expect("journal");
    let service = TransportService::with_control_store(store, journal)
        .require_authorization(GrantVerifier::new(trusted.clone()))
        .with_session_config(agent_session::SessionConfig {
            heartbeat_interval_ms: 20,
            ..Default::default()
        })
        .expect("session config");

    let pki = TestPki::generate(agents);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let tls = server_tls_config(&pki.server_cert_pem, &pki.server_key_pem, &pki.ca_pem);
    let router = tonic::transport::Server::builder()
        .tls_config(tls)
        .expect("tls")
        .add_service(server(service.clone()));
    let server = tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let mut enrollments = Vec::with_capacity(agents);
    for index in 1..=agents {
        let issued = service
            .issue_enrollment(
                TENANT,
                HOST,
                ENVIRONMENT,
                agent_id(index),
                BTreeSet::from([OPERATION.to_owned()]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("enrollment");
        enrollments.push(issued.expose_secret().to_owned());
    }

    Fleet {
        service,
        pki,
        address,
        server,
        trusted,
        authorizer,
        enrollments,
        directory,
        now,
    }
}

struct FakeDiagnostics;

impl Diagnostics for FakeDiagnostics {
    fn collect(&self, _operation: OperationId) -> Result<Value, DiagnosticError> {
        Ok(json!({"uptime_seconds": 42}))
    }
}

/// Slow enough that an abort lands while the operation is in flight.
struct SlowDiagnostics;

impl Diagnostics for SlowDiagnostics {
    fn collect(&self, operation: OperationId) -> Result<Value, DiagnosticError> {
        std::thread::sleep(Duration::from_millis(400));
        FakeDiagnostics.collect(operation)
    }
}

impl Fleet {
    fn spawn_agent(
        &self,
        index: usize,
        token: String,
        diagnostics: Arc<dyn Diagnostics>,
    ) -> JoinHandle<Result<RunnerSummary, RunnerError>> {
        let ca = self.pki.ca_pem.clone();
        let (cert, key) = self.pki.clients[index - 1].clone();
        let endpoint = format!("https://localhost:{}", self.address.port());
        let trusted = self.trusted.clone();
        let id = agent_id(index);
        tokio::spawn(async move {
            let channel = Channel::from_shared(endpoint)
                .expect("endpoint")
                .tls_config(client_tls_config(&ca, &cert, &key, "localhost"))
                .expect("client tls")
                .connect()
                .await
                .expect("connect");
            let runtime =
                AgentRuntime::new(Arc::new(LocalPolicy::r0_diagnostics()), diagnostics, 65_536);
            let runner = AgentRunner::new(
                RunnerConfig::new(
                    TENANT,
                    HOST,
                    ENVIRONMENT,
                    id,
                    vec![OPERATION.to_owned()],
                    token,
                    format!("nonce-{index}"),
                ),
                GrantVerifier::new(trusted),
                runtime,
            );
            runner.run(channel, 1).await
        })
    }

    /// Spawn an agent that stays connected until it has accepted `results`
    /// results. Used by the bounded soak test.
    fn spawn_agent_with_results(
        &self,
        index: usize,
        token: String,
        diagnostics: Arc<dyn Diagnostics>,
        results: usize,
    ) -> JoinHandle<Result<RunnerSummary, RunnerError>> {
        let ca = self.pki.ca_pem.clone();
        let (cert, key) = self.pki.clients[index - 1].clone();
        let endpoint = format!("https://localhost:{}", self.address.port());
        let trusted = self.trusted.clone();
        let id = agent_id(index);
        tokio::spawn(async move {
            let channel = Channel::from_shared(endpoint)
                .expect("endpoint")
                .tls_config(client_tls_config(&ca, &cert, &key, "localhost"))
                .expect("client tls")
                .connect()
                .await
                .expect("connect");
            let runtime =
                AgentRuntime::new(Arc::new(LocalPolicy::r0_diagnostics()), diagnostics, 65_536);
            let runner = AgentRunner::new(
                RunnerConfig::new(
                    TENANT,
                    HOST,
                    ENVIRONMENT,
                    id,
                    vec![OPERATION.to_owned()],
                    token,
                    format!("nonce-soak-{index}"),
                ),
                GrantVerifier::new(trusted),
                runtime,
            );
            runner.run(channel, results).await
        })
    }

    /// Spawn an agent with deterministic frame-level faults applied at the
    /// runner's protocol boundary.
    fn spawn_agent_with_faults(
        &self,
        index: usize,
        token: String,
        faults: FrameFaults,
        diagnostics: Arc<dyn Diagnostics>,
    ) -> JoinHandle<Result<RunnerSummary, RunnerError>> {
        let ca = self.pki.ca_pem.clone();
        let (cert, key) = self.pki.clients[index - 1].clone();
        let endpoint = format!("https://localhost:{}", self.address.port());
        let trusted = self.trusted.clone();
        let id = agent_id(index);
        tokio::spawn(async move {
            let channel = Channel::from_shared(endpoint)
                .expect("endpoint")
                .tls_config(client_tls_config(&ca, &cert, &key, "localhost"))
                .expect("client tls")
                .connect()
                .await
                .expect("connect");
            let runtime =
                AgentRuntime::new(Arc::new(LocalPolicy::r0_diagnostics()), diagnostics, 65_536);
            let runner = AgentRunner::new(
                RunnerConfig::new(
                    TENANT,
                    HOST,
                    ENVIRONMENT,
                    id,
                    vec![OPERATION.to_owned()],
                    token,
                    format!("nonce-fault-{index}"),
                ),
                GrantVerifier::new(trusted),
                runtime,
            )
            .with_frame_faults(faults);
            runner.run(channel, 1).await
        })
    }

    /// Issue a fresh single-use token for a reconnecting agent.
    fn reissue_token(&self, index: usize) -> String {
        self.service
            .issue_enrollment(
                TENANT,
                HOST,
                ENVIRONMENT,
                agent_id(index),
                BTreeSet::from([OPERATION.to_owned()]),
                MIN_TTL_MS,
                now_unix_ms(),
            )
            .expect("reissued enrollment")
            .expose_secret()
            .to_owned()
    }

    async fn wait_for_sessions(&self, expected: usize) {
        for _ in 0..1_000 {
            let sessions = self.service.connected_sessions().expect("sessions");
            if sessions >= expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("expected {expected} sessions, fleet never converged");
    }

    /// Create and authorize exactly one job so the next dispatch sees only it.
    fn create_job(&self, index: usize) {
        self.create_job_with_id(index, &job_id(index));
    }

    /// Create and authorize one named job for an agent.
    fn create_job_with_id(&self, index: usize, job_id: &str) {
        let request = AuthorizationRequest::new(
            TENANT,
            HOST,
            ENVIRONMENT,
            agent_id(index),
            job_id,
            OPERATION,
            1,
            agent_session::canonical_empty_parameter_hash(),
            3,
        )
        .expect("request");
        let grant = self
            .authorizer
            .authorize(&request, None, self.now, 60_000)
            .expect("grant");
        self.service
            .with_control_store_mut(|store| {
                store
                    .create_job(
                        TENANT,
                        HOST,
                        &agent_id(index),
                        job_id,
                        OPERATION,
                        1,
                        &request.parameter_hash,
                        self.now,
                    )
                    .expect("job");
                store
                    .authorize_job(grant, None, self.now)
                    .expect("authorize");
            })
            .expect("store");
    }

    async fn dispatch_for_agent(&self, index: usize) {
        self.dispatch_for_agent_expect(index, &job_id(index)).await;
    }

    async fn dispatch_for_agent_expect(&self, index: usize, expected: &str) {
        let pairs = self
            .service
            .connected_session_agents()
            .expect("session agents");
        let session = pairs
            .iter()
            .find(|(_, agent)| agent == &agent_id(index))
            .map(|(session, _)| session.clone())
            .expect("session for agent");
        let outcomes = self
            .service
            .dispatch_pending_authorized(TENANT, &session, now_unix_ms())
            .await
            .expect("dispatch");
        assert!(
            outcomes.iter().any(|outcome| matches!(
                outcome,
                DispatchOutcome::Dispatched { job_id } if job_id == expected
            )),
            "agent {index} was not dispatched: {outcomes:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_agents_execute_independently_and_all_results_are_durable() {
    let fleet = fleet(3).await;
    let mut handles = Vec::new();
    for index in 1..=3 {
        handles.push(fleet.spawn_agent(
            index,
            fleet.enrollments[index - 1].clone(),
            Arc::new(FakeDiagnostics),
        ));
    }
    fleet.wait_for_sessions(3).await;
    for index in 1..=3 {
        fleet.create_job(index);
        fleet.dispatch_for_agent(index).await;
    }

    for (offset, handle) in handles.into_iter().enumerate() {
        let summary = tokio::time::timeout(Duration::from_secs(15), handle)
            .await
            .expect("runner finished")
            .expect("join")
            .expect("run");
        assert_eq!(summary.results_accepted, 1);
        assert_eq!(summary.assignments_executed, 1);
        let reported = fleet
            .service
            .control_job(TENANT, &job_id(offset + 1))
            .expect("control")
            .expect("job");
        assert_eq!(reported.state, ControlJobState::Verifying);
        fleet
            .service
            .with_control_store_mut(|store| {
                store.record_verification(
                    TENANT,
                    &job_id(offset + 1),
                    ControlJobState::Succeeded,
                    "verification:fleet",
                    None,
                    now_unix_ms(),
                )
            })
            .expect("verification")
            .expect("job");
        assert_eq!(
            fleet
                .service
                .control_job(TENANT, &job_id(offset + 1))
                .expect("control")
                .expect("job")
                .state,
            ControlJobState::Succeeded
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn denied_enrollment_does_not_affect_other_agents() {
    let fleet = fleet(3).await;
    let mut bad = fleet.enrollments[2].clone();
    let replacement = if bad.ends_with('a') { "b" } else { "a" };
    bad.pop();
    bad.push_str(replacement);

    let mut handles = Vec::new();
    for index in 1..=2 {
        handles.push(fleet.spawn_agent(
            index,
            fleet.enrollments[index - 1].clone(),
            Arc::new(FakeDiagnostics),
        ));
    }
    let denied = fleet.spawn_agent(3, bad, Arc::new(FakeDiagnostics));
    fleet.wait_for_sessions(2).await;
    for index in 1..=2 {
        fleet.create_job(index);
        fleet.dispatch_for_agent(index).await;
    }

    for handle in handles {
        let summary = tokio::time::timeout(Duration::from_secs(15), handle)
            .await
            .expect("runner finished")
            .expect("join")
            .expect("run");
        assert_eq!(summary.results_accepted, 1);
    }
    let error = tokio::time::timeout(Duration::from_secs(15), denied)
        .await
        .expect("denied runner finished")
        .expect("join")
        .expect_err("bad enrollment must be denied");
    assert!(
        matches!(error, RunnerError::Denied(_)),
        "unexpected {error:?}"
    );
    assert!(
        fleet
            .service
            .control_job(TENANT, &job_id(3))
            .expect("control")
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aborted_agent_is_reconciled_as_unknown_without_blind_retry() {
    let fleet = fleet(2).await;
    let first = fleet.spawn_agent(1, fleet.enrollments[0].clone(), Arc::new(FakeDiagnostics));
    let second = fleet.spawn_agent(2, fleet.enrollments[1].clone(), Arc::new(SlowDiagnostics));
    fleet.wait_for_sessions(2).await;
    fleet.create_job(1);
    fleet.dispatch_for_agent(1).await;
    fleet.create_job(2);
    fleet.dispatch_for_agent(2).await;

    tokio::time::sleep(Duration::from_millis(30)).await;
    second.abort();

    let summary = tokio::time::timeout(Duration::from_secs(15), first)
        .await
        .expect("first finished")
        .expect("join")
        .expect("run");
    assert_eq!(summary.results_accepted, 1);
    assert_eq!(
        fleet
            .service
            .control_job(TENANT, &job_id(1))
            .expect("control")
            .expect("job")
            .state,
        ControlJobState::Verifying
    );
    fleet
        .service
        .with_control_store_mut(|store| {
            store.record_verification(
                TENANT,
                &job_id(1),
                ControlJobState::Succeeded,
                "verification:fleet",
                None,
                now_unix_ms(),
            )
        })
        .expect("verification")
        .expect("job");
    assert_eq!(
        fleet
            .service
            .control_job(TENANT, &job_id(2))
            .expect("control")
            .expect("job")
            .state,
        ControlJobState::Dispatched
    );

    let reconciled = fleet
        .service
        .reconcile_job(
            TENANT,
            &job_id(2),
            ReconciliationResolution::UnknownOutcome,
            Some("agent_aborted"),
            now_unix_ms(),
        )
        .expect("reconcile");
    assert_eq!(reconciled.state, ControlJobState::UnknownOutcome);
    assert!(
        !fleet
            .service
            .reconciliations(TENANT, &job_id(2))
            .expect("records")
            .is_empty()
    );

    // A dispatched/unknown job is never re-sent by the outbox.
    let pairs = fleet
        .service
        .connected_session_agents()
        .expect("session agents");
    if let Some((session, _)) = pairs.iter().find(|(_, agent)| agent == &agent_id(2))
        && let Ok(outcomes) = fleet
            .service
            .dispatch_pending_authorized(TENANT, session, now_unix_ms())
            .await
    {
        assert!(
            !format!("{outcomes:?}").contains(&job_id(2)),
            "blind retry of job-2: {outcomes:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_job_can_be_cancelled_best_effort() {
    let fleet = fleet(1).await;
    let token = fleet.enrollments[0].clone();
    let handle = fleet.spawn_agent(1, token, Arc::new(SlowDiagnostics));
    fleet.wait_for_sessions(1).await;
    fleet.create_job(1);
    let job_id = "job-1".to_owned();
    fleet.dispatch_for_agent(1).await;

    // The slow diagnostic is still running; cancellation reaches the agent
    // while it executes and the control-plane intent is recorded.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let pairs = fleet
        .service
        .connected_session_agents()
        .expect("session agents");
    let session = &pairs[0].0;
    let sent = fleet
        .service
        .cancel_job(session, &job_id, "operator_request", now_unix_ms())
        .await
        .expect("cancel");
    assert!(sent);

    let summary = tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("runner finished")
        .expect("join")
        .expect("run");
    assert_eq!(summary.results_accepted, 1);

    // The store keeps the operator's terminal decision; the late agent result
    // cannot rewrite it.
    let job = fleet
        .service
        .control_job(TENANT, &job_id)
        .expect("control")
        .expect("job");
    assert_eq!(job.state, ControlJobState::Cancelled);
    assert_eq!(
        job.error_code.as_deref(),
        Some("operator_request"),
        "unexpected job: {job:?}"
    );

    let metrics = fleet.service.metrics_snapshot().expect("metrics");
    assert_eq!(metrics.cancellations_sent_total, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicated_assignment_is_executed_once() {
    let fleet = fleet(1).await;
    let handle = fleet.spawn_agent_with_faults(
        1,
        fleet.enrollments[0].clone(),
        FrameFaults::default().duplicate_assignments(),
        Arc::new(FakeDiagnostics),
    );
    fleet.wait_for_sessions(1).await;
    fleet.create_job(1);
    fleet.dispatch_for_agent(1).await;

    let summary = tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("runner finished")
        .expect("join")
        .expect("run");
    assert_eq!(summary.assignments_executed, 1, "job ran more than once");
    assert_eq!(summary.results_accepted, 1);

    let job = fleet
        .service
        .control_job(TENANT, &job_id(1))
        .expect("control")
        .expect("job");
    assert_eq!(job.state, ControlJobState::Verifying);
    // The grant nonce was consumed once. A third delivery would be a replay,
    // so the runner's seen-job guard is what makes duplication harmless.
    let metrics = fleet.service.metrics_snapshot().expect("metrics");
    assert_eq!(metrics.verification_failures_total, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_assignment_stays_dispatched_and_is_never_blindly_retried() {
    let fleet = fleet(1).await;
    let handle = fleet.spawn_agent_with_faults(
        1,
        fleet.enrollments[0].clone(),
        FrameFaults::default().drop_assignments(1),
        Arc::new(FakeDiagnostics),
    );
    fleet.wait_for_sessions(1).await;
    fleet.create_job(1);
    fleet.dispatch_for_agent(1).await;

    tokio::time::sleep(Duration::from_millis(150)).await;
    let job = fleet
        .service
        .control_job(TENANT, &job_id(1))
        .expect("control")
        .expect("job");
    assert_eq!(job.state, ControlJobState::Dispatched);
    // The transport journaled the assignment at dispatch time, but the agent
    // never observed it, so no job ever moved to running or succeeded.
    assert_eq!(
        fleet.service.job_state(&job_id(1)).expect("journal"),
        Some(agent_journal::JobState::Assigned)
    );
    handle.abort();

    // A freshly connected agent must not receive the dispatched job again.
    let token = fleet.reissue_token(1);
    let reconnected = fleet.spawn_agent(1, token, Arc::new(FakeDiagnostics));
    fleet.wait_for_sessions(1).await;
    let pairs = fleet.service.connected_session_agents().expect("sessions");
    let session = pairs[0].0.clone();
    let outcomes = fleet
        .service
        .dispatch_pending_authorized(TENANT, &session, now_unix_ms())
        .await
        .expect("dispatch");
    assert!(
        !format!("{outcomes:?}").contains(&job_id(1)),
        "blind retry: {outcomes:?}"
    );
    reconnected.abort();

    // Only an explicit reconciliation resolves the uncertain outcome.
    let reconciled = fleet
        .service
        .reconcile_job(
            TENANT,
            &job_id(1),
            ReconciliationResolution::UnknownOutcome,
            Some("frame_dropped"),
            now_unix_ms(),
        )
        .expect("reconcile");
    assert_eq!(reconciled.state, ControlJobState::UnknownOutcome);
    assert_eq!(reconciled.error_code.as_deref(), Some("frame_dropped"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicated_result_does_not_corrupt_the_job_lifecycle() {
    let fleet = fleet(1).await;
    let handle = fleet.spawn_agent_with_faults(
        1,
        fleet.enrollments[0].clone(),
        FrameFaults::default().duplicate_results(),
        Arc::new(FakeDiagnostics),
    );
    fleet.wait_for_sessions(1).await;
    fleet.create_job(1);
    fleet.dispatch_for_agent(1).await;

    let summary = tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("runner finished")
        .expect("join")
        .expect("run");
    assert_eq!(summary.results_accepted, 1);
    let job = fleet
        .service
        .control_job(TENANT, &job_id(1))
        .expect("control")
        .expect("job");
    assert_eq!(job.state, ControlJobState::Verifying);

    // The duplicate result must not have moved the job out of verifying; an
    // explicit verification can still resolve it.
    fleet
        .service
        .with_control_store_mut(|store| {
            store.record_verification(
                TENANT,
                &job_id(1),
                ControlJobState::Succeeded,
                "verification:duplicate-result",
                None,
                now_unix_ms(),
            )
        })
        .expect("verification")
        .expect("job");
    assert_eq!(
        fleet
            .service
            .control_job(TENANT, &job_id(1))
            .expect("control")
            .expect("job")
            .state,
        ControlJobState::Succeeded
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_result_acknowledgement_does_not_duplicate_execution_or_result() {
    let fleet = fleet(1).await;
    let handle = fleet.spawn_agent_with_faults(
        1,
        fleet.enrollments[0].clone(),
        FrameFaults::default().drop_result_acks(1),
        Arc::new(FakeDiagnostics),
    );
    fleet.wait_for_sessions(1).await;
    fleet.create_job(1);
    fleet.dispatch_for_agent(1).await;

    // The result reaches the server and is acknowledged durably even though
    // the acknowledgement frame never reaches the agent.
    let mut verifying = false;
    for _ in 0..1_000 {
        let job = fleet
            .service
            .control_job(TENANT, &job_id(1))
            .expect("control")
            .expect("job");
        if job.state == ControlJobState::Verifying {
            verifying = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(verifying, "result was not accepted");
    let attempts = fleet
        .service
        .with_control_store_mut(|store| store.attempts(TENANT, &job_id(1)).to_vec())
        .expect("attempts");
    assert_eq!(attempts.len(), 1);
    assert!(attempts[0].acknowledged_at_unix_ms.is_some());
    assert!(attempts[0].ack_id.is_some());
    assert!(
        !handle.is_finished(),
        "the runner should still be waiting for its result acknowledgement"
    );
    handle.abort();

    // Reconnect: the already-verified result is not dispatched again and no
    // second attempt or side effect appears.
    let token = fleet.reissue_token(1);
    let reconnected = fleet.spawn_agent(1, token, Arc::new(FakeDiagnostics));
    fleet.wait_for_sessions(1).await;
    let pairs = fleet.service.connected_session_agents().expect("sessions");
    let session = pairs[0].0.clone();
    let outcomes = fleet
        .service
        .dispatch_pending_authorized(TENANT, &session, now_unix_ms())
        .await
        .expect("dispatch");
    assert!(
        !format!("{outcomes:?}").contains(&job_id(1)),
        "blind retry after a lost ack: {outcomes:?}"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let attempts = fleet
        .service
        .with_control_store_mut(|store| store.attempts(TENANT, &job_id(1)).to_vec())
        .expect("attempts");
    assert_eq!(attempts.len(), 1, "a duplicate attempt was recorded");
    reconnected.abort();

    fleet
        .service
        .with_control_store_mut(|store| {
            store.record_verification(
                TENANT,
                &job_id(1),
                ControlJobState::Succeeded,
                "verification:lost-ack",
                None,
                now_unix_ms(),
            )
        })
        .expect("verification")
        .expect("job");
    assert_eq!(
        fleet
            .service
            .control_job(TENANT, &job_id(1))
            .expect("control")
            .expect("job")
            .state,
        ControlJobState::Succeeded
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_soak_runs_repeated_jobs_without_losing_results() {
    const AGENTS: usize = 3;
    const JOBS_PER_AGENT: usize = 20;
    const ROUNDS: usize = JOBS_PER_AGENT;

    let fleet = fleet(AGENTS).await;
    let mut handles = Vec::with_capacity(AGENTS);
    for index in 1..=AGENTS {
        handles.push(fleet.spawn_agent_with_results(
            index,
            fleet.enrollments[index - 1].clone(),
            Arc::new(FakeDiagnostics),
            JOBS_PER_AGENT,
        ));
    }
    fleet.wait_for_sessions(AGENTS).await;

    for round in 0..ROUNDS {
        let mut expected = Vec::with_capacity(AGENTS);
        for index in 1..=AGENTS {
            let id = format!("job-{index}-{round}");
            fleet.create_job_with_id(index, &id);
            fleet.dispatch_for_agent_expect(index, &id).await;
            expected.push((index, id));
        }
        // Wait for every result in the round before pipelining the next one.
        for (index, id) in &expected {
            let mut verifying = false;
            for _ in 0..2_000 {
                let job = fleet
                    .service
                    .control_job(TENANT, id)
                    .expect("control")
                    .expect("job");
                if job.state == ControlJobState::Verifying {
                    verifying = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(verifying, "agent {index} lost result for {id}");
            fleet
                .service
                .with_control_store_mut(|store| {
                    store.record_verification(
                        TENANT,
                        id,
                        ControlJobState::Succeeded,
                        "verification:soak",
                        None,
                        now_unix_ms(),
                    )
                })
                .expect("verification")
                .expect("job");
        }
    }

    for handle in handles {
        let summary = tokio::time::timeout(Duration::from_secs(60), handle)
            .await
            .expect("soak runner finished")
            .expect("join")
            .expect("run");
        assert_eq!(summary.assignments_executed, JOBS_PER_AGENT);
        assert_eq!(summary.results_accepted, JOBS_PER_AGENT);
    }

    let metrics = fleet.service.metrics_snapshot().expect("metrics");
    assert_eq!(metrics.sessions_opened_total, AGENTS as u64);
    assert!(metrics.assignments_sent_total >= (AGENTS * JOBS_PER_AGENT) as u64);
    assert!(metrics.results_accepted_total >= (AGENTS * JOBS_PER_AGENT) as u64);
    assert_eq!(metrics.results_rejected_total, 0);
    assert_eq!(metrics.verification_failures_total, 0);
    let mut closed = false;
    for _ in 0..1_000 {
        if fleet.service.connected_sessions().expect("sessions") == 0 {
            closed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(closed, "agent sessions did not close after the soak");

    for index in 1..=AGENTS {
        for round in 0..ROUNDS {
            let id = format!("job-{index}-{round}");
            assert_eq!(
                fleet
                    .service
                    .control_job(TENANT, &id)
                    .expect("control")
                    .expect("job")
                    .state,
                ControlJobState::Succeeded,
                "{id} did not complete"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reordered_heartbeat_and_assignment_are_both_processed() {
    let fleet = fleet(1).await;
    // A slow operation keeps the runner in its inner select loop long enough
    // to observe the reordered heartbeat while the assignment executes.
    let handle = fleet.spawn_agent_with_faults(
        1,
        fleet.enrollments[0].clone(),
        FrameFaults::default().swap_heartbeat_before_assignment(),
        Arc::new(SlowDiagnostics),
    );
    fleet.wait_for_sessions(1).await;
    fleet.create_job(1);
    fleet.dispatch_for_agent(1).await;

    let summary = tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("runner finished")
        .expect("join")
        .expect("run");
    assert_eq!(summary.assignments_executed, 1);
    assert_eq!(summary.results_accepted, 1);
    assert!(
        summary.heartbeats_acknowledged >= 1,
        "the deferred heartbeat ack was lost: {summary:?}"
    );
}
