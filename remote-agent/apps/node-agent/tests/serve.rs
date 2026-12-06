//! End-to-end CLI test of `node-agent serve`.
//!
//! Starts a loopback mTLS transport with a durable control store, runs the real
//! binary with a real configuration document and TLS files, dispatches one
//! authorized R0 assignment, and checks that the process exits successfully
//! after one accepted result. No external service or root privilege is used.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agent_authorization::{
    AuthorizationRequest, Authorizer, GrantIssuer, GrantVerifier, PolicyEffect, PolicyRule,
    PolicySet, TrustedKey,
};
use agent_control::{ControlJobState, ControlStore};
use agent_enrollment::MIN_TTL_MS;
use agent_journal::{JobState, Journal};
use agent_transport::{TransportService, server, server_tls_config};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis() as u64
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
            .push(DnType::CommonName, "serve-test-ca");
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

fn write(path: &Path, contents: &[u8]) {
    std::fs::write(path, contents).expect("write fixture");
}

fn wait_for_session(service: &TransportService) -> String {
    for _ in 0..1_000 {
        if let Some(id) = service.connected_session_ids().expect("sessions").first() {
            return id.clone();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("agent never connected");
}

fn wait_for_exit(child: &mut Child, deadline: Duration) -> std::process::ExitStatus {
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        if started.elapsed() > deadline {
            let _ = child.kill();
            panic!("node-agent serve did not exit within {deadline:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_connects_executes_and_exits_after_one_result() {
    let directory: PathBuf = std::env::temp_dir().join(format!(
        "node-agent-serve-test-{}-{}",
        std::process::id(),
        now_unix_ms()
    ));
    std::fs::create_dir_all(&directory).expect("temp dir");
    let now = now_unix_ms();

    let control_path = directory.join("control.jsonl");
    let mut store = ControlStore::open(&control_path).expect("store");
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
        "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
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
            heartbeat_interval_ms: 100,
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
    let handle = tokio::spawn(async move {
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
            BTreeSet::from(["host.uptime.inspect".to_owned()]),
            MIN_TTL_MS,
            now,
        )
        .expect("enrollment");
    let token = issued.expose_secret().to_owned();

    write(&directory.join("ca.pem"), pki.ca_pem.as_bytes());
    write(&directory.join("agent.pem"), pki.client_cert_pem.as_bytes());
    write(&directory.join("agent.key"), pki.client_key_pem.as_bytes());
    write(
        &directory.join("enrollment.token"),
        format!("{token}\n").as_bytes(),
    );
    let config_path = directory.join("agent.json");
    write(
        &config_path,
        &serde_json::to_vec(&json!({
            "schema_version": 1,
            "agent_id": "agent-1",
            "tenant_id": "tenant-a",
            "host_id": "host-1",
            "environment": "prod",
            "control_endpoint": format!("https://localhost:{}", address.port()),
            "ca_file": directory.join("ca.pem"),
            "certificate_file": directory.join("agent.pem"),
            "private_key_file": directory.join("agent.key"),
            "enrollment_token_file": directory.join("enrollment.token"),
            "trusted_grant_key_id": trusted.key_id,
            "trusted_grant_public_key_hex": trusted.public_key_hex,
            "max_concurrent_jobs": 2,
            "max_results_per_session": 1,
            "heartbeat_interval_ms": 1000,
            "reconnect_initial_ms": 100,
            "reconnect_max_ms": 1000,
            "log_level": "info",
            "diagnostics": ["host.uptime.inspect"]
        }))
        .expect("config json"),
    );

    let mut child = Command::new(env!("CARGO_BIN_EXE_node-agent"))
        .arg("serve")
        .arg("--config")
        .arg(&config_path)
        .arg("--max-results")
        .arg("1")
        .arg("--max-sessions")
        .arg("1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn node-agent");

    let session_id = wait_for_session(&service);
    // The session heartbeat interval is 100 ms; let a few reach the server so
    // its counter and latency sample are exercised.
    std::thread::sleep(Duration::from_millis(300));
    let outcomes = service
        .dispatch_pending_authorized("tenant-a", &session_id, now + 1)
        .await
        .expect("dispatch");
    assert_eq!(
        outcomes,
        vec![agent_dispatch::DispatchOutcome::Dispatched {
            job_id: "job-1".to_owned()
        }]
    );

    let status = wait_for_exit(&mut child, Duration::from_secs(20));
    let output = child.wait_with_output().expect("output");
    assert!(status.success(), "serve exited with {status}");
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
                "verification:serve",
                None,
                agent_transport::now_unix_ms(),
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
    assert_eq!(
        service.job_state("job-1").expect("journal"),
        Some(JobState::Succeeded)
    );
    let metrics = service.metrics_snapshot().expect("metrics");
    assert_eq!(metrics.results_accepted_total, 1);
    assert_eq!(metrics.results_rejected_total, 0);
    assert_eq!(metrics.assignments_sent_total, 1);
    assert!(metrics.heartbeats_total >= 1);
    assert!(metrics.heartbeat_latency_samples >= 1);
    assert!(metrics.sessions_opened_total >= 1);
    assert_eq!(metrics.dispatch_failures_total, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stdout.contains(&token), "token leaked to stdout");
    assert!(!stderr.contains(&token), "token leaked to stderr");
    assert!(stderr.contains("session_complete"), "stderr: {stderr}");

    handle.abort();
    let _ = std::fs::remove_dir_all(&directory);
}
