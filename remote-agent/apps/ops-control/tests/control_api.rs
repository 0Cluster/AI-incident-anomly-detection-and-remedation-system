//! The read-only ControlApi subset serves the MCP gateway from the same store
//! the agent writes to, with the operator bearer token still enforced.

use agent_control::{ControlStore, ManagedMetricSample, ManagedService, ManagedServiceInstance};
use agent_control_api::{ApiAuth, v1};
use agent_journal::Journal;
use agent_mcp::McpGateway;
use agent_metrics::MetricsSource;
use agent_transport::TransportService;
use ops_control::StoreControlApi;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;

const TOKEN: &str = "ctl_test_operator_token_1234567890";

fn seeded(path: &std::path::Path) -> ControlStore {
    let mut store = ControlStore::open(path).expect("store");
    store
        .register_host("tenant-a", "host-1", "prod", 1_000)
        .expect("host");
    store
        .register_agent("tenant-a", "host-1", "agent-1", "ab".repeat(32), 1_000)
        .expect("agent");
    store
        .create_job(
            "tenant-a",
            "host-1",
            "agent-1",
            "job-1",
            "host.uptime.inspect",
            1,
            &"ab".repeat(32),
            1_000,
        )
        .expect("job");
    store
        .record_service_inventory(
            "tenant-a",
            "host-1",
            "agent-1",
            2_000,
            false,
            vec![ManagedService {
                tenant_id: "tenant-a".to_owned(),
                host_id: "host-1".to_owned(),
                agent_id: "agent-1".to_owned(),
                service_id: "unit:worker".to_owned(),
                observed_at_unix_ms: 2_000,
                truncated: false,
                instances: vec![ManagedServiceInstance {
                    instance_id: "inst-1".to_owned(),
                    pid: 42,
                    name: "worker".to_owned(),
                    executable: "/usr/bin/worker".to_owned(),
                    cgroup: "unit:worker".to_owned(),
                    uid: 1_000,
                    state: "running".to_owned(),
                    threads: 3,
                    rss_kib: 2_048,
                    fd_count: 7,
                    uptime_ms: 60_000,
                    cpu_percent: Some(1.5),
                    vsz_kib: 4_096,
                    io_read_bytes: 10,
                    io_write_bytes: 20,
                    listening_ports: vec![8080],
                    pressure: None,
                    container_id: String::new(),
                }],
            }],
        )
        .expect("inventory");
    store
        .record_service_metrics(
            "tenant-a",
            "host-1",
            "agent-1",
            2_100,
            vec![ManagedMetricSample {
                service_id: "unit:worker".to_owned(),
                instance_id: "inst-1".to_owned(),
                pid: 42,
                sampled_at_unix_ms: 2_100,
                cpu_percent: Some(1.5),
                rss_kib: Some(2_048),
                threads: Some(3),
                fd_count: Some(7),
                uptime_ms: Some(60_000),
                vsz_kib: Some(4_096),
                io_read_bytes: Some(10),
                io_write_bytes: Some(20),
                pressure: None,
            }],
        )
        .expect("metrics");
    store
}

#[tokio::test]
async fn mcp_service_and_host_tools_read_the_running_store() {
    let directory = std::env::temp_dir().join(format!(
        "ops-control-api-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&directory).expect("dir");
    let store = seeded(&directory.join("control.jsonl"));
    let journal = Journal::open(directory.join("journal.jsonl")).expect("journal");
    let transport = TransportService::with_control_store(store, journal);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let auth = ApiAuth::new([("tenant-a", TOKEN)]).expect("auth");
    let api =
        v1::control_api_server::ControlApiServer::new(StoreControlApi::new(transport.clone()));
    let intercepted = InterceptedService::new(api, auth);
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(intercepted)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let channel = Channel::from_shared(format!("http://127.0.0.1:{}", address.port()))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect");
    let gateway = McpGateway::new(
        v1::control_api_client::ControlApiClient::new(channel),
        TOKEN,
        "tenant-a",
    );
    gateway
        .handle_line(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
        .await;

    let services: Value = serde_json::from_str(
        &gateway
            .handle_line(
                &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                        "params": {"name": "services.list", "arguments": {}}})
                .to_string(),
            )
            .await,
    )
    .expect("json");
    let text = services["result"]["content"][0]["text"]
        .as_str()
        .expect("text");
    assert!(text.contains("unit:worker"), "{text}");
    assert!(text.contains("inst-1"), "{text}");

    let detail: Value = serde_json::from_str(
        &gateway
            .handle_line(
                &json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                        "params": {"name": "services.inspect",
                                   "arguments": {"service_id": "unit:worker"}}})
                .to_string(),
            )
            .await,
    )
    .expect("json");
    let text = detail["result"]["content"][0]["text"]
        .as_str()
        .expect("text");
    assert!(text.contains("\"pid\":42"), "{text}");
    assert!(text.contains("[8080]"), "{text}");

    let hosts: Value = serde_json::from_str(
        &gateway
            .handle_line(
                &json!({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
                        "params": {"name": "hosts.list", "arguments": {}}})
                .to_string(),
            )
            .await,
    )
    .expect("json");
    let text = hosts["result"]["content"][0]["text"]
        .as_str()
        .expect("text");
    assert!(text.contains("host-1"), "{text}");
    assert!(text.contains("agent-1"), "{text}");

    // Prometheus exposition combines tenant service gauges with transport
    // counters and leaks nothing across tenants.
    let metrics = ops_control::StoreMetrics::new(transport.clone(), "tenant-a").render_prometheus();
    assert!(metrics.contains("agent_sessions_connected"));
    assert!(metrics.contains("agent_jobs_pending 1"));
    assert!(metrics.contains("service_rss_kib{"));
    assert!(metrics.contains("agent_results_accepted_total 0"));
    assert!(!metrics.contains("tenant-b"));
    let other = ops_control::StoreMetrics::new(transport.clone(), "tenant-b").render_prometheus();
    assert!(!other.contains("service_rss_kib{"));

    let mut client = v1::control_api_client::ControlApiClient::new(
        Channel::from_shared(format!("http://127.0.0.1:{}", address.port()))
            .expect("endpoint")
            .connect()
            .await
            .expect("connect"),
    );

    // Lease reads are tenant-scoped and caller-supplied-time.
    transport
        .with_control_store_mut(|store| {
            store.acquire_lease("tenant-a", "job-1", "coordinator-1", 1_000, 10_000)
        })
        .expect("lease")
        .expect("lease record");
    let mut lease_request = tonic::Request::new(v1::GetJobLeaseRequest {
        api_version: 1,
        tenant_id: "tenant-a".to_owned(),
        job_id: "job-1".to_owned(),
        now_ms: 1_500,
    });
    lease_request.metadata_mut().insert(
        "authorization",
        format!("Bearer {TOKEN}").parse().expect("metadata"),
    );
    let lease = client
        .get_job_lease(lease_request)
        .await
        .expect("get lease")
        .into_inner();
    assert_eq!(lease.lease.expect("lease").holder_id, "coordinator-1");

    // Mutating RPCs are explicitly unavailable on this subset.
    let mut request = tonic::Request::new(v1::SubmitRequest {
        api_version: 1,
        job: None,
        ttl_ms: 1_000,
        now_ms: 1_000,
        approval_json: Vec::new(),
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {TOKEN}").parse().expect("metadata"),
    );
    let error = client.submit(request).await.expect_err("unimplemented");
    assert_eq!(error.code(), tonic::Code::Unimplemented);

    let _ = std::fs::remove_dir_all(&directory);
}
