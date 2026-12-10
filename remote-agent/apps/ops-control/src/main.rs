//! Control-plane server for the node agent.
//!
//! Topology: this process runs on the control-plane host; the unprivileged
//! `node-agent` runs elsewhere (a VPS/KVM instance) and connects over mTLS.
//!
//! ```text
//! ops-control init  --dir /var/lib/ops-control --tenant tenant-a --host host-1 \
//!                   --environment prod --agent-id agent-1 --server-name 192.0.2.10 \
//!                   --operation host.uptime.inspect
//! ops-control queue --dir /var/lib/ops-control --operation host.uptime.inspect
//! ops-control queue --dir /var/lib/ops-control --operation service.restart \
//!                   --arguments '{"unit":"worker.service"}'
//! ops-control serve --dir /var/lib/ops-control
//! ops-control show  --dir /var/lib/ops-control
//! ```
//!
//! `init` creates the CA, the server and agent certificates, the grant-signing
//! key, the enrollment token, and an agent config directory to copy to the
//! agent host. `queue` creates and authorizes one job while the server is
//! stopped (the durable store is exclusively locked while serving). `serve`
//! accepts agent sessions and dispatches authorized jobs to the matching
//! session.
//!
//! Secrets are written `0600` and never printed. This is a local control
//! plane, not a production deployment: there is no database, no control API
//! listener, and no HA.

mod job_ingest;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::OpenOptions;
use std::io::Write as _;
use std::net::SocketAddr;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use agent_authorization::{
    Authorizer, GrantIssuer, GrantVerifier, PolicyEffect, PolicyRule, PolicySet, TrustedKey,
};
use agent_control::{ControlJobState, ControlStore};
use agent_control_api::{ApiAuth, v1};
use agent_dispatch::DispatchOutcome;
use agent_journal::Journal;
use agent_metrics::MetricsHttpServer;
use agent_pki::{CertificateAuthority, CertificateStore, CertificateUse};
use agent_transport::{TransportService, now_unix_ms, server, server_tls_config};
use ops_control::{StoreControlApi, StoreMetrics};
use rdkafka::Message as _;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server as TonicServer;

const CONFIG_SCHEMA_VERSION: u32 = 1;
const CERTIFICATE_TTL_MS: u64 = 30 * 24 * 60 * 60 * 1_000;
const ENROLLMENT_TTL_MS: u64 = 60 * 60 * 1_000;
const GRANT_TTL_MS: u64 = 5 * 60 * 1_000;
const POLICY_VERSION: u32 = 1;
const GRANT_KEY_ID: &str = "grant-key-1";
const DISPATCH_INTERVAL_MS: u64 = 500;
const MAX_WAIT_SECONDS: u64 = 300;

fn default_api_bind() -> String {
    "127.0.0.1:7444".to_owned()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Config {
    schema_version: u32,
    tenant_id: String,
    host_id: String,
    environment: String,
    agent_id: String,
    /// DNS name or IP address in the agent's control endpoint and the server
    /// certificate SAN. They must match exactly.
    server_name: String,
    agent_endpoint: String,
    agent_bind: String,
    /// Added after the first deployments; old configs default to loopback.
    #[serde(default = "default_api_bind")]
    api_bind: String,
    operations: Vec<String>,
    policy_version: u32,
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let result = match args.get(1).map(String::as_str) {
        Some("init") => init(&args[2..]),
        Some("enroll") => enroll(&args[2..]),
        Some("cancel") => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())
            .and_then(|runtime| runtime.block_on(cancel(&args[2..]))),
        Some("jobs") => jobs(&args[2..]),
        Some("lease") => lease(&args[2..]),
        Some("verify") => verify(&args[2..]),
        Some("reconcile") => reconcile(&args[2..]),
        Some("queue") => queue(&args[2..]),
        Some("serve") => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())
            .and_then(|runtime| runtime.block_on(serve(&args[2..]))),
        Some("show") => show(&args[2..]),
        _ => {
            eprintln!("usage: ops-control <init|enroll|queue|serve|show|jobs|reconcile> [options]");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ops-control: {error}");
            ExitCode::FAILURE
        }
    }
}

fn options(args: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    let mut index = 0;
    while index < args.len() {
        let key = args[index].strip_prefix("--").ok_or("flag_prefix")?;
        // A flag followed by another flag (or nothing) is boolean.
        let value = if args
            .get(index + 1)
            .is_some_and(|next| !next.starts_with("--"))
        {
            index += 2;
            args[index - 1].clone()
        } else {
            index += 1;
            "true".to_owned()
        };
        if map.insert(key.to_owned(), value).is_some() {
            return Err("duplicate_flag".to_owned());
        }
    }
    Ok(map)
}

fn required<'a>(map: &'a BTreeMap<String, String>, key: &str) -> Result<&'a str, String> {
    map.get(key)
        .map(String::as_str)
        .ok_or_else(|| key.to_owned())
}

fn directory(map: &BTreeMap<String, String>) -> PathBuf {
    PathBuf::from(
        map.get("dir")
            .map(String::as_str)
            .unwrap_or("/var/lib/ops-control"),
    )
}

fn random_bytes<const N: usize>() -> Result<[u8; N], String> {
    let mut value = [0u8; N];
    getrandom::fill(&mut value).map_err(|_| "randomness".to_owned())?;
    Ok(value)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn write_private(path: &Path, contents: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| format!("{}: {error}", path.display()))?;
    file.write_all(contents)
        .map_err(|error| format!("{}: {error}", path.display()))?;
    file.sync_all()
        .map_err(|error| format!("{}: {error}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .map_err(|error| format!("{}: {error}", path.display()))
}

fn write_public(path: &Path, contents: &[u8]) -> Result<(), String> {
    std::fs::write(path, contents).map_err(|error| format!("{}: {error}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644))
        .map_err(|error| format!("{}: {error}", path.display()))
}

fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))
}

fn config_path(dir: &Path) -> PathBuf {
    dir.join("config.json")
}

fn load_config(dir: &Path) -> Result<Config, String> {
    let bytes = std::fs::read(config_path(dir))
        .map_err(|error| format!("{}: {error}", config_path(dir).display()))?;
    let config: Config =
        serde_json::from_slice(&bytes).map_err(|_| "config.json is invalid".to_owned())?;
    if config.schema_version != CONFIG_SCHEMA_VERSION {
        return Err("config schema is unsupported".to_owned());
    }
    Ok(config)
}

fn init(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    if config_path(&dir).exists() {
        return Err("directory is already initialized; refusing to overwrite".to_owned());
    }
    let tenant = required(&map, "tenant")?.to_owned();
    let host = required(&map, "host")?.to_owned();
    let environment = required(&map, "environment")?.to_owned();
    let agent_id = required(&map, "agent-id")?.to_owned();
    let server_name = required(&map, "server-name")?.to_owned();
    let operations: Vec<String> = map
        .get("operation")
        .map(|operation| vec![operation.clone()])
        .unwrap_or_default();
    if operations.is_empty() {
        return Err("at least one --operation is required".to_owned());
    }
    // R3 service-control operations are advertised as helper-backed
    // capabilities and added to the policy, but they are never placed in the
    // unprivileged agent's local diagnostics allowlist.
    let helper_operations: Vec<String> = map
        .get("helper-operations")
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let helper_socket = map.get("helper-socket").cloned();
    if helper_operations.is_empty() != helper_socket.is_none() {
        return Err("--helper-operations and --helper-socket must be set together".to_owned());
    }
    for operation in &helper_operations {
        let parsed = agent_protocol::OperationId::parse(operation)
            .ok_or_else(|| "helper_operations".to_owned())?;
        if !agent_protocol::OperationId::SERVICE_CONTROL.contains(&parsed) {
            return Err("helper_operations".to_owned());
        }
    }
    let mut policy_operations = operations.clone();
    for operation in &helper_operations {
        if !policy_operations.contains(operation) {
            policy_operations.push(operation.clone());
        }
    }
    let agent_bind = map
        .get("agent-bind")
        .cloned()
        .unwrap_or_else(|| "0.0.0.0:7443".to_owned());
    let api_bind = map
        .get("api-bind")
        .cloned()
        .unwrap_or_else(|| "127.0.0.1:7444".to_owned());
    let port = agent_bind.rsplit(':').next().unwrap_or("7443");
    let agent_endpoint = map
        .get("agent-endpoint")
        .cloned()
        .unwrap_or_else(|| format!("https://{server_name}:{port}"));

    std::fs::create_dir_all(&dir).map_err(|error| error.to_string())?;
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
        .map_err(|error| error.to_string())?;
    let agent_dir = dir.join("agent");
    std::fs::create_dir_all(&agent_dir).map_err(|error| error.to_string())?;
    std::fs::set_permissions(&agent_dir, std::fs::Permissions::from_mode(0o700))
        .map_err(|error| error.to_string())?;

    // 1. Durable control store with the host and agent identity.
    let now = now_unix_ms();
    let mut store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    store
        .register_host(&tenant, &host, &environment, now)
        .map_err(|e| e.to_string())?;
    let agent_key_hash = hex(&random_bytes::<32>()?);
    store
        .register_agent(&tenant, &host, &agent_id, agent_key_hash, now)
        .map_err(|e| e.to_string())?;

    // 2. CA material (private key 0600) and its certificate metadata store.
    let ca_certificate_path = dir.join("ca.pem");
    let ca_key_path = dir.join("ca.key");
    let authority = if ca_certificate_path.exists() {
        CertificateAuthority::from_pem(&read(&ca_certificate_path)?, &read(&ca_key_path)?)
            .map_err(|e| e.to_string())?
    } else {
        let authority =
            CertificateAuthority::generate("ops-control-ca").map_err(|e| e.to_string())?;
        write_public(
            &ca_certificate_path,
            authority.ca_certificate_pem().as_bytes(),
        )?;
        let key = authority
            .ca_private_key_pem()
            .ok_or("CA key is unavailable")?
            .to_owned();
        write_private(&ca_key_path, key.as_bytes())?;
        authority
    };
    let ca_store =
        CertificateStore::open(dir.join("ca-records.jsonl")).map_err(|e| e.to_string())?;
    let mut authority = authority.with_store(ca_store).map_err(|e| e.to_string())?;

    // 3. Server and agent leaf certificates.
    let server = authority
        .issue(
            &tenant,
            &host,
            "control-plane",
            &server_name,
            CertificateUse::Server,
            CERTIFICATE_TTL_MS,
            now,
        )
        .map_err(|e| e.to_string())?;
    write_public(&dir.join("server.pem"), server.certificate_pem().as_bytes())?;
    write_private(
        &dir.join("server.key"),
        server.expose_private_key_pem().as_bytes(),
    )?;

    let agent = authority
        .issue(
            &tenant,
            &host,
            &agent_id,
            &agent_id,
            CertificateUse::Client,
            CERTIFICATE_TTL_MS,
            now,
        )
        .map_err(|e| e.to_string())?;
    write_public(
        &agent_dir.join("agent.pem"),
        agent.certificate_pem().as_bytes(),
    )?;
    write_private(
        &agent_dir.join("agent.key"),
        agent.expose_private_key_pem().as_bytes(),
    )?;
    write_public(
        &agent_dir.join("ca.pem"),
        authority.ca_certificate_pem().as_bytes(),
    )?;
    drop(authority);

    // 4. Grant-signing key. Only the 32-byte seed is stored, 0600.
    let seed: [u8; 32] = random_bytes()?;
    write_private(&dir.join("grant.key"), &seed)?;
    let issuer = GrantIssuer::from_seed(GRANT_KEY_ID, seed).map_err(|e| e.to_string())?;
    write_public(
        &dir.join("grant-public.json"),
        serde_json::to_vec(&serde_json::json!({
            "key_id": issuer.key_id(),
            "public_key_hex": issuer.public_key_hex(),
        }))
        .map_err(|_| "grant key".to_owned())?
        .as_slice(),
    )?;

    // 5. Enrollment token for the agent (durable in the control store).
    let capabilities: BTreeSet<String> = policy_operations.iter().cloned().collect();
    let transport = TransportService::with_control_store(
        store,
        Journal::open(dir.join("journal.jsonl")).map_err(|e| e.to_string())?,
    );
    let enrollment = transport
        .issue_enrollment(
            &tenant,
            &host,
            &environment,
            &agent_id,
            capabilities,
            ENROLLMENT_TTL_MS,
            now,
        )
        .map_err(|e| e.to_string())?;
    write_private(
        &agent_dir.join("enrollment.token"),
        format!("{}\n", enrollment.expose_secret()).as_bytes(),
    )?;
    drop(transport);

    // 6. Agent-side configuration. Copy this directory to the agent host.
    let agent_config = serde_json::json!({
        "schema_version": 1,
        "agent_id": agent_id,
        "tenant_id": tenant,
        "host_id": host,
        "environment": environment,
        "control_endpoint": agent_endpoint,
        "ca_file": "ca.pem",
        "certificate_file": "agent.pem",
        "private_key_file": "agent.key",
        "enrollment_token_file": "enrollment.token",
        "trusted_grant_key_id": issuer.key_id(),
        "trusted_grant_public_key_hex": issuer.public_key_hex(),
        "service_reporting": true,
        "max_concurrent_jobs": 2,
        "max_results_per_session": 64,
        "heartbeat_interval_ms": 5000,
        "reconnect_initial_ms": 500,
        "reconnect_max_ms": 30000,
        "log_level": "info",
        "diagnostics": operations,
        "helper_socket": helper_socket,
        "helper_operations": helper_operations,
    });
    write_private(
        &agent_dir.join("agent.json"),
        serde_json::to_vec_pretty(&agent_config)
            .map_err(|_| "agent config".to_owned())?
            .as_slice(),
    )?;

    let operator_token = format!("ctl_{}", hex(&random_bytes::<32>()?));
    write_private(&dir.join("operator.token"), operator_token.as_bytes())?;

    let config = Config {
        schema_version: CONFIG_SCHEMA_VERSION,
        tenant_id: tenant,
        host_id: host,
        environment,
        agent_id,
        server_name,
        agent_endpoint,
        agent_bind,
        api_bind,
        operations: policy_operations,
        policy_version: POLICY_VERSION,
    };
    write_private(
        &config_path(&dir),
        serde_json::to_vec_pretty(&config)
            .map_err(|_| "config".to_owned())?
            .as_slice(),
    )?;
    println!(
        "{}",
        serde_json::json!({
            "initialized": dir.display().to_string(),
            "agent_directory": agent_dir.display().to_string(),
            "agent_endpoint": config.agent_endpoint,
            "operations": config.operations,
        })
    );
    Ok(())
}

fn issuer(dir: &Path) -> Result<GrantIssuer, String> {
    let seed: [u8; 32] = std::fs::read(dir.join("grant.key"))
        .map_err(|_| "grant.key".to_owned())?
        .try_into()
        .map_err(|_| "grant.key".to_owned())?;
    GrantIssuer::from_seed(GRANT_KEY_ID, seed).map_err(|e| e.to_string())
}

fn policy(config: &Config, _issuer: &GrantIssuer) -> Result<PolicySet, String> {
    let rules = config
        .operations
        .iter()
        .map(|operation| {
            PolicyRule::new(
                config.tenant_id.as_str(),
                config.environment.as_str(),
                operation.as_str(),
                1,
                PolicyEffect::Allow,
            )
            .map_err(|e| e.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    PolicySet::new(config.policy_version, rules).map_err(|e| e.to_string())
}

/// Reissue the single-use enrollment token for the configured agent.
///
/// Needed after a token is consumed by an aborted handshake, or when the
/// one-hour TTL expires. The CA, certificates, and grant key are unchanged.
/// The server must be stopped: the control store is exclusively locked while
/// serving.
fn enroll(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    let config = load_config(&dir)?;
    let now = now_unix_ms();
    let store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    let transport = TransportService::with_control_store(
        store,
        Journal::open(dir.join("journal.jsonl")).map_err(|e| e.to_string())?,
    );
    let enrollment = transport
        .issue_enrollment(
            &config.tenant_id,
            &config.host_id,
            &config.environment,
            &config.agent_id,
            config.operations.iter().cloned().collect(),
            ENROLLMENT_TTL_MS,
            now,
        )
        .map_err(|e| e.to_string())?;
    let token_path = dir.join("agent").join("enrollment.token");
    write_private(
        &token_path,
        format!("{}\n", enrollment.expose_secret()).as_bytes(),
    )?;
    drop(transport);
    println!(
        "{}",
        serde_json::json!({
            "enrolled": config.agent_id,
            "token_file": token_path.display().to_string(),
            "expires_in_seconds": ENROLLMENT_TTL_MS / 1_000,
        })
    );
    Ok(())
}

/// Send a best-effort cancellation to the connected agent. Requires the
/// server to be stopped because the control store is exclusively locked.
async fn cancel(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    let config = load_config(&dir)?;
    let job_id = required(&map, "job-id")?;
    let reason = required(&map, "reason")?;
    let store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    let journal = Journal::open(dir.join("journal.jsonl")).map_err(|e| e.to_string())?;
    let transport = TransportService::with_control_store(store, journal);
    let session = transport
        .connected_session_agents()
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|(_, agent)| agent == &config.agent_id)
        .map(|(session, _)| session)
        .ok_or("agent_not_connected")?;
    let sent = transport
        .cancel_job(&session, job_id, reason, now_unix_ms())
        .await
        .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::json!({
            "cancelled": job_id,
            "session": session,
            "queued": sent,
        })
    );
    Ok(())
}

fn jobs(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    let config = load_config(&dir)?;
    let store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    let rows: Vec<serde_json::Value> = store
        .jobs(&config.tenant_id)
        .into_iter()
        .map(|job| {
            serde_json::json!({
                "job_id": job.job_id,
                "agent_id": job.agent_id,
                "operation_id": job.operation_id,
                "state": format!("{:?}", job.state),
                "session_id": job.session_id,
            })
        })
        .collect();
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({ "jobs": rows }))
            .map_err(|_| "jobs".to_owned())?
    );
    Ok(())
}

/// Show the active lease on one job (if any).
fn lease(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    let config = load_config(&dir)?;
    let job_id = required(&map, "job-id")?;
    let store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    let now = now_unix_ms();
    let view = store.lease(&config.tenant_id, job_id, now).map(|lease| {
        serde_json::json!({
            "holder_id": lease.holder_id,
            "epoch": lease.epoch,
            "acquired_at_unix_ms": lease.acquired_at_unix_ms,
            "expires_at_unix_ms": lease.expires_at_unix_ms,
        })
    });
    println!("{}", serde_json::json!({ "job_id": job_id, "lease": view }));
    Ok(())
}

/// Resolve a reported job with an explicit verification outcome.
fn verify(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    let config = load_config(&dir)?;
    let job_id = required(&map, "job-id")?;
    let outcome = required(&map, "outcome")?;
    let evidence = required(&map, "evidence-ref")?;
    let reason = map.get("reason").map(String::as_str);
    let mut store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    let parsed = match outcome {
        "succeeded" => agent_control::ControlJobState::Succeeded,
        "failed" => agent_control::ControlJobState::Failed,
        "unknown_outcome" => agent_control::ControlJobState::UnknownOutcome,
        _ => return Err("outcome".to_owned()),
    };
    let job = store
        .record_verification(
            &config.tenant_id,
            job_id,
            parsed,
            evidence,
            reason,
            now_unix_ms(),
        )
        .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::json!({ "job_id": job.job_id, "state": job.state.as_str() })
    );

    // Optional downstream jobs.completed.v1 projection. The control store is
    // authoritative; a publish failure never changes the terminal decision.
    if let (Ok(bootstrap), Ok(enabled)) = (
        std::env::var("KAFKA_BOOTSTRAP_SERVERS"),
        std::env::var("JOBS_COMPLETED_ENABLED"),
    ) && enabled == "1"
        && !bootstrap.is_empty()
    {
        match agent_kafka::KafkaMetricProducer::new(&bootstrap, "ops-control-jobs") {
            Ok(producer) => {
                if let Ok(event) = agent_kafka::JobCompletionEvent::new(
                    &config.tenant_id,
                    job.job_id.clone(),
                    job.operation_id.clone(),
                    job.state.as_str(),
                    evidence,
                    job.error_code.clone(),
                    job.finished_at_unix_ms.unwrap_or_else(now_unix_ms),
                ) {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build();
                    if let Ok(runtime) = runtime
                        && let Err(error) =
                            runtime.block_on(agent_kafka::publish_job_completion(&producer, &event))
                    {
                        eprintln!("jobs.completed.v1 publication failed: {error}");
                    }
                }
            }
            Err(error) => eprintln!("jobs.completed.v1 publisher unavailable: {error}"),
        }
    }
    Ok(())
}

/// Resolve a job whose send outcome is uncertain. The server must be stopped.
fn reconcile(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    let config = load_config(&dir)?;
    let job_id = required(&map, "job-id")?;
    let resolution = match required(&map, "resolution")? {
        "unknown_outcome" => agent_control::ReconciliationResolution::UnknownOutcome,
        "confirmed_delivered" => agent_control::ReconciliationResolution::ConfirmedDelivered,
        "cancelled" => agent_control::ReconciliationResolution::Cancelled,
        _ => return Err("resolution".to_owned()),
    };
    let reason = map.get("reason").map(String::as_str);
    let mut store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    let job = agent_dispatch::reconcile(
        &mut store,
        &config.tenant_id,
        job_id,
        resolution,
        reason,
        now_unix_ms(),
    )
    .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::json!({
            "job_id": job.job_id,
            "state": format!("{:?}", job.state),
        })
    );
    Ok(())
}

fn queue(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    let config = load_config(&dir)?;
    let operation = required(&map, "operation")?.to_owned();
    if !config.operations.contains(&operation) {
        return Err("operation is not registered".to_owned());
    }
    let playbook_version: u32 = map
        .get("playbook-version")
        .map(|value| value.parse().map_err(|_| "playbook_version".to_owned()))
        .transpose()?
        .unwrap_or(1);
    let arguments = match map.get("arguments") {
        Some(raw) => {
            serde_json::from_str::<serde_json::Value>(raw).map_err(|_| "arguments".to_owned())?
        }
        None => serde_json::json!({}),
    };
    if !arguments.is_object() {
        return Err("arguments must be a JSON object".to_owned());
    }
    let arguments_json = serde_json::to_string(&arguments).map_err(|_| "arguments".to_owned())?;
    let parameter_hash = agent_gate::canonical_parameter_hash(&arguments)
        .map_err(|error| error.code().to_owned())?;
    let issuer = issuer(&dir)?;
    let authorizer = Authorizer::new(policy(&config, &issuer)?, issuer);
    let now = now_unix_ms();
    // An explicit identity lets an operator-approved job from the Java facade
    // be queued into the execution plane without inventing a second identity.
    let job_id = map
        .get("job-id")
        .cloned()
        .unwrap_or_else(|| format!("job-{}", now));
    agent_contracts::validate_id(&job_id, "job_id").map_err(|_| "job_id".to_owned())?;
    let request = agent_authorization::AuthorizationRequest::new(
        &config.tenant_id,
        &config.host_id,
        &config.environment,
        &config.agent_id,
        &job_id,
        &operation,
        1,
        parameter_hash,
        playbook_version,
    )
    .map_err(|e| e.to_string())?;
    let grant = authorizer
        .authorize(&request, None, now, GRANT_TTL_MS)
        .map_err(|e| e.to_string())?;
    let mut store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    store
        .create_job_with_arguments(
            &config.tenant_id,
            &config.host_id,
            &config.agent_id,
            &job_id,
            &operation,
            1,
            &request.parameter_hash,
            &arguments_json,
            now,
        )
        .map_err(|e| e.to_string())?;
    store
        .authorize_job(grant, None, now)
        .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::json!({
            "queued": job_id,
            "operation": operation,
            "agent_id": config.agent_id,
            "parameter_hash": request.parameter_hash,
        })
    );
    Ok(())
}

fn show(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let config = load_config(&directory(&map))?;
    println!(
        "{}",
        serde_json::to_string_pretty(&config).map_err(|_| "config".to_owned())?
    );
    Ok(())
}

fn terminal(state: ControlJobState) -> bool {
    matches!(
        state,
        ControlJobState::Succeeded
            | ControlJobState::Failed
            | ControlJobState::Cancelled
            | ControlJobState::UnknownOutcome
    )
}

/// Consume authorized Java jobs and persist them in the local execution store.
///
/// Offsets are committed per record. A replay is idempotent at the store, and a
/// permanently invalid record is logged and skipped so it cannot block the
/// partition forever. Transport failures stop `serve` instead of silently
/// leaving approvals unexecuted.
async fn ingest_authorized_jobs(
    transport: TransportService,
    authorizer: Arc<Authorizer>,
    config: job_ingest::IngestConfig,
    bootstrap: String,
) -> Result<(), String> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set(
            "group.id",
            format!("ops-control-jobs-{}-{}", config.tenant_id, config.agent_id),
        )
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "10000")
        .set("max.poll.interval.ms", "60000")
        .create()
        .map_err(|error| format!("job ingest consumer: {error}"))?;
    consumer
        .subscribe(&[job_ingest::JOBS_REQUESTED_TOPIC])
        .map_err(|error| format!("job ingest subscribe: {error}"))?;
    println!(
        "{}",
        serde_json::json!({
            "job_ingest": "kafka",
            "topic": job_ingest::JOBS_REQUESTED_TOPIC,
            "group": format!("ops-control-jobs-{}-{}", config.tenant_id, config.agent_id),
        })
    );

    loop {
        let message = match consumer.recv().await {
            Ok(message) => message,
            Err(error) => {
                eprintln!("job ingest receive failed: {error}");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let Some(payload) = message.payload() else {
            consumer
                .commit_message(&message, CommitMode::Async)
                .map_err(|error| format!("job ingest commit: {error}"))?;
            continue;
        };
        let result = transport.with_control_store_mut(|store| {
            let event = job_ingest::parse(payload)?;
            job_ingest::ingest(
                store,
                authorizer.as_ref(),
                &config,
                &event,
                now_unix_ms(),
                GRANT_TTL_MS,
            )
        });
        match result {
            Ok(Ok(job_ingest::IngestOutcome::Skipped(reason))) => {
                println!(
                    "{}",
                    serde_json::json!({
                        "job_ingest_skipped": message.key().map(|key| String::from_utf8_lossy(key).into_owned()),
                        "reason": reason,
                    })
                );
            }
            Ok(Ok(outcome)) => {
                println!(
                    "{}",
                    serde_json::json!({
                        "job_ingested": message.key().map(|key| String::from_utf8_lossy(key).into_owned()),
                        "outcome": match outcome {
                            job_ingest::IngestOutcome::Authorized => "authorized",
                            job_ingest::IngestOutcome::Duplicate => "duplicate",
                            job_ingest::IngestOutcome::Skipped(_) => "skipped",
                        },
                    })
                );
            }
            Ok(Err(error)) => {
                // Permanent validation or conflict: record and skip. A replay
                // would fail identically and would otherwise block the topic.
                if !error.is_permanent() {
                    return Err(format!("job ingest failed: {error}"));
                }
                eprintln!(
                    "{}",
                    serde_json::json!({
                        "job_ingest_rejected": message.key().map(|key| String::from_utf8_lossy(key).into_owned()),
                        "code": error.to_string(),
                    })
                );
            }
            Err(error) => return Err(format!("job ingest store: {error}")),
        }
        consumer
            .commit_message(&message, CommitMode::Async)
            .map_err(|error| format!("job ingest commit: {error}"))?;
    }
}

async fn serve(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let dir = directory(&map);
    let config = load_config(&dir)?;
    let wait_results = map.contains_key("wait-results");
    let timeout_seconds: u64 = map
        .get("timeout-seconds")
        .map(|value| value.parse().map_err(|_| "timeout_seconds".to_owned()))
        .transpose()?
        .unwrap_or(60)
        .min(MAX_WAIT_SECONDS);
    let agent_bind: SocketAddr = map
        .get("agent-bind")
        .unwrap_or(&config.agent_bind)
        .parse()
        .map_err(|_| "agent_bind".to_owned())?;

    let issuer = issuer(&dir)?;
    let trusted =
        TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).map_err(|e| e.to_string())?;

    let store = ControlStore::open(dir.join("control.jsonl")).map_err(|e| e.to_string())?;
    let journal = Journal::open(dir.join("journal.jsonl")).map_err(|e| e.to_string())?;
    let ca_pem = read(&dir.join("ca.pem"))?;
    let ca_store =
        CertificateStore::open(dir.join("ca-records.jsonl")).map_err(|e| e.to_string())?;
    let authority = CertificateAuthority::from_pem(&ca_pem, &read(&dir.join("ca.key"))?)
        .map_err(|e| e.to_string())?
        .with_store(ca_store)
        .map_err(|e| e.to_string())?;
    let transport = TransportService::with_control_store(store, journal)
        .require_authorization(GrantVerifier::new(trusted))
        .with_certificate_authority(authority);
    // Optional downstream projection of received service metrics to Kafka.
    // No broker connection is created unless both settings are present.
    let transport = match (
        std::env::var("KAFKA_BOOTSTRAP_SERVERS").ok(),
        std::env::var("SERVICES_METRICS_ENABLED").ok(),
    ) {
        (Some(bootstrap), Some(enabled)) if enabled == "1" && !bootstrap.is_empty() => {
            match agent_kafka::KafkaMetricProducer::new(&bootstrap, "ops-control-metrics") {
                Ok(publisher) => transport.with_metric_publisher(std::sync::Arc::new(publisher)),
                Err(error) => {
                    eprintln!("metric publisher unavailable: {error}");
                    transport
                }
            }
        }
        _ => transport,
    };

    let tls = server_tls_config(
        read(&dir.join("server.pem"))?,
        read(&dir.join("server.key"))?,
        &ca_pem,
    );
    let listener = TcpListener::bind(agent_bind)
        .await
        .map_err(|error| format!("bind {agent_bind}: {error}"))?;
    let local = listener.local_addr().map_err(|error| error.to_string())?;
    let router = tonic::transport::Server::builder()
        .tls_config(tls)
        .map_err(|error| error.to_string())?
        .add_service(server(transport.clone()));
    println!(
        "{}",
        serde_json::json!({
            "serving_agent_transport": local.to_string(),
            "agent_endpoint": config.agent_endpoint,
            "tenant_id": config.tenant_id,
            "agent_id": config.agent_id,
        })
    );
    let server_task = tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    // Read-only ControlApi subset (services and hosts) for the MCP bridge.
    // It is plaintext on loopback and still requires the operator bearer token.
    let api_bind: SocketAddr = config.api_bind.parse().map_err(|_| "api_bind".to_owned())?;
    let operator_token = read(&dir.join("operator.token"))?;
    let api_auth = ApiAuth::new([(config.tenant_id.as_str(), operator_token.trim())])
        .map_err(|error| error.code().to_owned())?;
    let api_service =
        v1::control_api_server::ControlApiServer::new(StoreControlApi::new(transport.clone()))
            .max_decoding_message_size(agent_contracts::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(agent_contracts::MAX_MESSAGE_BYTES);
    let intercepted = tonic::service::interceptor::InterceptedService::new(api_service, api_auth);
    let api_task = tokio::spawn(async move {
        let _ = TonicServer::builder()
            .add_service(intercepted)
            .serve(api_bind)
            .await;
    });
    println!(
        "{}",
        serde_json::json!({"control_api": api_bind.to_string()})
    );

    // Optional Java outbox ingestion. Disabled unless both settings are
    // present, so the local fixture and offline tests need no broker.
    let jobs_bootstrap = match (
        std::env::var("KAFKA_BOOTSTRAP_SERVERS").ok(),
        std::env::var("JOBS_REQUESTED_ENABLED").ok(),
    ) {
        (Some(bootstrap), Some(enabled)) if enabled == "1" && !bootstrap.is_empty() => {
            Some(bootstrap)
        }
        _ => None,
    };
    let job_ingest_config = job_ingest::IngestConfig {
        tenant_id: config.tenant_id.clone(),
        host_id: config.host_id.clone(),
        environment: config.environment.clone(),
        agent_id: config.agent_id.clone(),
        operations: config.operations.clone(),
    };
    let mut job_ingest_task = {
        let policy = policy(&config, &issuer)?;
        let authorizer = Arc::new(Authorizer::new(policy, issuer));
        let ingest_transport = transport.clone();
        Box::pin(async move {
            match jobs_bootstrap {
                Some(bootstrap) => {
                    ingest_authorized_jobs(
                        ingest_transport,
                        authorizer,
                        job_ingest_config,
                        bootstrap,
                    )
                    .await
                }
                None => std::future::pending::<Result<(), String>>().await,
            }
        })
    };

    // Optional Prometheus exposition over the same bounded control store.
    let metrics_server = match map.get("metrics-bind") {
        Some(bind) => Some(
            MetricsHttpServer::start(
                bind.parse().map_err(|_| "metrics_bind".to_owned())?,
                std::sync::Arc::new(StoreMetrics::new(
                    transport.clone(),
                    config.tenant_id.clone(),
                )),
            )
            .map_err(|error| format!("metrics bind: {error}"))?,
        ),
        None => None,
    };
    if let Some(server) = &metrics_server {
        println!(
            "{}",
            serde_json::json!({"metrics_endpoint": server.local_addr().to_string()})
        );
    }

    let mut dispatched: HashSet<String> = HashSet::new();
    let mut interval = tokio::time::interval(Duration::from_millis(DISPATCH_INTERVAL_MS));
    let started = std::time::Instant::now();
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let sessions = transport
                    .connected_session_ids()
                    .map_err(|e| e.to_string())?;
                for session in sessions {
                    let outcomes = transport
                        .dispatch_pending_authorized(&config.tenant_id, &session, now_unix_ms())
                        .await
                        .map_err(|e| e.to_string())?;
                    for outcome in outcomes {
                        if let DispatchOutcome::Dispatched { job_id } = &outcome {
                            dispatched.insert(job_id.clone());
                            println!(
                                "{}",
                                serde_json::json!({"dispatched": job_id, "session": session})
                            );
                        }
                    }
                }
                if wait_results && !dispatched.is_empty() {
                    let all_terminal = dispatched.iter().all(|job_id| {
                        transport
                            .control_job(&config.tenant_id, job_id)
                            .ok()
                            .flatten()
                            .is_some_and(|job| terminal(job.state))
                    });
                    if all_terminal {
                        for job_id in &dispatched {
                            if let Ok(Some(job)) = transport.control_job(&config.tenant_id, job_id) {
                                println!(
                                    "{}",
                                    serde_json::json!({
                                        "job_id": job_id,
                                        "state": format!("{:?}", job.state),
                                    })
                                );
                            }
                        }
                        break;
                    }
                    if started.elapsed() > Duration::from_secs(timeout_seconds) {
                        return Err("timed out waiting for results".to_owned());
                    }
                }
            }
            result = &mut job_ingest_task => {
                return Err(match result {
                    Ok(()) => "job ingest stopped unexpectedly".to_owned(),
                    Err(error) => error,
                });
            }
            _ = tokio::signal::ctrl_c() => {
                println!("{}", serde_json::json!({"shutdown": "signal"}));
                break;
            }
        }
    }
    server_task.abort();
    api_task.abort();
    if let Some(server) = metrics_server {
        server.stop();
    }
    Ok(())
}
