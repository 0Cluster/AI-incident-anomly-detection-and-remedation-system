//! Local, unprivileged node-agent CLI.
//!
//! Modes:
//!
//! - one-shot diagnostics (`--operation`), the original offline path;
//! - `status --config <path>`: validate configuration and print a redacted
//!   summary without opening a network connection;
//! - `serve --config <path>`: connect to the control plane, run assignments
//!   through the local grant gate with bounded results, reconnect with
//!   exponential backoff and jitter, and stop on Ctrl-C/SIGTERM.
//!
//! The agent is unprivileged. It has no privileged operation, no shell, and no
//! LLM/MCP client.

use std::process::ExitCode;
use std::sync::Arc;

use agent_authorization::{GrantVerifier, TrustedKey};
use agent_config::{AgentConfig, ProcessEnv, load_enrollment_token};
use agent_core::AgentRuntime;
use agent_diagnostics::SystemDiagnostics;
use agent_observability::{JsonLogger, LogLevel as EventLevel};
use agent_policy::LocalPolicy;
use agent_protocol::{OperationRequest, OperationStatus, now_unix_ms};
use agent_runner::{AgentRunner, RunnerConfig};
use agent_services::{
    DiscoveryConfig, HealthCheckConfig, HealthCheckKind, HealthStatus, MonitorOptions,
    ServiceMonitor, discover,
};
use agent_transport::client_tls_config;
use serde_json::{Map, Value, json};
use tonic::transport::Channel;

const MAX_OUTPUT_BYTES: usize = 65_536;

enum Command {
    Once(Cli),
    Status {
        config: String,
    },
    Serve {
        config: String,
        max_results: Option<usize>,
        max_sessions: Option<usize>,
    },
    Services {
        proc_root: String,
        max_processes: Option<usize>,
        max_services: Option<usize>,
        pretty: bool,
    },
    Watch {
        interval_ms: Option<usize>,
        ticks: Option<usize>,
        health: Vec<String>,
        pretty: bool,
    },
    Help,
    Version,
}

struct Cli {
    operation: String,
    arguments_raw: String,
    request_id: String,
    pretty: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let command = match parse_command(&args) {
        Ok(command) => command,
        Err(message) => {
            eprintln!("node-agent: {message}");
            eprintln!("run `node-agent --help` for usage");
            return ExitCode::from(2);
        }
    };
    match command {
        Command::Help => {
            print_usage();
            ExitCode::SUCCESS
        }
        Command::Version => {
            println!("node-agent {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Command::Once(cli) => run_once(cli).await,
        Command::Status { config } => run_status(&config),
        Command::Services {
            proc_root,
            max_processes,
            max_services,
            pretty,
        } => run_services(&proc_root, max_processes, max_services, pretty),
        Command::Watch {
            interval_ms,
            ticks,
            health,
            pretty,
        } => run_watch(interval_ms, ticks, &health, pretty),
        Command::Serve {
            config,
            max_results,
            max_sessions,
        } => run_serve(&config, max_results, max_sessions).await,
    }
}

async fn run_once(cli: Cli) -> ExitCode {
    let arguments: Value = serde_json::from_str(&cli.arguments_raw).unwrap_or(Value::Null);
    let request = OperationRequest {
        request_id: cli.request_id,
        operation_id: cli.operation,
        operation_version: 1,
        arguments,
    };

    let runtime = AgentRuntime::new(
        Arc::new(LocalPolicy::default()),
        Arc::new(SystemDiagnostics),
        MAX_OUTPUT_BYTES,
    );
    let result = runtime.execute(request).await;

    let serialized = if cli.pretty {
        serde_json::to_string_pretty(&result)
    } else {
        serde_json::to_string(&result)
    };
    match serialized {
        Ok(json) => println!("{json}"),
        Err(_) => {
            eprintln!("node-agent: result serialization failed");
            return ExitCode::from(3);
        }
    }

    match result.status {
        OperationStatus::Ok => ExitCode::SUCCESS,
        OperationStatus::Denied
        | OperationStatus::InvalidArguments
        | OperationStatus::Unsupported => ExitCode::from(2),
        OperationStatus::Timeout | OperationStatus::Error => ExitCode::from(3),
    }
}

/// Run a bounded ServiceMonitor loop and print one JSON document per tick.
fn run_watch(
    interval_ms: Option<usize>,
    ticks: Option<usize>,
    health_specs: &[String],
    pretty: bool,
) -> ExitCode {
    let interval_ms = interval_ms.unwrap_or(2_000).clamp(1_000, 600_000) as u64;
    let ticks = ticks.unwrap_or(1).clamp(1, 1_000);
    let mut checks = Vec::new();
    for spec in health_specs.iter().take(64) {
        match parse_health_spec(spec) {
            Ok(check) => checks.push(check),
            Err(code) => {
                eprintln!("node-agent: invalid --health ({code}): {spec}");
                return ExitCode::from(2);
            }
        }
    }
    let options = MonitorOptions {
        interval_ms,
        health_checks: checks,
        ..MonitorOptions::default()
    };
    let mut monitor = match ServiceMonitor::new(options) {
        Ok(monitor) => monitor,
        Err(error) => {
            eprintln!("node-agent: {error}");
            return ExitCode::from(2);
        }
    };
    for index in 0..ticks {
        let tick = match monitor.tick() {
            Ok(tick) => tick,
            Err(error) => {
                eprintln!("node-agent: {error}");
                return ExitCode::from(3);
            }
        };
        let document = json!({
            "tick": index,
            "generated_at_unix_ms": tick.inventory.generated_at_unix_ms,
            "processes_scanned": tick.inventory.processes_scanned,
            "truncated": tick.inventory.truncated,
            "services": tick.inventory.instances.iter().map(|instance| json!({
                "service_id": instance.service_id,
                "instance_id": instance.instance_id,
                "pid": instance.pid,
                "executable": instance.executable,
                "listening_ports": instance.listening_ports,
            })).collect::<Vec<Value>>(),
            "containers": tick.inventory.containers.iter().map(|container| json!({
                "container_id": container.container_id,
                "service_id": container.service_id,
                "state": container.state,
            })).collect::<Vec<Value>>(),
            "systemd_units": tick.inventory.systemd_units.iter().map(|unit| json!({
                "unit": unit.unit,
                "state": unit.state,
            })).collect::<Vec<Value>>(),
            "samples": tick.samples.iter().map(|sample| json!({
                "service_id": sample.service_id,
                "instance_id": sample.instance_id,
                "pid": sample.pid,
                "cpu_percent": sample.cpu_percent,
                "rss_kib": sample.rss_kib,
                "threads": sample.threads,
                "fd_count": sample.fd_count,
                "uptime_ms": sample.uptime_ms,
            })).collect::<Vec<Value>>(),
            "changes": tick.changes.iter().map(|change| json!({
                "service_id": change.service_id,
                "instances": change.instances,
                "appeared": change.appeared,
                "disappeared": change.disappeared,
                "restarts": change.restarts,
            })).collect::<Vec<Value>>(),
            "health": tick.health.iter().map(|report| json!({
                "check_id": report.config.check_id,
                "host": report.config.host,
                "port": report.config.port,
                "status": match report.state.status {
                    HealthStatus::Up => "up",
                    HealthStatus::Down => "down",
                    HealthStatus::Unknown => "unknown",
                },
                "consecutive_failures": report.state.consecutive_failures,
                "consecutive_successes": report.state.consecutive_successes,
            })).collect::<Vec<Value>>(),
        });
        let encoded = if pretty {
            serde_json::to_string_pretty(&document)
        } else {
            serde_json::to_string(&document)
        };
        match encoded {
            Ok(line) => println!("{line}"),
            Err(_) => return ExitCode::from(3),
        }
        if index + 1 < ticks {
            std::thread::sleep(std::time::Duration::from_millis(interval_ms));
        }
    }
    ExitCode::SUCCESS
}

/// `tcp:PORT`, `http:PORT[:PATH]`, or `https:PORT[:PATH]` on 127.0.0.1.
fn parse_health_spec(spec: &str) -> Result<HealthCheckConfig, &'static str> {
    let mut parts = spec.splitn(3, ':');
    let kind = parts.next().ok_or("kind")?;
    let port: u16 = parts.next().ok_or("port")?.parse().map_err(|_| "port")?;
    let path = parts.next();
    let (kind, path) = match (kind, path) {
        ("tcp", None) => (HealthCheckKind::Tcp, None),
        ("mysql", None) => (HealthCheckKind::Mysql, None),
        ("redis", None) => (HealthCheckKind::Redis, None),
        ("http", path) => (
            HealthCheckKind::Http {
                path: path.unwrap_or("/").to_owned(),
                expected_status: 200,
            },
            path,
        ),
        ("https", path) => (
            HealthCheckKind::Https {
                path: path.unwrap_or("/").to_owned(),
                expected_status: 200,
            },
            path,
        ),
        _ => return Err("kind"),
    };
    let _ = path;
    let check = HealthCheckConfig {
        check_id: format!("{kind:?}:{port}")
            .to_lowercase()
            .replace(|c: char| !c.is_ascii_alphanumeric(), "-"),
        service_id: format!("endpoint:{port}"),
        host: "127.0.0.1".to_owned(),
        port,
        kind,
        interval_ms: 1_000,
        timeout_ms: 1_000,
        failure_threshold: 2,
        recovery_threshold: 1,
    };
    check.validate().map_err(|_| "invalid")?;
    Ok(check)
}

fn run_services(
    proc_root: &str,
    max_processes: Option<usize>,
    max_services: Option<usize>,
    pretty: bool,
) -> ExitCode {
    let mut config = DiscoveryConfig::with_proc_root(proc_root);
    if let Some(value) = max_processes {
        config.max_processes = value;
    }
    if let Some(value) = max_services {
        config.max_services = value;
    }
    let inventory = match discover(&config) {
        Ok(inventory) => inventory,
        Err(error) => {
            eprintln!("node-agent: {error}");
            return ExitCode::from(3);
        }
    };
    let bytes = match inventory.to_json_bounded() {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("node-agent: {error}");
            return ExitCode::from(3);
        }
    };
    let value: Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => return ExitCode::from(3),
    };
    match if pretty {
        serde_json::to_string_pretty(&value)
    } else {
        serde_json::to_string(&value)
    } {
        Ok(json) => {
            println!("{json}");
            ExitCode::SUCCESS
        }
        Err(_) => ExitCode::from(3),
    }
}

fn run_status(config_path: &str) -> ExitCode {
    let config = match AgentConfig::load(config_path, &ProcessEnv) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("node-agent: {error}");
            return ExitCode::from(2);
        }
    };
    let document = status_document(&config, env!("CARGO_PKG_VERSION"));
    match serde_json::to_string_pretty(&document) {
        Ok(json) => {
            println!("{json}");
            ExitCode::SUCCESS
        }
        Err(_) => ExitCode::from(3),
    }
}

/// Pure status document, testable without a network or a live config.
pub fn status_document(config: &AgentConfig, version: &str) -> Value {
    json!({
        "service": "node-agent",
        "version": version,
        "status": "ok",
        "mode": "local-config",
        "config": config.summary(),
        "operations": [
            "host.cpu.inspect", "host.memory.inspect", "host.disk.inspect",
            "host.filesystem.inspect", "host.network.inspect", "host.uptime.inspect"
        ],
        "privileged_operations": false,
    })
}

async fn run_serve(
    config_path: &str,
    max_results: Option<usize>,
    max_sessions: Option<usize>,
) -> ExitCode {
    let config = match AgentConfig::load(config_path, &ProcessEnv) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("node-agent: {error}");
            return ExitCode::from(2);
        }
    };
    let logger = JsonLogger::stderr(level(config.log_level));
    let token = match load_enrollment_token(&config.enrollment_token_file) {
        Ok(token) => token,
        Err(error) => {
            logger.error(
                "config_invalid",
                Map::from_iter([("code".to_owned(), json!(error.code()))]),
            );
            return ExitCode::from(2);
        }
    };
    let trusted = match TrustedKey::new(
        config.trusted_grant_key_id.clone(),
        config.trusted_grant_public_key_hex.clone(),
    ) {
        Ok(trusted) => trusted,
        Err(_) => {
            logger.error(
                "config_invalid",
                Map::from_iter([("code".to_owned(), json!("config_invalid_field"))]),
            );
            return ExitCode::from(2);
        }
    };
    let material = match read_tls_material(&config) {
        Ok(material) => material,
        Err(()) => {
            logger.error(
                "tls_material_unavailable",
                Map::from_iter([("code".to_owned(), json!("tls_material_unavailable"))]),
            );
            return ExitCode::from(2);
        }
    };
    let log_sources = match config
        .log_sources_path
        .as_deref()
        .map(|path| agent_services::load_log_sources(std::path::Path::new(path)))
        .transpose()
    {
        Ok(sources) => sources.unwrap_or_default(),
        Err(error) => {
            logger.error(
                "log_sources_invalid",
                Map::from_iter([("code".to_owned(), json!(error.code()))]),
            );
            return ExitCode::from(2);
        }
    };
    let domain = match endpoint_host(&config.control_endpoint) {
        Some(domain) => domain,
        None => {
            logger.error(
                "config_invalid",
                Map::from_iter([("code".to_owned(), json!("config_invalid_field"))]),
            );
            return ExitCode::from(2);
        }
    };
    let tls = client_tls_config(
        material.ca,
        material.certificate,
        material.private_key,
        &domain,
    );
    let endpoint = match Channel::from_shared(config.control_endpoint.clone()) {
        Ok(endpoint) => endpoint,
        Err(_) => return ExitCode::from(2),
    };
    let endpoint = match endpoint.tls_config(tls) {
        Ok(endpoint) => endpoint,
        Err(_) => return ExitCode::from(2),
    };

    let mut attempt = 0u32;
    let mut sessions = 0usize;
    let results_per_session = max_results.unwrap_or(config.max_results_per_session);
    loop {
        if max_sessions.is_some_and(|limit| sessions >= limit) {
            return ExitCode::SUCCESS;
        }
        let channel = tokio::select! {
            _ = shutdown_signal() => {
                logger.info("shutdown_requested", Map::new());
                return ExitCode::SUCCESS;
            }
            connected = endpoint.connect() => match connected {
                Ok(channel) => channel,
                Err(error) => {
                    attempt = attempt.saturating_add(1);
                    let delay = config.reconnect_delay(attempt);
                    logger.warn(
                        "connect_failed",
                        Map::from_iter([
                            ("code".to_owned(), json!("transport_connect_failed")),
                            ("attempt".to_owned(), json!(attempt)),
                            ("retry_in_ms".to_owned(), json!(delay.as_millis() as u64)),
                            ("error".to_owned(), json!(error.to_string())),
                        ]),
                    );
                    tokio::select! {
                        _ = shutdown_signal() => return ExitCode::SUCCESS,
                        _ = tokio::time::sleep(delay) => {}
                    }
                    continue;
                }
            }
        };

        let runtime = AgentRuntime::new(
            Arc::new(LocalPolicy::default()),
            Arc::new(SystemDiagnostics),
            MAX_OUTPUT_BYTES,
        );
        let mut runner = AgentRunner::new(
            RunnerConfig::new(
                config.tenant_id.clone(),
                config.host_id.clone(),
                config.environment.clone(),
                config.agent_id.clone(),
                config
                    .diagnostics
                    .iter()
                    .chain(config.helper_operations.iter())
                    .cloned()
                    .collect(),
                token.expose_secret(),
                format!("serve-{}", now_unix_ms()),
            ),
            GrantVerifier::new(trusted.clone()),
            runtime,
        );
        if config.service_reporting {
            runner = runner.with_service_reporting(agent_services::DiscoveryConfig::default());
        }
        if !log_sources.is_empty() {
            runner = runner.with_service_logs(log_sources.clone());
        }
        if let Some(socket) = &config.helper_socket {
            // Mutating operations are forwarded to the privileged helper; the
            // unprivileged agent never executes them itself.
            runner = runner.with_helper_socket(socket);
        }
        logger.info(
            "session_connecting",
            Map::from_iter([
                ("agent_id".to_owned(), json!(config.agent_id)),
                ("attempt".to_owned(), json!(attempt)),
            ]),
        );
        tokio::select! {
            _ = shutdown_signal() => {
                logger.info("shutdown_requested", Map::new());
                return ExitCode::SUCCESS;
            }
            outcome = runner.run(channel, results_per_session) => match outcome {
                Ok(summary) => {
                    attempt = 0;
                    sessions += 1;
                    logger.info(
                        "session_complete",
                        Map::from_iter([
                            ("session_id".to_owned(), json!(summary.session_id)),
                            ("results_accepted".to_owned(), json!(summary.results_accepted)),
                        ]),
                    );
                }
                Err(error) => {
                    attempt = attempt.saturating_add(1);
                    let delay = config.reconnect_delay(attempt);
                    logger.warn(
                        "session_failed",
                        Map::from_iter([
                            ("code".to_owned(), json!("session_failed")),
                            ("attempt".to_owned(), json!(attempt)),
                            ("retry_in_ms".to_owned(), json!(delay.as_millis() as u64)),
                            ("error".to_owned(), json!(error.to_string())),
                        ]),
                    );
                    tokio::select! {
                        _ = shutdown_signal() => return ExitCode::SUCCESS,
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

/// CA certificate, client certificate, and client private key PEMs.
struct TlsMaterial {
    ca: Vec<u8>,
    certificate: Vec<u8>,
    private_key: Vec<u8>,
}

fn read_tls_material(config: &AgentConfig) -> Result<TlsMaterial, ()> {
    let ca = std::fs::read(&config.ca_file).map_err(|_| ())?;
    let certificate = std::fs::read(&config.certificate_file).map_err(|_| ())?;
    let private_key = std::fs::read(&config.private_key_file).map_err(|_| ())?;
    if ca.is_empty() || certificate.is_empty() || private_key.is_empty() {
        return Err(());
    }
    Ok(TlsMaterial {
        ca,
        certificate,
        private_key,
    })
}

/// Extract the TLS domain name from an `https://host[:port][/path]` endpoint.
pub fn endpoint_host(endpoint: &str) -> Option<String> {
    let rest = endpoint.strip_prefix("https://")?;
    let authority = rest.split('/').next()?;
    if authority.is_empty() {
        return None;
    }
    let host = if let Some(inner) = authority.strip_prefix('[') {
        inner.split(']').next()?
    } else {
        authority.split(':').next()?
    };
    if host.is_empty() {
        None
    } else {
        Some(host.to_owned())
    }
}

fn level(level: agent_config::LogLevel) -> EventLevel {
    match level {
        agent_config::LogLevel::Debug => EventLevel::Debug,
        agent_config::LogLevel::Info => EventLevel::Info,
        agent_config::LogLevel::Warn => EventLevel::Warn,
        agent_config::LogLevel::Error => EventLevel::Error,
    }
}

fn parse_command(args: &[String]) -> Result<Command, String> {
    if args.is_empty() {
        return Ok(Command::Help);
    }
    match args[0].as_str() {
        "--help" | "-h" | "help" => Ok(Command::Help),
        "--version" | "-V" | "version" => Ok(Command::Version),
        "status" => Ok(Command::Status {
            config: option_value(args, "--config")?.to_owned(),
        }),
        "services" => Ok(Command::Services {
            proc_root: args
                .iter()
                .position(|arg| arg == "--root")
                .and_then(|index| args.get(index + 1))
                .cloned()
                .unwrap_or_else(|| "/proc".to_owned()),
            max_processes: optional_number(args, "--max-processes")?,
            max_services: optional_number(args, "--max-services")?,
            pretty: args.iter().any(|arg| arg == "--pretty"),
        }),
        "watch" => {
            let mut health = Vec::new();
            let mut index = 0;
            while index < args.len() {
                if args[index] == "--health" {
                    let value = args.get(index + 1).ok_or("--health requires a value")?;
                    health.push(value.clone());
                    index += 2;
                } else {
                    index += 1;
                }
            }
            Ok(Command::Watch {
                interval_ms: optional_number(args, "--interval-ms")?,
                ticks: optional_number(args, "--ticks")?,
                health,
                pretty: args.iter().any(|arg| arg == "--pretty"),
            })
        }
        "serve" => Ok(Command::Serve {
            config: option_value(args, "--config")?.to_owned(),
            max_results: optional_number(args, "--max-results")?,
            max_sessions: optional_number(args, "--max-sessions")?,
        }),
        _ => Ok(Command::Once(parse_args(args)?)),
    }
}

fn option_value<'a>(args: &'a [String], name: &str) -> Result<&'a str, String> {
    let index = args
        .iter()
        .position(|arg| arg == name)
        .ok_or_else(|| format!("{name} is required"))?;
    args.get(index + 1)
        .map(String::as_str)
        .ok_or_else(|| format!("{name} requires a value"))
}

fn optional_number(args: &[String], name: &str) -> Result<Option<usize>, String> {
    let Some(index) = args.iter().position(|arg| arg == name) else {
        return Ok(None);
    };
    let value = args
        .get(index + 1)
        .ok_or_else(|| format!("{name} requires a value"))?;
    value
        .parse::<usize>()
        .map(Some)
        .map_err(|_| format!("{name} must be a positive integer"))
}

fn parse_args(args: &[String]) -> Result<Cli, String> {
    let mut operation = None;
    let mut arguments_raw = "{}".to_owned();
    let mut request_id = None;
    let mut pretty = false;
    let mut index = 0;

    while index < args.len() {
        match args[index].as_str() {
            "--operation" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--operation requires a value".to_owned())?;
                operation = Some(value.clone());
            }
            "--arguments" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--arguments requires a value".to_owned())?;
                arguments_raw = value.clone();
            }
            "--request-id" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--request-id requires a value".to_owned())?;
                request_id = Some(value.clone());
            }
            "--pretty" => pretty = true,
            unknown => return Err(format!("unknown argument: {unknown}")),
        }
        index += 1;
    }

    let operation = operation.ok_or_else(|| "--operation is required".to_owned())?;
    Ok(Cli {
        operation,
        arguments_raw,
        request_id: request_id.unwrap_or_else(|| format!("local-{}", now_unix_ms())),
        pretty,
    })
}

fn print_usage() {
    println!(
        "node-agent {}\n\
         \n\
         Usage:\n\
           node-agent --operation <operation-id> [--arguments <json>] [--request-id <id>] [--pretty]\n\
           node-agent status --config <path>\n\
           node-agent services [--root /proc] [--max-processes N] [--max-services N] [--pretty]\n\
           node-agent watch [--interval-ms N] [--ticks N] [--health tcp:PORT|http:PORT[:PATH]] [--pretty]\n\
           node-agent serve --config <path> [--max-results <n>] [--max-sessions <n>]\n\
         \n\
         Registered R0 operations:\n\
           host.cpu.inspect\n\
           host.memory.inspect\n\
           host.disk.inspect\n\
           host.filesystem.inspect\n\
           host.network.inspect\n\
           host.uptime.inspect\n\
         \n\
         `services` performs read-only /proc discovery, grouping processes by\n\
         cgroup unit or container, with bounded output. The agent is\n\
         unprivileged and accepts no shell or SQL command.\n\
         `serve` uses the control-plane endpoint, TLS files, enrollment token\n\
         file, and trusted grant key from the configuration document.\n\
         OPS_AGENT_<FIELD> environment variables override allowlisted fields.",
        env!("CARGO_PKG_VERSION")
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn the_one_shot_mode_is_unchanged() {
        match parse_command(&args(&[
            "--operation",
            "host.memory.inspect",
            "--request-id",
            "req-1",
            "--pretty",
        ]))
        .expect("parse")
        {
            Command::Once(cli) => {
                assert_eq!(cli.operation, "host.memory.inspect");
                assert_eq!(cli.request_id, "req-1");
                assert!(cli.pretty);
            }
            _ => panic!("expected one-shot mode"),
        }
        assert!(parse_command(&args(&["--operation"])).is_err());
        assert!(parse_command(&args(&["--unknown"])).is_err());
    }

    #[test]
    fn status_and_serve_parse_their_bounded_options() {
        match parse_command(&args(&["status", "--config", "/etc/ops-agent/agent.json"]))
            .expect("status")
        {
            Command::Status { config } => assert_eq!(config, "/etc/ops-agent/agent.json"),
            _ => panic!("expected status"),
        }
        match parse_command(&args(&[
            "serve",
            "--config",
            "agent.json",
            "--max-results",
            "5",
            "--max-sessions",
            "2",
        ]))
        .expect("serve")
        {
            Command::Serve {
                max_results,
                max_sessions,
                ..
            } => {
                assert_eq!(max_results, Some(5));
                assert_eq!(max_sessions, Some(2));
            }
            _ => panic!("expected serve"),
        }
        assert!(parse_command(&args(&["serve"])).is_err());
        assert!(parse_command(&args(&["serve", "--config", "x", "--max-results", "x"])).is_err());
    }

    #[test]
    fn endpoint_hosts_are_extracted_without_a_url_parser() {
        assert_eq!(
            endpoint_host("https://control.example.invalid:7443").as_deref(),
            Some("control.example.invalid")
        );
        assert_eq!(
            endpoint_host("https://control.example/api").as_deref(),
            Some("control.example")
        );
        assert_eq!(endpoint_host("https://[::1]:7443").as_deref(), Some("::1"));
        assert_eq!(endpoint_host("http://control.example"), None);
        assert_eq!(endpoint_host("https://"), None);
    }

    #[test]
    fn the_status_document_contains_no_secret() {
        // Built through the public config type from a temp file.
        let dir = std::env::temp_dir().join(format!("node-agent-status-{}", now_unix_ms()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("agent.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&json!({
                "schema_version": 1,
                "agent_id": "agent-1",
                "tenant_id": "tenant-a",
                "host_id": "host-1",
                "environment": "prod",
                "control_endpoint": "https://control.example.invalid:7443",
                "ca_file": "/etc/ops-agent/ca.pem",
                "certificate_file": "/etc/ops-agent/agent.pem",
                "private_key_file": "/etc/ops-agent/agent.key",
                "enrollment_token_file": "/etc/ops-agent/enrollment.token",
                "trusted_grant_key_id": "key-1",
                "trusted_grant_public_key_hex": "ab".repeat(32),
                "max_concurrent_jobs": 2,
                "max_results_per_session": 10,
                "heartbeat_interval_ms": 5000,
                "reconnect_initial_ms": 500,
                "reconnect_max_ms": 30000,
                "log_level": "info",
                "diagnostics": ["host.memory.inspect"]
            }))
            .expect("json"),
        )
        .expect("write");
        let config = AgentConfig::load(&path, &std::collections::BTreeMap::new()).expect("load");
        let document = status_document(&config, "test");
        assert_eq!(document["status"], json!("ok"));
        assert_eq!(document["privileged_operations"], json!(false));
        assert_eq!(document["config"]["agent_id"], json!("agent-1"));
        assert!(!document.to_string().contains("enr_"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
