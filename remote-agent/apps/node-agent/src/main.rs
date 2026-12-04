//! Local, unprivileged node-agent CLI for the first remote-operations slice.
//!
//! This binary does not open a network listener, enroll, or execute privileged
//! operations. It is the bounded R0 diagnostics core that a future gRPC/mTLS
//! transport will call.

use std::process::ExitCode;
use std::sync::Arc;

use agent_core::AgentRuntime;
use agent_diagnostics::SystemDiagnostics;
use agent_policy::LocalPolicy;
use agent_protocol::{OperationRequest, OperationStatus, now_unix_ms};
use serde_json::Value;

const MAX_OUTPUT_BYTES: usize = 65_536;

struct Cli {
    operation: String,
    arguments_raw: String,
    request_id: String,
    pretty: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print_usage();
        return ExitCode::SUCCESS;
    }
    if args.iter().any(|arg| arg == "--version" || arg == "-V") {
        println!("node-agent {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }

    let cli = match parse_args(&args) {
        Ok(cli) => cli,
        Err(message) => {
            eprintln!("node-agent: {message}");
            eprintln!("run `node-agent --help` for usage");
            return ExitCode::from(2);
        }
    };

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
         \n\
         Registered R0 operations:\n\
           host.cpu.inspect\n\
           host.memory.inspect\n\
           host.disk.inspect\n\
           host.filesystem.inspect\n\
           host.network.inspect\n\
           host.uptime.inspect\n\
         \n\
         The agent is unprivileged, offline, and accepts no shell or SQL command.",
        env!("CARGO_PKG_VERSION")
    );
}
