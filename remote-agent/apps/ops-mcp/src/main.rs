//! Stdio MCP gateway for read-only operator control-plane access.
//!
//! One JSON-RPC request per input line, one response per output line. The
//! bearer token is read once from a `0600` file and the endpoint must be
//! loopback, so the token is never sent in cleartext over a network.
//!
//! ```text
//! ops-mcp --endpoint http://127.0.0.1:7444 --token-file ~/ops-control/operator.token
//! ```

use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use agent_mcp::McpGateway;
use tonic::transport::Channel;

const MAX_LINE_BYTES: usize = 1024 * 1024;
const MAX_TOKEN_BYTES: usize = 512;

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => return ExitCode::FAILURE,
    };
    match runtime.block_on(run()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ops-mcp: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Read one line, stopping at the bound instead of buffering without limit.
fn read_bounded_line(reader: &mut impl BufRead, line: &mut Vec<u8>) -> Result<usize, String> {
    let mut total = 0;
    loop {
        let available = match reader.fill_buf() {
            Ok(buffer) => buffer,
            Err(_) => return Err("stdin read failed".to_owned()),
        };
        if available.is_empty() {
            return Ok(total);
        }
        let take = available.len().min(MAX_LINE_BYTES + 1 - total).min(
            available
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(available.len(), |position| position + 1),
        );
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        total += take;
        if line.ends_with(b"\n") || total > MAX_LINE_BYTES {
            return Ok(total);
        }
    }
}

async fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().collect();
    let mut endpoint = "http://127.0.0.1:7444".to_owned();
    let mut token_file: Option<PathBuf> = None;
    let mut tenant = "tenant-a".to_owned();
    let mut index = 1;
    while index < args.len() {
        let value = args.get(index + 1).ok_or("flag_value")?.clone();
        match args[index].as_str() {
            "--endpoint" => endpoint = value,
            "--token-file" => token_file = Some(PathBuf::from(value)),
            "--tenant" => tenant = value,
            other => return Err(format!("unknown flag: {other}")),
        }
        index += 2;
    }
    let parsed = endpoint
        .strip_prefix("http://")
        .ok_or("endpoint must be http:// on loopback")?;
    let host = parsed.split([':', '/']).next().unwrap_or("");
    if !matches!(host, "127.0.0.1" | "localhost" | "[::1]" | "::1") {
        return Err("endpoint must be loopback".to_owned());
    }
    let token_path = token_file.ok_or("--token-file is required")?;
    let metadata = std::fs::metadata(&token_path).map_err(|_| "token file is unreadable")?;
    if !metadata.is_file() || metadata.len() > MAX_TOKEN_BYTES as u64 {
        return Err("token file is invalid".to_owned());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err("token file must not be group/world readable".to_owned());
        }
    }
    let token = std::fs::read_to_string(&token_path)
        .map_err(|_| "token file is unreadable")?
        .trim()
        .to_owned();
    if !token.starts_with("ctl_") || token.len() > MAX_TOKEN_BYTES {
        return Err("token file is invalid".to_owned());
    }

    let channel = Channel::from_shared(endpoint)
        .map_err(|_| "endpoint is invalid")?
        .connect()
        .await
        .map_err(|_| "control API is unreachable")?;
    let gateway = McpGateway::new(
        agent_control_api::v1::control_api_client::ControlApiClient::new(channel),
        token,
        tenant,
    );

    let stdin = std::io::stdin();
    let mut reader = stdin.lock();
    let stdout = std::io::stdout();
    let mut writer = stdout.lock();
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = read_bounded_line(&mut reader, &mut line)?;
        if read == 0 {
            break;
        }
        if line.len() > MAX_LINE_BYTES {
            let response = serde_json::json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": {"code": -32600, "message": "mcp_line_too_large"},
            });
            writeln!(writer, "{response}").map_err(|_| "stdout write failed")?;
            writer.flush().map_err(|_| "stdout write failed")?;
            continue;
        }
        let text = String::from_utf8_lossy(&line);
        let response = gateway.handle_line(text.trim_end()).await;
        writeln!(writer, "{response}").map_err(|_| "stdout write failed")?;
        writer.flush().map_err(|_| "stdout write failed")?;
    }
    Ok(())
}
