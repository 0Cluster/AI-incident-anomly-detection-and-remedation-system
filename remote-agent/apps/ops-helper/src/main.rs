//! Socket-activated privileged helper.
//!
//! Run as root (or in a user namespace for testing), one connection per
//! process invocation:
//!
//! ```text
//! ops-helper serve --socket /run/ops-helper/helper.sock --audit /var/log/ops-helper/audit.jsonl \
//!   --allowed-uid 1000 --trusted-key-id KEY --trusted-key-hex HEX
//! ops-helper sandbox-check --dir /tmp/check
//! ```
//!
//! The helper verifies the peer UID, verifies the signed grant and parameter
//! hash, installs its sandbox, executes one allowlisted backend, and appends a
//! hash-chained audit record. Read operations use the unprivileged read-only
//! profile. The only mutating operation, `service.restart`, is restricted to an
//! exact unit allowlist configured at start and executes the configured
//! `systemctl` binary directly, never through a shell. The helper never accepts
//! a command, path, or SQL fragment.
//!
//! `sandbox-check` exists so the sandbox can be exercised unprivileged. A
//! user-namespace result is not proof of host-root privilege separation.

use std::collections::BTreeMap;
use std::os::fd::FromRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::process::ExitCode;

use agent_authorization::{GrantVerifier, TrustedKey};
use agent_helper::{
    FileAuditSink, HelperServer,
    host_backend::HostDiagnosticsBackend,
    sandbox,
    service_control::{SERVICE_CONTROL_READ_PATHS, ServiceControlBackend},
};
use agent_protocol::OperationId;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("serve") => match serve(&args[2..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(code) => {
                eprintln!("ops-helper: {code}");
                ExitCode::FAILURE
            }
        },
        Some("sandbox-check") => match sandbox_check(&args[2..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(code) => {
                eprintln!("ops-helper sandbox-check: {code}");
                ExitCode::FAILURE
            }
        },
        _ => {
            eprintln!("usage: ops-helper <serve|sandbox-check> [options]");
            ExitCode::from(2)
        }
    }
}

fn options(args: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    let mut iterator = args.iter();
    while let Some(flag) = iterator.next() {
        let key = flag.strip_prefix("--").ok_or("flag_prefix")?;
        let value = iterator.next().ok_or("flag_value")?;
        if map.insert(key.to_owned(), value.clone()).is_some() {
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

/// Parse the exact restart allowlist. An absent or empty value denies every
/// restart; it never means "all units".
fn parse_allowed_units(value: Option<&String>) -> Result<Vec<String>, String> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let mut units = Vec::new();
    for unit in value.split(',') {
        let unit = unit.trim();
        if unit.is_empty() {
            continue;
        }
        agent_protocol::validate_unit_name(unit).map_err(|_| "allow_restart_units".to_owned())?;
        if !units.iter().any(|existing: &String| existing == unit) {
            units.push(unit.to_owned());
        }
    }
    if units.len() > agent_helper::service_control::MAX_ALLOWED_UNITS {
        return Err("allow_restart_units".to_owned());
    }
    Ok(units)
}

fn serve(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let audit = PathBuf::from(required(&map, "audit")?);
    let allowed_uid = match (map.get("allowed-uid"), map.get("allowed-user")) {
        (Some(uid), None) => uid.parse().map_err(|_| "allowed_uid".to_owned())?,
        (None, Some(user)) => uid_of_user(user)?,
        _ => return Err("allowed_uid".to_owned()),
    };
    let trusted = TrustedKey::new(
        required(&map, "trusted-key-id")?,
        required(&map, "trusted-key-hex")?,
    )
    .map_err(|_| "trusted_key".to_owned())?;
    let max_source_bytes: usize = map
        .get("max-source-bytes")
        .map(|value| value.parse().map_err(|_| "max_source_bytes".to_owned()))
        .transpose()?
        .unwrap_or(16 * 1024);

    let read_backend =
        HostDiagnosticsBackend::new(max_source_bytes).map_err(|error| error.code().to_owned())?;
    let allowed_units = parse_allowed_units(map.get("allow-restart-units"))?;
    let systemctl = PathBuf::from(
        map.get("systemctl")
            .map(String::as_str)
            .unwrap_or("/usr/bin/systemctl"),
    );
    let restart_timeout_ms: u64 = map
        .get("restart-timeout-ms")
        .map(|value| value.parse().map_err(|_| "restart_timeout_ms".to_owned()))
        .transpose()?
        .unwrap_or(30_000);
    let sandbox_systemctl = systemctl.clone();
    let mut backend = ServiceControlBackend::with_systemctl(
        read_backend,
        allowed_units,
        systemctl,
        restart_timeout_ms,
    )
    .map_err(|error| error.code().to_owned())?;
    let sink = FileAuditSink::open(&audit).map_err(|error| error.code().to_owned())?;
    // Explicit bind, or the systemd-activated listener on fd 3.
    let (listener, socket_path) = match map.get("socket") {
        Some(socket) => {
            let path = PathBuf::from(socket);
            if path.exists() {
                std::fs::remove_file(&path).map_err(|_| "socket".to_owned())?;
            }
            let listener = UnixListener::bind(&path).map_err(|_| "socket".to_owned())?;
            (listener, Some(path))
        }
        None => {
            let listen_pid: i32 = std::env::var("LISTEN_PID")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            let listen_fds: i32 = std::env::var("LISTEN_FDS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            if listen_pid != std::process::id() as i32 || listen_fds != 1 {
                return Err("socket".to_owned());
            }
            // SAFETY: systemd guarantees fd 3 is an inherited listening
            // socket when LISTEN_FDS=1 and LISTEN_PID matches.
            (unsafe { UnixListener::from_raw_fd(3) }, None)
        }
    };
    let mut server = HelperServer::from_listener(
        listener,
        socket_path.clone(),
        allowed_uid,
        GrantVerifier::new(trusted),
    )
    .with_audit_sink(Box::new(sink))
    .with_prepare_hook(Box::new(move |operation| {
        let config = if operation == OperationId::ServiceRestart {
            let reads = SERVICE_CONTROL_READ_PATHS
                .iter()
                .map(PathBuf::from)
                .collect::<Vec<_>>();
            sandbox::SandboxConfig::service_control(sandbox_systemctl.clone(), reads)?
        } else {
            sandbox::SandboxConfig::new(host_backend_read_paths().into_iter().map(PathBuf::from))?
        };
        Ok(sandbox::apply(&config)?)
    }));

    // The agent connects to this socket; only its group may. Socket-activated
    // deployments get these permissions from the socket unit instead.
    if let Some(socket) = &socket_path {
        std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o660))
            .map_err(|_| "socket_permissions".to_owned())?;
    }

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);
    let audit = server
        .accept_and_serve(&mut backend, now_ms)
        .map_err(|error| error.code().to_owned())?;
    println!(
        "{}",
        serde_json::json!({
            "request_id": audit.request_id,
            "operation_id": audit.operation_id,
            "status": audit.status,
            "verification": audit.verification,
            "error_code": audit.error_code,
        })
    );
    Ok(())
}

/// Resolve a user name through the system account database. No shell.
fn uid_of_user(user: &str) -> Result<u32, String> {
    if user.is_empty()
        || user.len() > 64
        || !user.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '_' | '-' | '.')
        })
    {
        return Err("allowed_user".to_owned());
    }
    let name = std::ffi::CString::new(user).map_err(|_| "allowed_user".to_owned())?;
    // SAFETY: getpwnam reads the account database; the returned pointer is
    // only dereferenced immediately and copied out.
    let entry = unsafe { libc::getpwnam(name.as_ptr()) };
    if entry.is_null() {
        return Err("allowed_user".to_owned());
    }
    // SAFETY: non-null entry from getpwnam; pw_uid is a plain field.
    Ok(unsafe { (*entry).pw_uid })
}

fn host_backend_read_paths() -> Vec<&'static str> {
    agent_helper::host_backend::READ_PATHS.to_vec()
}

/// Apply the real sandbox and check that allowed reads work while writes,
/// outside reads, exec, sockets, and forks are denied.
fn sandbox_check(args: &[String]) -> Result<(), String> {
    let map = options(args)?;
    let directory = PathBuf::from(required(&map, "dir")?);
    let profile = map
        .get("profile")
        .map(String::as_str)
        .unwrap_or("read-only");
    let binary = PathBuf::from(map.get("binary").map(String::as_str).unwrap_or("/bin/true"));
    std::fs::create_dir_all(&directory).map_err(|_| "dir".to_owned())?;
    let allowed = directory.join("allowed.txt");
    std::fs::write(&allowed, b"readable\n").map_err(|_| "fixture".to_owned())?;
    let forbidden = directory
        .parent()
        .map(|parent| parent.join("forbidden-outside.txt"))
        .ok_or("fixture_parent")?;
    std::fs::write(&forbidden, b"secret\n").map_err(|_| "fixture".to_owned())?;

    // A listener that exists before the sandbox proves the TCP check below
    // fails because of Landlock, not because nothing was listening.
    let tcp_listener = if profile == "service-control" {
        Some(std::net::TcpListener::bind("127.0.0.1:0").map_err(|_| "tcp_fixture".to_owned())?)
    } else {
        None
    };

    let mut read_paths = vec![directory.clone()];
    read_paths.extend(host_backend_read_paths().into_iter().map(PathBuf::from));
    let config = match profile {
        "read-only" => {
            sandbox::SandboxConfig::new(read_paths).map_err(|error| error.code().to_owned())?
        }
        "service-control" => {
            // The configured binary must be under a readable directory for
            // the dynamic loader, so add the usual library roots.
            read_paths.extend(
                [
                    "/usr", "/lib", "/lib64", "/etc", "/run", "/proc", "/dev", "/sys",
                ]
                .into_iter()
                .map(PathBuf::from),
            );
            sandbox::SandboxConfig::service_control(binary.clone(), read_paths)
                .map_err(|error| error.code().to_owned())?
        }
        _ => return Err("profile".to_owned()),
    };
    let report = sandbox::apply(&config).map_err(|error| error.code().to_owned())?;

    let mut results = BTreeMap::new();
    results.insert("allowed_read", std::fs::read_to_string(&allowed).is_ok());
    results.insert(
        "outside_read_denied",
        std::fs::read_to_string(&forbidden).is_err(),
    );
    results.insert(
        "write_denied",
        std::fs::write(directory.join("written.txt"), b"x").is_err(),
    );
    results.insert("proc_read", std::fs::read_to_string("/proc/uptime").is_ok());
    if profile == "service-control" {
        // The configured fixed binary may run; any other binary may not.
        // Inherited descriptors avoid opening /dev/null, which a write-free
        // Landlock sandbox denies.
        results.insert(
            "allowed_spawn_succeeds",
            std::process::Command::new(&binary)
                .stdout(std::process::Stdio::inherit())
                .stderr(std::process::Stdio::inherit())
                .status()
                .is_ok_and(|status| status.success()),
        );
        results.insert(
            "other_spawn_denied",
            std::process::Command::new("/bin/false").status().is_err(),
        );
        // TCP is denied by Landlock while AF_UNIX stays usable for systemd.
        let address = tcp_listener
            .as_ref()
            .and_then(|listener| listener.local_addr().ok())
            .ok_or("tcp_fixture")?;
        let tcp_denied =
            std::net::TcpStream::connect_timeout(&address, std::time::Duration::from_millis(500))
                .is_err();
        results.insert("tcp_connect_denied", tcp_denied);
    } else {
        // SAFETY: these raw calls either fail (expected) or, for execve, never
        // return. No Rust destructor runs after a successful exec.
        let exec_denied = unsafe {
            libc::execve(c"/bin/true".as_ptr(), std::ptr::null(), std::ptr::null()) == -1
                && std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
        };
        results.insert("exec_denied", exec_denied);
        // SAFETY: creating a socket has no memory-safety preconditions.
        let socket_denied = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) == -1 };
        results.insert("socket_denied", socket_denied);
        // SAFETY: fork is attempted only to prove it is denied; no child exists
        // when the sandbox is working.
        let fork_denied = unsafe { libc::fork() == -1 };
        results.insert("fork_denied", fork_denied);
    }

    let _ = std::fs::remove_file(&forbidden);
    println!(
        "{}",
        serde_json::json!({
            "landlock_abi": report.landlock_abi,
            "seccomp_installed": report.seccomp_installed,
            "capabilities_dropped": report.capabilities_dropped,
            "profile": profile,
            "checks": results,
        })
    );
    if results.values().all(|passed| *passed) {
        Ok(())
    } else {
        Err("sandbox_check_failed".to_owned())
    }
}
