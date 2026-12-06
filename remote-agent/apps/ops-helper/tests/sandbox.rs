//! Runs the real sandbox in a subprocess and checks its denials.
//!
//! This exercises Landlock, seccomp, and the capability drop as an ordinary
//! user. It is not a host-root privilege-separation test.

use std::path::PathBuf;
use std::process::Command;

#[test]
fn sandbox_denies_writes_exec_sockets_and_forks_while_allowing_reads() {
    let directory: PathBuf = std::env::temp_dir().join(format!(
        "ops-helper-sandbox-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&directory).expect("dir");

    let output = Command::new(env!("CARGO_BIN_EXE_ops-helper"))
        .arg("sandbox-check")
        .arg("--dir")
        .arg(&directory)
        .output()
        .expect("spawn ops-helper");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let _ = std::fs::remove_dir_all(&directory);

    assert!(
        output.status.success(),
        "sandbox-check failed\nstdout: {stdout}\nstderr: {stderr}"
    );
    let report: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("sandbox report is JSON");
    assert_eq!(report["seccomp_installed"], true);
    assert_eq!(report["capabilities_dropped"], true);
    assert!(report["landlock_abi"].as_u64().unwrap_or(0) >= 1);
    for check in [
        "allowed_read",
        "outside_read_denied",
        "write_denied",
        "proc_read",
        "exec_denied",
        "socket_denied",
        "fork_denied",
    ] {
        assert_eq!(report["checks"][check], true, "check {check}: {report}");
    }
}
