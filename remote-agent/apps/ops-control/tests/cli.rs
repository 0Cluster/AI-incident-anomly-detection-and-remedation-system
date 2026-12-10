//! CLI-level tests for `ops-control` bootstrap and job queueing.
//!
//! These run the real binary. The full agent round trip is documented in
//! `docs/ACCEPTANCE.md` because it needs the separate `node-agent` binary.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use agent_control::ControlStore;

fn binary() -> &'static str {
    env!("CARGO_BIN_EXE_ops-control")
}

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "ops-control-cli-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&path).expect("temp dir");
    path
}

fn run(args: &[&str]) -> (bool, String, String) {
    let output = Command::new(binary())
        .args(args)
        .output()
        .expect("run ops-control");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path)
        .expect("metadata")
        .permissions()
        .mode()
        & 0o777
}

#[test]
fn init_queue_and_show_work_end_to_end() {
    let dir = temp_dir("init");
    let root = dir.to_str().expect("utf8");
    let (ok, stdout, stderr) = run(&[
        "init",
        "--dir",
        root,
        "--tenant",
        "tenant-a",
        "--host",
        "host-1",
        "--environment",
        "prod",
        "--agent-id",
        "agent-1",
        "--server-name",
        "192.0.2.10",
        "--operation",
        "host.uptime.inspect",
        "--agent-bind",
        "127.0.0.1:17444",
    ]);
    assert!(ok, "init failed: {stderr}");
    assert!(stdout.contains("\"agent_endpoint\":\"https://192.0.2.10:17444\""));
    for name in [
        "config.json",
        "ca.pem",
        "ca.key",
        "server.pem",
        "server.key",
        "grant.key",
        "grant-public.json",
        "control.jsonl",
    ] {
        assert!(dir.join(name).exists(), "missing {name}");
    }
    for name in ["ca.key", "server.key", "grant.key", "config.json"] {
        assert_eq!(mode(&dir.join(name)), 0o600, "{name} must be private");
    }
    let agent = dir.join("agent");
    for name in [
        "agent.json",
        "agent.pem",
        "agent.key",
        "ca.pem",
        "enrollment.token",
    ] {
        assert!(agent.join(name).exists(), "missing agent/{name}");
    }
    assert_eq!(mode(&agent.join("agent.key")), 0o600);
    assert_eq!(mode(&agent.join("enrollment.token")), 0o600);
    let token = std::fs::read_to_string(agent.join("enrollment.token")).expect("token");
    assert!(token.starts_with("enr_"));
    assert!(token.ends_with('\n'));

    // Re-initializing must not overwrite the CA or identity.
    let (ok, _, stderr) = run(&[
        "init",
        "--dir",
        root,
        "--tenant",
        "tenant-a",
        "--host",
        "host-1",
        "--environment",
        "prod",
        "--agent-id",
        "agent-1",
        "--server-name",
        "192.0.2.10",
        "--operation",
        "host.uptime.inspect",
    ]);
    assert!(!ok);
    assert!(stderr.contains("already initialized"));

    let (ok, stdout, stderr) = run(&["queue", "--dir", root, "--operation", "host.uptime.inspect"]);
    assert!(ok, "queue failed: {stderr}");
    assert!(stdout.contains("\"queued\":\"job-"));

    let store = ControlStore::open(dir.join("control.jsonl")).expect("store");
    let jobs = store.pending_jobs("tenant-a");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].operation_id, "host.uptime.inspect");
    assert_eq!(jobs[0].agent_id, "agent-1");
    assert!(store.job("tenant-a", &jobs[0].job_id).is_some());
    assert!(
        store
            .job_authorization("tenant-a", &jobs[0].job_id)
            .is_some()
    );
    drop(store);

    // Reissuing enrollment keeps the identity but rotates the single-use token.
    let before = std::fs::read_to_string(agent.join("enrollment.token")).expect("token");
    let (ok, stdout, stderr) = run(&["enroll", "--dir", root]);
    assert!(ok, "enroll failed: {stderr}");
    assert!(stdout.contains("\"enrolled\":\"agent-1\""));
    let after = std::fs::read_to_string(agent.join("enrollment.token")).expect("token");
    assert_ne!(before, after);
    assert_eq!(mode(&agent.join("enrollment.token")), 0o600);

    let (ok, stdout, _) = run(&["jobs", "--dir", root]);
    assert!(ok);
    assert!(stdout.contains("\"operation_id\": \"host.uptime.inspect\""));

    let job_id = stdout
        .split("\"job_id\": \"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("job id")
        .to_owned();
    // Reconciliation applies to a dispatched job; simulate the dispatch.
    {
        let mut store = ControlStore::open(dir.join("control.jsonl")).expect("store");
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0);
        agent_dispatch::mark_dispatched(&mut store, "tenant-a", &job_id, "ses_test", now)
            .expect("mark dispatched");
    }
    let (ok, stdout, stderr) = run(&[
        "reconcile",
        "--dir",
        root,
        "--job-id",
        &job_id,
        "--resolution",
        "unknown_outcome",
        "--reason",
        "agent_aborted",
    ]);
    assert!(ok, "reconcile failed: {stderr}");
    assert!(stdout.contains("\"state\":\"UnknownOutcome\""));
    let (ok, _, _) = run(&[
        "reconcile",
        "--dir",
        root,
        "--job-id",
        &job_id,
        "--resolution",
        "not-a-resolution",
    ]);
    assert!(!ok);

    let (ok, stdout, _) = run(&["show", "--dir", root]);
    assert!(ok);
    assert!(stdout.contains("\"tenant_id\": \"tenant-a\""));
    assert!(!stdout.contains("grant.key"));

    let (ok, _, stderr) = run(&["queue", "--dir", root, "--operation", "host.shell.execute"]);
    assert!(!ok);
    assert!(stderr.contains("not registered"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn helper_operations_are_configured_and_queue_accepts_an_external_job_id() {
    let dir = temp_dir("helper");
    let root = dir.to_str().expect("utf8");
    let socket = dir.join("helper.sock");
    let socket_text = socket.to_str().expect("utf8");
    let job_id = "job-from-the-java-facade";
    let arguments = serde_json::json!({"unit": "capstone-demo.service"});
    let expected_hash = agent_gate::canonical_parameter_hash(&arguments).expect("hash");

    let (ok, stdout, stderr) = run(&[
        "init",
        "--dir",
        root,
        "--tenant",
        "tenant-a",
        "--host",
        "host-1",
        "--environment",
        "prod",
        "--agent-id",
        "agent-1",
        "--server-name",
        "localhost",
        "--operation",
        "host.uptime.inspect",
        "--helper-operations",
        "service.restart",
        "--helper-socket",
        socket_text,
    ]);
    assert!(ok, "init failed: {stderr}");
    assert!(stdout.contains("\"service.restart\""));

    let config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("config.json")).expect("config"))
            .expect("config json");
    assert_eq!(
        config["operations"],
        serde_json::json!(["host.uptime.inspect", "service.restart"])
    );
    let agent: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("agent/agent.json")).expect("agent"))
            .expect("agent json");
    assert_eq!(
        agent["diagnostics"],
        serde_json::json!(["host.uptime.inspect"])
    );
    assert_eq!(
        agent["helper_operations"],
        serde_json::json!(["service.restart"])
    );
    assert_eq!(agent["helper_socket"], socket_text);

    let (ok, stdout, stderr) = run(&[
        "queue",
        "--dir",
        root,
        "--job-id",
        job_id,
        "--operation",
        "service.restart",
        "--arguments",
        "{\"unit\":\"capstone-demo.service\"}",
        "--playbook-version",
        "1",
    ]);
    assert!(ok, "queue failed: {stderr}");
    assert!(stdout.contains(job_id));
    assert!(stdout.contains(&expected_hash));
    let store = ControlStore::open(dir.join("control.jsonl")).expect("store");
    let job = store.job("tenant-a", job_id).expect("job");
    assert_eq!(job.operation_id, "service.restart");
    assert_eq!(job.parameter_hash, expected_hash);
    assert!(job.arguments_json.contains("capstone-demo.service"));
    assert!(store.job_authorization("tenant-a", job_id).is_some());
    drop(store);

    let (ok, _, stderr) = run(&["init", "--dir", root, "--tenant", "tenant-a"]);
    assert!(!ok);
    assert!(stderr.contains("already initialized"));

    let missing_socket = temp_dir("helper-missing-socket");
    let missing_root = missing_socket.to_str().expect("utf8");
    let (ok, _, stderr) = run(&[
        "init",
        "--dir",
        missing_root,
        "--tenant",
        "tenant-a",
        "--host",
        "host-1",
        "--environment",
        "prod",
        "--agent-id",
        "agent-1",
        "--server-name",
        "localhost",
        "--operation",
        "host.uptime.inspect",
        "--helper-operations",
        "service.restart",
    ]);
    assert!(!ok);
    assert!(stderr.contains("must be set together"));
    let _ = std::fs::remove_dir_all(&missing_socket);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn serve_refuses_a_missing_directory_and_bad_arguments() {
    let (ok, _, _) = run(&["serve", "--dir", "/nonexistent/ops-control-test"]);
    assert!(!ok);
    let (ok, _, _) = run(&["unknown-command"]);
    assert!(!ok);
    let dir = temp_dir("args");
    let root = dir.to_str().expect("utf8");
    let (ok, _, _) = run(&[
        "init",
        "--dir",
        root,
        "--tenant",
        "tenant-a",
        "--host",
        "host-1",
        "--environment",
        "prod",
        "--agent-id",
        "agent-1",
        "--server-name",
        "localhost",
    ]);
    assert!(!ok, "init without operations must fail");
    let _ = std::fs::remove_dir_all(&dir);
}
