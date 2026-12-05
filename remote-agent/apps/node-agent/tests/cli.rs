use std::process::Command;

use serde_json::Value;

fn run(args: &[&str]) -> (i32, Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_node-agent"))
        .args(args)
        .output()
        .expect("run node-agent");
    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    let value = serde_json::from_str(&stdout).unwrap_or_else(|error| {
        panic!(
            "stdout was not JSON: {error}\nstdout={stdout}\nstderr={}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    (output.status.code().unwrap_or(-1), value)
}

#[test]
fn every_registered_r0_operation_returns_structured_data() {
    for operation in [
        "host.cpu.inspect",
        "host.memory.inspect",
        "host.disk.inspect",
        "host.filesystem.inspect",
        "host.network.inspect",
        "host.uptime.inspect",
    ] {
        let (code, value) = run(&["--operation", operation]);
        assert_eq!(code, 0, "{operation} failed: {value}");
        assert_eq!(value["status"], "ok", "{operation}");
        assert!(value["data"].is_object(), "{operation}");
        assert_eq!(value["policy"]["decision"], "allow", "{operation}");
    }
}

#[test]
fn unknown_operation_is_rejected_without_dispatch() {
    let (code, value) = run(&[
        "--operation",
        "query_db",
        "--arguments",
        r#"{"sql":"SELECT * FROM secrets"}"#,
    ]);
    assert_eq!(code, 2);
    assert_eq!(value["status"], "unsupported");
    assert_eq!(value["error"]["code"], "unknown_operation");
    assert!(value["data"].is_null());
}

#[test]
fn extra_arguments_are_rejected() {
    let (code, value) = run(&[
        "--operation",
        "host.uptime.inspect",
        "--arguments",
        r#"{"sql":"SELECT 1"}"#,
    ]);
    assert_eq!(code, 2);
    assert_eq!(value["status"], "invalid_arguments");
    assert_eq!(value["error"]["code"], "invalid_arguments");
}

#[test]
fn invalid_json_arguments_are_rejected() {
    let (code, value) = run(&[
        "--operation",
        "host.uptime.inspect",
        "--arguments",
        "{not-json",
    ]);
    assert_eq!(code, 2);
    assert_eq!(value["status"], "invalid_arguments");
}

#[test]
fn help_exits_zero_without_running_a_diagnostic() {
    let output = Command::new(env!("CARGO_BIN_EXE_node-agent"))
        .arg("--help")
        .output()
        .expect("run node-agent --help");
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("utf8");
    assert!(stdout.contains("host.memory.inspect"));
    assert!(stdout.contains("accepts no shell or SQL command"));
}

#[test]
fn services_discovery_returns_a_bounded_structured_inventory() {
    let (code, value) = run(&["services", "--max-processes", "128", "--max-services", "16"]);
    assert_eq!(code, 0, "{value}");
    assert_eq!(value["schema_version"], 1);
    assert!(value["instances"].is_array());
    assert!(value["instances"].as_array().expect("instances").len() <= 128);
    assert!(value["services"].as_u64().expect("services") <= 16);
    for instance in value["instances"].as_array().expect("instances") {
        assert!(instance["service_id"].as_str().expect("id").len() <= 128);
        assert!(
            instance["instance_id"]
                .as_str()
                .expect("id")
                .starts_with("inst-")
        );
        assert!(instance["pid"].as_u64().is_some());
    }
}

#[test]
fn services_rejects_invalid_bounds() {
    let output = Command::new(env!("CARGO_BIN_EXE_node-agent"))
        .args(["services", "--max-processes", "not-a-number"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(2));
}
