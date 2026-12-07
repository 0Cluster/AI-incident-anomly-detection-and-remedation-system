//! Live proof against a helper installed as a root service.
//!
//! These tests are ignored by default: they need a running privileged helper
//! whose socket is reachable by the invoking user and whose trusted grant key
//! is [`KEY_ID`]/[`SEED`]. They were executed on a KVM guest with the helper
//! installed as a systemd socket-activated root service, which is the only way
//! to verify real privilege separation. A user-namespace run is not that proof.
//!
//! Run on the guest after installing the helper:
//!
//! ```text
//! OPS_HELPER_SOCKET=/run/ops-helper/helper.sock \
//! OPS_HELPER_UNIT=capstone-demo.service \
//!   ./live_root_helper --ignored --test-threads=1 --nocapture
//! ```

use std::path::PathBuf;
use std::time::Duration;

use agent_authorization::{
    AuthorizationRequest, Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet,
};
use agent_gate::canonical_parameter_hash;
use agent_helper::{
    HELPER_SCHEMA_VERSION, HelperRequest, HelperStatus, VerificationOutcome, call_helper,
};
use serde_json::json;

/// Fixed proof key. It is not a deployment key and protects nothing.
const KEY_ID: &str = "kvm-proof-key";
const SEED: [u8; 32] = [42u8; 32];
const TENANT: &str = "tenant-a";
const HOST: &str = "host-1";
const ENVIRONMENT: &str = "prod";
const AGENT: &str = "agent-1";

fn socket() -> PathBuf {
    PathBuf::from(
        std::env::var("OPS_HELPER_SOCKET").unwrap_or_else(|_| "/run/ops-helper/helper.sock".into()),
    )
}

fn unit() -> String {
    std::env::var("OPS_HELPER_UNIT").unwrap_or_else(|_| "capstone-demo.service".into())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn issuer() -> GrantIssuer {
    GrantIssuer::from_seed(KEY_ID, SEED).expect("proof issuer")
}

/// Material the installed helper must trust. Printed so the guest
/// configuration can be created from this test binary.
#[test]
fn trusted_key_hex() {
    println!("{}", issuer().public_key_hex());
}

fn restart_request(unit: &str) -> HelperRequest {
    let arguments = json!({"unit": unit});
    let parameter_hash = canonical_parameter_hash(&arguments).expect("parameter hash");
    let authorization = AuthorizationRequest::new(
        TENANT,
        HOST,
        ENVIRONMENT,
        AGENT,
        "job-kvm-proof",
        "service.restart",
        1,
        parameter_hash,
        1,
    )
    .expect("authorization");
    let policy = PolicySet::new(
        1,
        vec![
            PolicyRule::new(
                TENANT,
                ENVIRONMENT,
                "service.restart",
                1,
                PolicyEffect::Allow,
            )
            .expect("rule"),
        ],
    )
    .expect("policy");
    let grant = Authorizer::new(policy, issuer())
        .authorize(&authorization, None, now_ms(), 60_000)
        .expect("grant");
    HelperRequest {
        schema_version: HELPER_SCHEMA_VERSION,
        request_id: "req-kvm-proof".to_owned(),
        authorization,
        grant,
        approval: None,
        arguments,
        requested_at_unix_ms: now_ms(),
    }
}

#[test]
#[ignore = "requires a root helper service on a real host"]
fn restart_of_the_allowlisted_unit_is_executed_and_verified() {
    let unit = unit();
    let response = call_helper(socket(), &restart_request(&unit), Duration::from_secs(35))
        .expect("helper call");

    assert_eq!(response.status, HelperStatus::Completed, "{response:?}");
    assert_eq!(
        response.verification,
        VerificationOutcome::Verified,
        "{response:?}"
    );
    let result = response.result.expect("result");
    assert_eq!(result.operation_id, "service.restart");
    assert_eq!(result.data.expect("data")["unit"], unit);
}

#[test]
#[ignore = "requires a root helper service on a real host"]
fn restart_of_a_unit_outside_the_allowlist_is_denied() {
    let denied = format!("not-allowed-{}.service", std::process::id());
    let response = call_helper(socket(), &restart_request(&denied), Duration::from_secs(35))
        .expect("helper call");

    assert_eq!(response.status, HelperStatus::Denied, "{response:?}");
    assert_eq!(
        response.error_code.as_deref(),
        Some("helper_unit_not_allowed")
    );
    assert!(response.result.is_none());
}

#[test]
#[ignore = "requires a root helper service on a real host"]
fn the_root_helper_still_serves_read_only_diagnostics() {
    let authorization = AuthorizationRequest::new(
        TENANT,
        HOST,
        ENVIRONMENT,
        AGENT,
        "job-kvm-read",
        "host.uptime.inspect",
        1,
        canonical_parameter_hash(&json!({})).expect("hash"),
        1,
    )
    .expect("authorization");
    let policy = PolicySet::new(
        1,
        vec![
            PolicyRule::new(
                TENANT,
                ENVIRONMENT,
                "host.uptime.inspect",
                1,
                PolicyEffect::Allow,
            )
            .expect("rule"),
        ],
    )
    .expect("policy");
    let grant = Authorizer::new(policy, issuer())
        .authorize(&authorization, None, now_ms(), 60_000)
        .expect("grant");
    let request = HelperRequest {
        schema_version: HELPER_SCHEMA_VERSION,
        request_id: "req-kvm-read".to_owned(),
        authorization,
        grant,
        approval: None,
        arguments: json!({}),
        requested_at_unix_ms: now_ms(),
    };

    let response = call_helper(socket(), &request, Duration::from_secs(10)).expect("helper call");
    assert_eq!(response.status, HelperStatus::Completed, "{response:?}");
    let result = response.result.expect("result");
    assert_eq!(result.operation_id, "host.uptime.inspect");
    assert!(result.data.expect("data").get("uptime_seconds").is_some());
}
