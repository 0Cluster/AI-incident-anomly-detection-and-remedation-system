//! Ingest of operator-authorized jobs from the Java outbox topic.
//!
//! The Java facade is the human approval boundary. This module is the
//! execution-plane boundary: it re-validates every field, re-hashes the exact
//! arguments, applies the local policy, and signs its own grant. It never
//! trusts the producer's claim that a job is authorized.

use agent_authorization::{AuthorizationRequest, Authorizer};
use agent_control::{ControlJob, ControlStore};
use agent_protocol::OperationId;
use serde::Deserialize;
use serde_json::Value;

/// The Java outbox topic. Keep this in sync with `OutboxRelay`.
pub const JOBS_REQUESTED_TOPIC: &str = "jobs.requested.v1";
pub const EVENT_SCHEMA_VERSION: u32 = 1;
pub const MAX_EVENT_BYTES: usize = 64 * 1024;
pub const MAX_GRANT_ID_CHARS: usize = 128;

/// One `job.authorized` event from the Java outbox.
#[derive(Debug, Clone, Deserialize)]
pub struct AuthorizedJobEvent {
    pub schema_version: u32,
    pub event_type: String,
    pub tenant_id: String,
    pub job_id: String,
    pub state: String,
    #[serde(default)]
    pub grant_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
    pub playbook_version: u32,
    pub arguments: Value,
}

/// Identity and registered capabilities of this control plane.
#[derive(Debug, Clone)]
pub struct IngestConfig {
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub operations: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestOutcome {
    Authorized,
    Duplicate,
    /// A valid event that this execution plane is not responsible for. The
    /// shared topic carries jobs for several tenants and for read-only
    /// operations; neither is a malformed record.
    Skipped(&'static str),
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("event is empty or too large")]
    EventSize,
    #[error("event is not valid JSON")]
    InvalidJson,
    #[error("unsupported event schema")]
    UnsupportedSchema,
    #[error("unexpected event type")]
    UnexpectedEventType,
    #[error("job is not in the authorized state")]
    NotAuthorized,
    #[error("invalid field: {0}")]
    InvalidField(&'static str),
    #[error("operation is not recognized")]
    UnsupportedOperation,
    #[error("operation version is not supported")]
    UnsupportedVersion,
    #[error("arguments are invalid: {0}")]
    InvalidArguments(String),
    #[error("parameter hash does not match the arguments")]
    ParameterHashMismatch,
    #[error("job id conflicts with a different intent")]
    Conflict,
    #[error("control store: {0}")]
    Store(String),
    #[error("authorization: {0}")]
    Authorization(String),
}

pub fn parse(payload: &[u8]) -> Result<AuthorizedJobEvent, IngestError> {
    if payload.is_empty() || payload.len() > MAX_EVENT_BYTES {
        return Err(IngestError::EventSize);
    }
    serde_json::from_slice(payload).map_err(|_| IngestError::InvalidJson)
}

impl IngestError {
    /// A record that will fail identically on every replay. The consumer logs
    /// it and commits the offset. Store and authorization failures are not
    /// permanent: the consumer stops before committing so a restart replays
    /// the record instead of losing an approved intent.
    pub fn is_permanent(&self) -> bool {
        matches!(
            self,
            Self::EventSize
                | Self::InvalidJson
                | Self::UnsupportedSchema
                | Self::UnexpectedEventType
                | Self::NotAuthorized
                | Self::InvalidField(_)
                | Self::UnsupportedOperation
                | Self::UnsupportedVersion
                | Self::InvalidArguments(_)
                | Self::ParameterHashMismatch
                | Self::Conflict
        )
    }
}

fn bounded_id(value: &str, field: &'static str) -> Result<(), IngestError> {
    agent_contracts::validate_id(value, field).map_err(|_| IngestError::InvalidField(field))
}

/// Validate one event and, if it is new, persist and authorize it.
///
/// Replays are idempotent: the same intent returns [`IngestOutcome::Duplicate`]
/// and never creates a second job. A different intent for an existing job id is
/// rejected.
pub fn ingest(
    store: &mut ControlStore,
    authorizer: &Authorizer,
    config: &IngestConfig,
    event: &AuthorizedJobEvent,
    now_ms: u64,
    ttl_ms: u64,
) -> Result<IngestOutcome, IngestError> {
    if event.schema_version != EVENT_SCHEMA_VERSION {
        return Err(IngestError::UnsupportedSchema);
    }
    if event.event_type != "job.authorized" {
        return Err(IngestError::UnexpectedEventType);
    }
    if event.tenant_id != config.tenant_id {
        return Ok(IngestOutcome::Skipped("tenant"));
    }
    if event.state != "AUTHORIZED" {
        return Err(IngestError::NotAuthorized);
    }
    bounded_id(&event.job_id, "job_id")?;
    bounded_id(&event.operation_id, "operation_id")?;
    if event.parameter_hash.len() != 64
        || !event
            .parameter_hash
            .chars()
            .all(|character| character.is_ascii_hexdigit() && !character.is_ascii_uppercase())
    {
        return Err(IngestError::InvalidField("parameter_hash"));
    }
    if !event.grant_id.is_empty() && event.grant_id.chars().count() > MAX_GRANT_ID_CHARS {
        return Err(IngestError::InvalidField("grant_id"));
    }
    if event.playbook_version == 0 {
        return Err(IngestError::InvalidField("playbook_version"));
    }

    let operation =
        OperationId::parse(&event.operation_id).ok_or(IngestError::UnsupportedOperation)?;
    if !OperationId::SERVICE_CONTROL.contains(&operation) {
        return Ok(IngestOutcome::Skipped("operation"));
    }
    if !config
        .operations
        .iter()
        .any(|value| value == &event.operation_id)
    {
        return Ok(IngestOutcome::Skipped("operation_not_enabled"));
    }
    if event.operation_version != operation.spec().version {
        return Err(IngestError::UnsupportedVersion);
    }
    operation
        .validate_arguments(&event.arguments)
        .map_err(|error| IngestError::InvalidArguments(error.message))?;
    let computed = agent_protocol::canonical_parameter_hash(&event.arguments)
        .map_err(|error| IngestError::InvalidArguments(error.message))?;
    if computed != event.parameter_hash {
        return Err(IngestError::ParameterHashMismatch);
    }
    let arguments_json =
        serde_json::to_string(&event.arguments).map_err(|_| IngestError::InvalidJson)?;

    if let Some(existing) = store.job(&config.tenant_id, &event.job_id).cloned() {
        if !matches!(
            existing,
            ControlJob {
                host_id,
                agent_id,
                operation_id,
                operation_version,
                parameter_hash,
                ..
            } if host_id == config.host_id
                && agent_id == config.agent_id
                && operation_id == event.operation_id
                && operation_version == event.operation_version
                && parameter_hash == event.parameter_hash
        ) {
            return Err(IngestError::Conflict);
        }
        if store
            .job_authorization(&config.tenant_id, &event.job_id)
            .is_some()
        {
            return Ok(IngestOutcome::Duplicate);
        }
        authorize(store, authorizer, config, event, now_ms, ttl_ms)?;
        return Ok(IngestOutcome::Authorized);
    }

    store
        .create_job_with_arguments(
            &config.tenant_id,
            &config.host_id,
            &config.agent_id,
            &event.job_id,
            &event.operation_id,
            event.operation_version,
            &event.parameter_hash,
            &arguments_json,
            now_ms,
        )
        .map_err(|error| IngestError::Store(error.to_string()))?;
    authorize(store, authorizer, config, event, now_ms, ttl_ms)?;
    Ok(IngestOutcome::Authorized)
}

fn authorize(
    store: &mut ControlStore,
    authorizer: &Authorizer,
    config: &IngestConfig,
    event: &AuthorizedJobEvent,
    now_ms: u64,
    ttl_ms: u64,
) -> Result<(), IngestError> {
    let request = AuthorizationRequest::new(
        &config.tenant_id,
        &config.host_id,
        &config.environment,
        &config.agent_id,
        &event.job_id,
        &event.operation_id,
        event.operation_version,
        &event.parameter_hash,
        event.playbook_version,
    )
    .map_err(|error| IngestError::Authorization(error.to_string()))?;
    let grant = authorizer
        .authorize(&request, None, now_ms, ttl_ms)
        .map_err(|error| IngestError::Authorization(error.to_string()))?;
    store
        .authorize_job(grant, None, now_ms)
        .map_err(|error| IngestError::Store(error.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{GrantIssuer, PolicyEffect, PolicyRule, PolicySet};
    use serde_json::json;
    use std::path::PathBuf;

    const NOW: u64 = 1_700_000_000_000;
    const TTL: u64 = 60_000;

    fn temp_dir(label: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "ops-job-ingest-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&path).expect("temp dir");
        path
    }

    fn store(label: &str) -> (PathBuf, ControlStore) {
        let dir = temp_dir(label);
        let mut store = ControlStore::open(dir.join("control.jsonl")).expect("open control store");
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "ab".repeat(32), NOW)
            .expect("agent");
        (dir, store)
    }

    fn config() -> IngestConfig {
        IngestConfig {
            tenant_id: "tenant-a".to_owned(),
            host_id: "host-1".to_owned(),
            environment: "prod".to_owned(),
            agent_id: "agent-1".to_owned(),
            operations: vec!["service.restart".to_owned()],
        }
    }

    fn authorizer() -> Authorizer {
        let issuer = GrantIssuer::from_seed("grant-key-1", [7u8; 32]).expect("issuer");
        let policy = PolicySet::new(
            1,
            vec![
                PolicyRule::new(
                    "tenant-a",
                    "prod",
                    "service.restart",
                    1,
                    PolicyEffect::Allow,
                )
                .expect("rule"),
            ],
        )
        .expect("policy");
        Authorizer::new(policy, issuer)
    }

    fn event(arguments: Value) -> AuthorizedJobEvent {
        AuthorizedJobEvent {
            schema_version: 1,
            event_type: "job.authorized".to_owned(),
            tenant_id: "tenant-a".to_owned(),
            job_id: "job-from-java-1".to_owned(),
            state: "AUTHORIZED".to_owned(),
            grant_id: "grant-java-1".to_owned(),
            operation_id: "service.restart".to_owned(),
            operation_version: 1,
            parameter_hash: agent_protocol::canonical_parameter_hash(&arguments).expect("hash"),
            playbook_version: 3,
            arguments,
        }
    }

    #[test]
    fn authorized_restart_is_persisted_with_exact_arguments_and_grant() {
        let (dir, mut store) = store("authorized");
        let outcome = ingest(
            &mut store,
            &authorizer(),
            &config(),
            &event(json!({"unit": "capstone-demo.service"})),
            NOW,
            TTL,
        )
        .expect("ingest");
        assert_eq!(outcome, IngestOutcome::Authorized);
        let job = store.job("tenant-a", "job-from-java-1").expect("job");
        assert_eq!(job.arguments_json, r#"{"unit":"capstone-demo.service"}"#);
        assert_eq!(job.operation_id, "service.restart");
        assert!(
            store
                .job_authorization("tenant-a", "job-from-java-1")
                .is_some()
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn replay_is_idempotent_and_conflicting_intent_is_rejected() {
        let (dir, mut store) = store("replay");
        let first = event(json!({"unit": "capstone-demo.service"}));
        assert_eq!(
            ingest(&mut store, &authorizer(), &config(), &first, NOW, TTL).expect("first"),
            IngestOutcome::Authorized
        );
        assert_eq!(
            ingest(&mut store, &authorizer(), &config(), &first, NOW, TTL).expect("replay"),
            IngestOutcome::Duplicate
        );
        let mut conflicting = first.clone();
        conflicting.arguments = json!({"unit": "other.service"});
        conflicting.parameter_hash =
            agent_protocol::canonical_parameter_hash(&conflicting.arguments).expect("hash");
        assert!(matches!(
            ingest(&mut store, &authorizer(), &config(), &conflicting, NOW, TTL),
            Err(IngestError::Conflict)
        ));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rejects_hash_mismatch_wrong_tenant_and_unknown_operation() {
        let (dir, mut store) = store("reject");
        let mut mismatch = event(json!({"unit": "capstone-demo.service"}));
        mismatch.parameter_hash = "a".repeat(64);
        assert!(matches!(
            ingest(&mut store, &authorizer(), &config(), &mismatch, NOW, TTL),
            Err(IngestError::ParameterHashMismatch)
        ));

        let mut tenant = event(json!({"unit": "capstone-demo.service"}));
        tenant.tenant_id = "tenant-b".to_owned();
        assert_eq!(
            ingest(&mut store, &authorizer(), &config(), &tenant, NOW, TTL).expect("tenant"),
            IngestOutcome::Skipped("tenant")
        );

        let mut operation = event(json!({"unit": "capstone-demo.service"}));
        operation.operation_id = "host.uptime.inspect".to_owned();
        operation.parameter_hash =
            agent_protocol::canonical_parameter_hash(&json!({})).expect("hash");
        operation.arguments = json!({});
        assert_eq!(
            ingest(&mut store, &authorizer(), &config(), &operation, NOW, TTL)
                .expect("read-only operation"),
            IngestOutcome::Skipped("operation")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn permanent_and_transient_errors_are_classified_for_offset_commit() {
        assert!(IngestError::InvalidJson.is_permanent());
        assert!(IngestError::ParameterHashMismatch.is_permanent());
        assert!(IngestError::Conflict.is_permanent());
        assert!(!IngestError::Store("disk".to_owned()).is_permanent());
        assert!(!IngestError::Authorization("policy".to_owned()).is_permanent());
    }

    #[test]
    fn rejects_malformed_oversized_and_wrong_schema_events() {
        assert!(matches!(parse(b""), Err(IngestError::EventSize)));
        let oversized = vec![b'{'; MAX_EVENT_BYTES + 1];
        assert!(matches!(parse(&oversized), Err(IngestError::EventSize)));
        assert!(matches!(parse(b"{not-json"), Err(IngestError::InvalidJson)));

        let (dir, mut store) = store("schema");
        let mut schema = event(json!({"unit": "capstone-demo.service"}));
        schema.schema_version = 2;
        assert!(matches!(
            ingest(&mut store, &authorizer(), &config(), &schema, NOW, TTL),
            Err(IngestError::UnsupportedSchema)
        ));

        let mut kind = event(json!({"unit": "capstone-demo.service"}));
        kind.event_type = "job.requested".to_owned();
        assert!(matches!(
            ingest(&mut store, &authorizer(), &config(), &kind, NOW, TTL),
            Err(IngestError::UnexpectedEventType)
        ));

        let mut state = event(json!({"unit": "capstone-demo.service"}));
        state.state = "PENDING".to_owned();
        assert!(matches!(
            ingest(&mut store, &authorizer(), &config(), &state, NOW, TTL),
            Err(IngestError::NotAuthorized)
        ));
        let _ = std::fs::remove_dir_all(dir);
    }
}
