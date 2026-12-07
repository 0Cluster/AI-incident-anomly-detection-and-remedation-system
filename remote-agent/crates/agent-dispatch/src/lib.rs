//! Shared dispatch coordinator for the durable control store.
//!
//! Both the control-plane API and the mTLS transport need the same decisions:
//! which authorized jobs may be sent, when `dispatched` must be persisted, how
//! a failed send is reconciled, and how a persisted grant becomes an
//! `agent.v1` assignment. This crate owns those decisions so the two adapters
//! cannot drift.
//!
//! It is still a library: callers supply the store access and the network send.
//! It does not retry, does not own a transport, and does not claim a
//! distributed outbox.

use agent_authorization::{AuthorizationError, GrantEnvelope};
use agent_contracts::JobAssignment;
use agent_control::{
    ControlError, ControlJob, ControlStore, JobAuthorization, ReconciliationResolution,
};

pub use agent_outbox::DispatchOutcome;

/// How a failure **after** the dispatch record was persisted is reflected in
/// durable job state. Neither variant retries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DispatchFailurePolicy {
    /// Leave the job in `dispatched` for an explicit operator decision.
    #[default]
    LeaveDispatched,
    /// Terminate the job as `unknown_outcome` with a machine reason code.
    MarkUnknownOutcome,
}

pub const TRANSPORT_SEND_FAILED: &str = "transport_send_failed";

#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    #[error(transparent)]
    Control(#[from] ControlError),
    #[error(transparent)]
    Authorization(#[from] AuthorizationError),
    #[error("invalid field: {0}")]
    InvalidField(&'static str),
}

impl DispatchError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Control(error) => error.code(),
            Self::Authorization(error) => error.code(),
            Self::InvalidField(field) => field,
        }
    }
}

/// A prepared, authorized job ready to become a wire assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchPlan {
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
    pub playbook_version: u32,
    pub authorization_json: Vec<u8>,
    pub expires_at_unix_ms: u64,
    pub nonce: String,
    /// Bounded JSON arguments persisted with the job. The agent re-hashes them
    /// and requires a match with the signed grant before executing.
    pub arguments_json: Vec<u8>,
}

impl DispatchPlan {
    /// Build an assignment after confirming that every advertised field agrees
    /// with the signed grant. Signature and nonce verification remain with the
    /// transport and the agent-side gate.
    pub fn assignment(&self, now_ms: u64) -> Result<JobAssignment, DispatchError> {
        let envelope = GrantEnvelope::from_json(&self.authorization_json)?;
        let binding = &envelope.grant.binding;
        if binding.job_id != self.job_id
            || binding.operation_id != self.operation_id
            || binding.operation_version != self.operation_version
            || binding.parameter_hash != self.parameter_hash
            || binding.playbook_version != self.playbook_version
            || binding.expires_at_unix_ms != self.expires_at_unix_ms
            || binding.nonce != self.nonce
        {
            return Err(DispatchError::InvalidField("plan_binding"));
        }
        if now_ms >= self.expires_at_unix_ms {
            return Err(DispatchError::InvalidField("plan_expired"));
        }
        Ok(JobAssignment {
            job_id: self.job_id.clone(),
            operation_id: self.operation_id.clone(),
            operation_version: self.operation_version,
            parameter_hash: self.parameter_hash.clone(),
            arguments_json: self.arguments_json.clone(),
            issued_at_unix_ms: now_ms,
            expires_at_unix_ms: self.expires_at_unix_ms,
            nonce: self.nonce.clone(),
            playbook_version: self.playbook_version,
            authorization_json: self.authorization_json.clone(),
        })
    }
}

fn grant_matches_job(authorization: &JobAuthorization, job: &ControlJob) -> bool {
    let binding = &authorization.grant.binding;
    authorization.tenant_id == job.tenant_id
        && authorization.job_id == job.job_id
        && binding.tenant_id == job.tenant_id
        && binding.host_id == job.host_id
        && binding.agent_id == job.agent_id
        && binding.job_id == job.job_id
        && binding.operation_id == job.operation_id
        && binding.operation_version == job.operation_version
        && binding.parameter_hash == job.parameter_hash
}

/// Prepare every authorized, never-dispatched job for one tenant. Jobs without
/// a persisted grant, with a mismatched grant, or with an expired grant are
/// omitted; they are visible through the store but must not be sent.
pub fn prepare(store: &ControlStore, tenant_id: &str) -> Result<Vec<DispatchPlan>, DispatchError> {
    let mut plans = Vec::new();
    for job in store.pending_jobs(tenant_id) {
        let Some(authorization) = store.job_authorization(tenant_id, &job.job_id) else {
            continue;
        };
        let binding = &authorization.grant.binding;
        if !grant_matches_job(authorization, &job) || binding.expires_at_unix_ms == 0 {
            continue;
        }
        let json = GrantEnvelope::new(authorization.grant.clone(), authorization.approval.clone())?
            .to_json()?;
        plans.push(DispatchPlan {
            job_id: job.job_id,
            operation_id: job.operation_id,
            operation_version: job.operation_version,
            parameter_hash: job.parameter_hash,
            playbook_version: binding.playbook_version,
            authorization_json: json,
            expires_at_unix_ms: binding.expires_at_unix_ms,
            nonce: binding.nonce.clone(),
            arguments_json: job.arguments_json.into_bytes(),
        });
    }
    Ok(plans)
}

/// Persist dispatch before a network send. This is the same ordering as
/// `agent-outbox`: a crash after this point leaves a `dispatched` record that
/// must be reconciled explicitly, never blindly retried.
pub fn mark_dispatched(
    store: &mut ControlStore,
    tenant_id: &str,
    job_id: &str,
    session_id: &str,
    now_ms: u64,
) -> Result<(), DispatchError> {
    store.mark_dispatched(tenant_id, job_id, session_id, now_ms)?;
    Ok(())
}

/// Resolve a dispatched job. Terminal resolutions are one-shot and idempotent;
/// there is no requeue path.
pub fn reconcile(
    store: &mut ControlStore,
    tenant_id: &str,
    job_id: &str,
    resolution: ReconciliationResolution,
    reason_code: Option<&str>,
    now_ms: u64,
) -> Result<ControlJob, DispatchError> {
    Ok(store.reconcile_job(tenant_id, job_id, resolution, reason_code, now_ms)?)
}

/// Report a post-dispatch failure and apply the configured policy.
pub fn send_failure(
    store: &mut ControlStore,
    tenant_id: &str,
    job_id: &str,
    policy: DispatchFailurePolicy,
    now_ms: u64,
) -> DispatchOutcome {
    if policy == DispatchFailurePolicy::MarkUnknownOutcome {
        let _ = reconcile(
            store,
            tenant_id,
            job_id,
            ReconciliationResolution::UnknownOutcome,
            Some(TRANSPORT_SEND_FAILED),
            now_ms,
        );
    }
    DispatchOutcome::SendFailed {
        job_id: job_id.to_owned(),
        uncertain: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{
        AuthorizationRequest, Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet,
    };
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
    const NOW: u64 = 1_700_000_000_000;
    const HASH: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "agent-dispatch-test-{}-{nanos}-{unique}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self(path)
        }

        fn path(&self) -> PathBuf {
            self.0.join("control.jsonl")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn seeded(job_id: &str) -> (TempDir, ControlStore) {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.path()).expect("store");
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "ab".repeat(32), NOW)
            .expect("agent");
        store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                job_id,
                "host.uptime.inspect",
                1,
                HASH,
                NOW,
            )
            .expect("job");
        let request = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            job_id,
            "host.uptime.inspect",
            1,
            HASH,
            3,
        )
        .expect("request");
        let policy = PolicySet::new(
            7,
            vec![
                PolicyRule::new(
                    "tenant-a",
                    "prod",
                    "host.uptime.inspect",
                    1,
                    PolicyEffect::Allow,
                )
                .expect("rule"),
            ],
        )
        .expect("policy");
        let issuer = GrantIssuer::from_seed("key-1", [4u8; 32]).expect("issuer");
        let authorizer = Authorizer::new(policy, issuer);
        let grant = authorizer
            .authorize(&request, None, NOW, 60_000)
            .expect("grant");
        store.authorize_job(grant, None, NOW).expect("authorize");
        (dir, store)
    }

    #[test]
    fn prepare_marks_and_reconciles_with_one_policy() {
        let (_dir, mut store) = seeded("job-1");
        let plans = prepare(&store, "tenant-a").expect("plans");
        assert_eq!(plans.len(), 1);
        let plan = &plans[0];
        let assignment = plan.assignment(NOW + 1).expect("assignment");
        assert_eq!(assignment.job_id, "job-1");
        assert_eq!(assignment.playbook_version, 3);

        mark_dispatched(&mut store, "tenant-a", "job-1", "ses_1", NOW + 1).expect("mark");
        assert!(prepare(&store, "tenant-a").expect("no plans").is_empty());

        let outcome = send_failure(
            &mut store,
            "tenant-a",
            "job-1",
            DispatchFailurePolicy::MarkUnknownOutcome,
            NOW + 2,
        );
        assert!(matches!(
            outcome,
            DispatchOutcome::SendFailed {
                uncertain: false,
                ..
            }
        ));
        let job = store.job("tenant-a", "job-1").expect("job");
        assert_eq!(job.state, agent_control::ControlJobState::UnknownOutcome);
        assert_eq!(store.reconciliations("tenant-a", "job-1").len(), 1);
    }

    #[test]
    fn persisted_arguments_reach_the_assignment() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.path()).expect("store");
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "ab".repeat(32), NOW)
            .expect("agent");
        let arguments = r#"{"unit":"worker.service"}"#;
        // SHA-256 of the canonical argument object.
        let hash = "16d85bbcc5e8b35295db893ae76eece1dae6061f1eb31a35078bb7b25933fbea";
        store
            .create_job_with_arguments(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-args",
                "service.restart",
                1,
                hash,
                arguments,
                NOW,
            )
            .expect("job");
        let request = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-args",
            "service.restart",
            1,
            hash,
            3,
        )
        .expect("request");
        let policy = PolicySet::new(
            7,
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
        let issuer = GrantIssuer::from_seed("key-1", [4u8; 32]).expect("issuer");
        let grant = Authorizer::new(policy, issuer)
            .authorize(&request, None, NOW, 60_000)
            .expect("grant");
        store.authorize_job(grant, None, NOW).expect("authorize");

        let plans = prepare(&store, "tenant-a").expect("plans");
        assert_eq!(plans.len(), 1);
        let assignment = plans[0].assignment(NOW + 1).expect("assignment");
        assert_eq!(assignment.operation_id, "service.restart");
        assert_eq!(assignment.parameter_hash, hash);
        assert_eq!(assignment.arguments_json, arguments.as_bytes());
    }

    #[test]
    fn a_plan_cannot_be_altered_after_preparation() {
        let (_dir, store) = seeded("job-1");
        let mut plans = prepare(&store, "tenant-a").expect("plans");
        plans[0].playbook_version = 99;
        assert!(matches!(
            plans[0].assignment(NOW + 1),
            Err(DispatchError::InvalidField("plan_binding"))
        ));
    }
}
