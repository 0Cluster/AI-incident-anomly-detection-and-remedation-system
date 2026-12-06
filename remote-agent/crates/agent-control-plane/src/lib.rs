//! Control-plane facade tying the durable store, the central authorizer, and
//! the outbox dispatcher together.
//!
//! The facade enforces one ordering that is easy to get wrong in application
//! code:
//!
//! 1. the host and agent binding is resolved from the durable store, so the
//!    caller cannot spoof the environment;
//! 2. policy is evaluated and a signed grant is issued for exactly that intent;
//! 3. the job intent and the grant are persisted before any dispatch;
//! 4. the outbox refuses to dispatch a job with no persisted authorization.
//!
//! The facade is not an HTTP/gRPC API server, does not reconcile transport
//! failures, and does not run the agent transport. A caller supplies a
//! [`JobTransport`] for dispatch. Live network dispatch over `agent-transport`
//! is not wired here yet.

use agent_authorization::{Approval, AuthorizationError, AuthorizationRequest, Authorizer};
use agent_control::{
    ControlError, ControlJob, ControlJobState, ControlStore, JobAuthorization,
    ReconciliationResolution,
};
use agent_outbox::{DispatchOutcome, JobTransport, Outbox};
use agent_playbook::PlaybookRegistry;

/// A caller-supplied job intent. The environment is deliberately absent: it is
/// resolved from the registered host so a caller cannot claim a different
/// environment than the one the host was registered under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSubmission {
    pub tenant_id: String,
    pub host_id: String,
    pub agent_id: String,
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
    pub playbook_version: u32,
}

impl JobSubmission {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        tenant_id: impl Into<String>,
        host_id: impl Into<String>,
        agent_id: impl Into<String>,
        job_id: impl Into<String>,
        operation_id: impl Into<String>,
        operation_version: u32,
        parameter_hash: impl Into<String>,
        playbook_version: u32,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            host_id: host_id.into(),
            agent_id: agent_id.into(),
            job_id: job_id.into(),
            operation_id: operation_id.into(),
            operation_version,
            parameter_hash: parameter_hash.into(),
            playbook_version,
        }
    }
}

/// The durable result of an accepted submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Submitted {
    pub job: ControlJob,
    pub authorization: JobAuthorization,
}

#[derive(Debug, thiserror::Error)]
pub enum ControlPlaneError {
    #[error(transparent)]
    Control(#[from] ControlError),
    #[error(transparent)]
    Authorization(#[from] AuthorizationError),
    #[error(transparent)]
    Playbook(#[from] agent_playbook::PlaybookError),
}

impl ControlPlaneError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Control(error) => error.code(),
            Self::Authorization(error) => error.code(),
            Self::Playbook(error) => error.code(),
        }
    }
}

/// Store + policy + grant issuance + outbox dispatch.
pub struct ControlPlane {
    store: ControlStore,
    authorizer: Authorizer,
    playbooks: Option<PlaybookRegistry>,
}

impl ControlPlane {
    pub fn open(
        path: impl AsRef<std::path::Path>,
        authorizer: Authorizer,
    ) -> Result<Self, ControlPlaneError> {
        Ok(Self {
            store: ControlStore::open(path)?,
            authorizer,
            playbooks: None,
        })
    }

    /// Build a facade around an already-open store, for embedders and tests.
    pub fn from_store(store: ControlStore, authorizer: Authorizer) -> Self {
        Self {
            store,
            authorizer,
            playbooks: None,
        }
    }

    /// Require every submission to reference a published, signed playbook for
    /// the exact operation, version, playbook version, and parameter hash.
    pub fn with_playbook_registry(mut self, playbooks: PlaybookRegistry) -> Self {
        self.playbooks = Some(playbooks);
        self
    }

    pub fn playbooks(&self) -> Option<&PlaybookRegistry> {
        self.playbooks.as_ref()
    }

    pub fn store(&self) -> &ControlStore {
        &self.store
    }

    /// Mutable store access for coordinators that own dispatch ordering.
    pub fn store_mut(&mut self) -> &mut ControlStore {
        &mut self.store
    }

    pub fn authorizer(&self) -> &Authorizer {
        &self.authorizer
    }

    /// Submit one job: resolve binding, authorize, persist intent and grant.
    ///
    /// If the job already exists with the same intent and a persisted
    /// authorization, the call is idempotent and returns the existing records.
    /// A policy denial leaves no job behind on the first submission. On a
    /// resubmission of an existing but unauthorized job, a denial leaves that
    /// pre-existing job untouched.
    pub fn submit(
        &mut self,
        submission: &JobSubmission,
        approval: Option<&Approval>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<Submitted, ControlPlaneError> {
        let request = self.authorization_request(submission)?;

        if let Some(playbooks) = &self.playbooks {
            let playbook = playbooks.find_for_operation(
                &submission.operation_id,
                submission.operation_version,
                submission.playbook_version,
                &submission.parameter_hash,
            )?;
            // A playbook that requires approval cannot run without one, even
            // if the policy set would otherwise allow it.
            if playbook.content.approval_required && approval.is_none() {
                return Err(AuthorizationError::ApprovalRequired.into());
            }
        }

        // Re-create (idempotently) or reject a conflicting existing intent
        // before issuing a new grant, so resubmission does not mint a second
        // grant for the same job.
        if self
            .store
            .job(&submission.tenant_id, &submission.job_id)
            .is_some()
        {
            let job = self.store.create_job(
                &submission.tenant_id,
                &submission.host_id,
                &submission.agent_id,
                &submission.job_id,
                &submission.operation_id,
                submission.operation_version,
                &submission.parameter_hash,
                now_ms,
            )?;
            if let Some(authorization) = self
                .store
                .job_authorization(&submission.tenant_id, &submission.job_id)
            {
                return Ok(Submitted {
                    job,
                    authorization: authorization.clone(),
                });
            }
            let grant = self
                .authorizer
                .authorize(&request, approval, now_ms, ttl_ms)?;
            let authorization = self.store.authorize_job(grant, approval.cloned(), now_ms)?;
            return Ok(Submitted { job, authorization });
        }

        // Authorize before creating, so a denied request does not leave an
        // orphaned job intent in the store.
        let grant = self
            .authorizer
            .authorize(&request, approval, now_ms, ttl_ms)?;
        let job = self.store.create_job(
            &submission.tenant_id,
            &submission.host_id,
            &submission.agent_id,
            &submission.job_id,
            &submission.operation_id,
            submission.operation_version,
            &submission.parameter_hash,
            now_ms,
        )?;
        let authorization = self.store.authorize_job(grant, approval.cloned(), now_ms)?;
        Ok(Submitted { job, authorization })
    }

    /// Evaluate policy without issuing a grant.
    pub fn evaluate(
        &self,
        submission: &JobSubmission,
    ) -> Result<agent_authorization::PolicyDecision, ControlPlaneError> {
        let request = self.authorization_request(submission)?;
        Ok(self.authorizer.evaluate(&request)?)
    }

    /// Dispatch every authorized `created` job for a tenant through the outbox.
    ///
    /// Dispatch is recorded before the transport call. A transport failure is
    /// returned as [`DispatchOutcome::SendFailed`]; the job is not retried here.
    pub fn dispatch_pending(
        &mut self,
        tenant_id: &str,
        session_id: &str,
        now_ms: u64,
        transport: &mut dyn JobTransport,
    ) -> Result<Vec<DispatchOutcome>, ControlPlaneError> {
        let mut outbox = Outbox::new(&mut self.store);
        Ok(outbox.dispatch_pending(tenant_id, session_id, now_ms, transport)?)
    }

    /// Record a terminal result on a job that is already dispatched.
    pub fn record_result(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        status: agent_contracts::ResultStatus,
        error_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlPlaneError> {
        Ok(self
            .store
            .record_result(tenant_id, job_id, status, error_code, now_ms)?)
    }

    /// Resolve a verified job from `verifying` to a terminal state.
    pub fn record_verification(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        outcome: agent_control::ControlJobState,
        evidence_ref: &str,
        reason_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlPlaneError> {
        Ok(self.store.record_verification(
            tenant_id,
            job_id,
            outcome,
            evidence_ref,
            reason_code,
            now_ms,
        )?)
    }

    /// Resolve a dispatched job whose send outcome was uncertain. There is no
    /// requeue action; a new intent and a new grant are required for a retry.
    pub fn reconcile(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        resolution: ReconciliationResolution,
        reason_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlPlaneError> {
        Ok(self
            .store
            .reconcile_job(tenant_id, job_id, resolution, reason_code, now_ms)?)
    }

    /// Cancel a job. Cancellation before dispatch is allowed; terminal jobs are
    /// rejected by the store.
    pub fn cancel_job(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        reason_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlPlaneError> {
        Ok(self
            .store
            .cancel_job(tenant_id, job_id, reason_code, now_ms)?)
    }

    fn authorization_request(
        &self,
        submission: &JobSubmission,
    ) -> Result<AuthorizationRequest, ControlPlaneError> {
        let host = self
            .store
            .host(&submission.tenant_id, &submission.host_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "host",
                id: submission.host_id.clone(),
            })?
            .clone();
        let agent = self
            .store
            .agent(&submission.tenant_id, &submission.agent_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "agent",
                id: submission.agent_id.clone(),
            })?
            .clone();
        if agent.host_id != host.host_id {
            return Err(ControlError::NotFound {
                kind: "agent on host",
                id: submission.agent_id.clone(),
            }
            .into());
        }
        Ok(AuthorizationRequest::new(
            submission.tenant_id.clone(),
            submission.host_id.clone(),
            host.environment,
            submission.agent_id.clone(),
            submission.job_id.clone(),
            submission.operation_id.clone(),
            submission.operation_version,
            submission.parameter_hash.clone(),
            submission.playbook_version,
        )?)
    }

    /// Number of jobs still waiting in `created` state for one tenant.
    pub fn undispatched_count(&self, tenant_id: &str) -> usize {
        self.store
            .pending_jobs(tenant_id)
            .into_iter()
            .filter(|job| job.state == ControlJobState::Created)
            .count()
    }
}

/// Convenience: verify that a persisted grant belongs to the exact persisted
/// job intent. This is a control-plane consistency check, not a signature
/// verification; agents still verify the signature and nonce locally.
pub fn persisted_grant_matches_job(authorization: &JobAuthorization, job: &ControlJob) -> bool {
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

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{
        GrantIssuer, GrantVerifier, PolicyEffect, PolicyRule, PolicySet, TrustedKey,
    };
    use agent_control::{ControlError, ControlJobState};
    use agent_outbox::{JobTransport, TransportFailure};
    use agent_playbook::{
        PlaybookContent, PlaybookPublisher, PlaybookRegistry, RiskClass, TrustedPublisher,
    };
    use std::collections::BTreeSet;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
    const NOW: u64 = 1_700_000_000_000;
    const HASH: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
    const TTL: u64 = 60_000;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> Self {
            let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "agent-control-plane-test-{}-{}-{}",
                std::process::id(),
                nanos,
                unique
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self { path }
        }

        fn store_path(&self) -> PathBuf {
            self.path.join("control.jsonl")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn policy(effect: PolicyEffect) -> PolicySet {
        PolicySet::new(
            7,
            vec![
                PolicyRule::new("tenant-a", "prod", "host.uptime.inspect", 1, effect)
                    .expect("rule"),
            ],
        )
        .expect("policy")
    }

    fn build_authorizer(effect: PolicyEffect) -> (Authorizer, TrustedKey) {
        let issuer = GrantIssuer::from_seed("key-1", [9u8; 32]).expect("issuer");
        let trusted = TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted");
        (Authorizer::new(policy(effect), issuer), trusted)
    }

    fn seeded(path: &std::path::Path) -> ControlStore {
        let mut store = ControlStore::open(path).expect("open");
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "ab".repeat(32), NOW)
            .expect("agent");
        store
    }

    fn submission(job_id: &str) -> JobSubmission {
        JobSubmission::new(
            "tenant-a",
            "host-1",
            "agent-1",
            job_id,
            "host.uptime.inspect",
            1,
            HASH,
            3,
        )
    }

    struct FakeTransport {
        calls: Vec<String>,
        failure: Option<TransportFailure>,
    }

    impl FakeTransport {
        fn ok() -> Self {
            Self {
                calls: Vec::new(),
                failure: None,
            }
        }
    }

    impl JobTransport for FakeTransport {
        fn dispatch(
            &mut self,
            job: &ControlJob,
            _authorization: &JobAuthorization,
            _session_id: &str,
        ) -> Result<(), TransportFailure> {
            self.calls.push(job.job_id.clone());
            match &self.failure {
                None => Ok(()),
                Some(TransportFailure::NotDelivered) => Err(TransportFailure::NotDelivered),
                Some(TransportFailure::UnknownOutcome) => Err(TransportFailure::UnknownOutcome),
            }
        }
    }

    #[test]
    fn submit_persists_job_and_grant_and_is_idempotent() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let (authorizer, trusted) = build_authorizer(PolicyEffect::Allow);
        let first = {
            let mut plane = ControlPlane::from_store(seeded(&path), authorizer);
            plane
                .submit(&submission("job-1"), None, TTL, NOW + 1)
                .expect("submit")
        };
        assert_eq!(first.job.state, ControlJobState::Created);
        assert_eq!(first.authorization.grant.binding.environment, "prod");
        assert_eq!(first.authorization.grant.binding.policy_version, 7);
        assert_eq!(first.authorization.grant.binding.playbook_version, 3);
        assert!(persisted_grant_matches_job(
            &first.authorization,
            &first.job
        ));

        let mut verifier = GrantVerifier::new(trusted);
        let request = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "host.uptime.inspect",
            1,
            HASH,
            3,
        )
        .expect("request");
        verifier
            .verify(&first.authorization.grant, &request, None, NOW + 2)
            .expect("grant verifies");

        let (authorizer, _) = build_authorizer(PolicyEffect::Allow);
        let mut reopened = ControlPlane::open(&path, authorizer).expect("reopen");
        let existing = reopened
            .submit(&submission("job-1"), None, TTL, NOW + 2)
            .expect("idempotent");
        assert_eq!(existing.authorization.grant, first.authorization.grant);
        assert_eq!(reopened.store().job_count(), 1);
        assert_eq!(reopened.store().authorization_count(), 1);
    }

    #[test]
    fn policy_denial_leaves_no_job_and_approval_is_bound() {
        let dir = TempDir::new();
        let (authorizer, _) = build_authorizer(PolicyEffect::Deny);
        let mut plane = ControlPlane::from_store(seeded(&dir.path.join("deny.jsonl")), authorizer);
        let error = plane
            .submit(&submission("job-1"), None, TTL, NOW + 1)
            .expect_err("denied");
        assert_eq!(error.code(), "authorization_policy_denied");
        assert_eq!(plane.store().job_count(), 0);
        drop(plane);

        let (authorizer, _) = build_authorizer(PolicyEffect::RequireApproval);
        let mut plane =
            ControlPlane::from_store(seeded(&dir.path.join("approval.jsonl")), authorizer);
        let error = plane
            .submit(&submission("job-2"), None, TTL, NOW + 1)
            .expect_err("approval missing");
        assert_eq!(error.code(), "authorization_approval_required");
        assert_eq!(plane.store().job_count(), 0);

        let request = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-2",
            "host.uptime.inspect",
            1,
            HASH,
            3,
        )
        .expect("request");
        let approval = Approval::new(
            "approval-1",
            &request,
            7,
            "operator-1",
            NOW,
            NOW + 300_000,
            "approval-nonce",
        )
        .expect("approval");
        let submitted = plane
            .submit(&submission("job-2"), Some(&approval), TTL, NOW + 1)
            .expect("approved");
        assert_eq!(
            submitted.authorization.grant.binding.approval_id.as_deref(),
            Some("approval-1")
        );
        assert_eq!(submitted.authorization.approval.as_ref(), Some(&approval));
    }

    #[test]
    fn dispatch_sends_only_authorized_jobs_and_records_before_send() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let (authorizer, _) = build_authorizer(PolicyEffect::Allow);
        let mut plane = ControlPlane::from_store(seeded(&path), authorizer);
        plane
            .submit(&submission("job-1"), None, TTL, NOW + 1)
            .expect("submit");
        plane
            .submit(&submission("job-2"), None, TTL, NOW + 1)
            .expect("submit");

        let mut transport = FakeTransport::ok();
        let outcomes = plane
            .dispatch_pending("tenant-a", "ses_1", NOW + 2, &mut transport)
            .expect("dispatch");
        assert_eq!(transport.calls, vec!["job-1", "job-2"]);
        assert_eq!(outcomes.len(), 2);
        assert!(matches!(
            &outcomes[0],
            DispatchOutcome::Dispatched { job_id } if job_id == "job-1"
        ));
        assert!(
            plane
                .store()
                .job("tenant-a", "job-1")
                .expect("job")
                .is_dispatched()
        );
        assert_eq!(plane.undispatched_count("tenant-a"), 0);

        // Dispatched jobs are not sent again.
        let outcomes = plane
            .dispatch_pending("tenant-a", "ses_1", NOW + 3, &mut transport)
            .expect("second dispatch");
        assert!(outcomes.is_empty());
        assert_eq!(transport.calls, vec!["job-1", "job-2"]);
    }

    #[test]
    fn unauthorized_job_never_reaches_the_transport() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let (authorizer, _) = build_authorizer(PolicyEffect::Allow);
        let mut store = seeded(&path);
        store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-unauthorized",
                "host.uptime.inspect",
                1,
                HASH,
                NOW + 1,
            )
            .expect("job");
        let mut plane = ControlPlane::from_store(store, authorizer);
        let mut transport = FakeTransport::ok();
        let outcomes = plane
            .dispatch_pending("tenant-a", "ses_1", NOW + 2, &mut transport)
            .expect("dispatch");
        assert_eq!(
            outcomes,
            vec![DispatchOutcome::NotAuthorized {
                job_id: "job-unauthorized".to_owned()
            }]
        );
        assert!(transport.calls.is_empty());
        assert_eq!(
            plane
                .store()
                .job("tenant-a", "job-unauthorized")
                .expect("job")
                .state,
            ControlJobState::Created
        );
    }

    #[test]
    fn uncertain_send_is_reported_and_not_retried() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let (authorizer, _) = build_authorizer(PolicyEffect::Allow);
        let mut plane = ControlPlane::from_store(seeded(&path), authorizer);
        plane
            .submit(&submission("job-1"), None, TTL, NOW + 1)
            .expect("submit");
        let mut transport = FakeTransport {
            calls: Vec::new(),
            failure: Some(TransportFailure::UnknownOutcome),
        };
        let outcomes = plane
            .dispatch_pending("tenant-a", "ses_1", NOW + 2, &mut transport)
            .expect("dispatch");
        assert_eq!(
            outcomes,
            vec![DispatchOutcome::SendFailed {
                job_id: "job-1".to_owned(),
                uncertain: true
            }]
        );
        assert!(
            plane
                .store()
                .job("tenant-a", "job-1")
                .expect("job")
                .is_dispatched()
        );
        assert_eq!(plane.undispatched_count("tenant-a"), 0);

        let outcomes = plane
            .dispatch_pending("tenant-a", "ses_2", NOW + 3, &mut transport)
            .expect("second");
        assert!(outcomes.is_empty());
        assert_eq!(transport.calls, vec!["job-1"]);
    }

    #[test]
    fn unknown_agent_and_host_mismatch_are_rejected() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let (authorizer, _) = build_authorizer(PolicyEffect::Allow);
        let mut plane = ControlPlane::from_store(seeded(&path), authorizer);

        let mut unknown = submission("job-1");
        unknown.agent_id = "agent-9".to_owned();
        let error = plane
            .submit(&unknown, None, TTL, NOW + 1)
            .expect_err("unknown agent");
        assert!(matches!(
            error,
            ControlPlaneError::Control(ControlError::NotFound { kind: "agent", .. })
        ));

        plane.store().host("tenant-a", "host-1").expect("host");
        let mut mismatched = submission("job-2");
        mismatched.host_id = "host-2".to_owned();
        let error = plane
            .submit(&mismatched, None, TTL, NOW + 1)
            .expect_err("unknown host");
        assert_eq!(error.code(), "not_found");
        assert_eq!(plane.store().job_count(), 0);
    }

    fn playbook_registry(version: u32, parameter_hash: &str) -> PlaybookRegistry {
        let publisher = PlaybookPublisher::from_seed("publisher-1", [21u8; 32]).expect("publisher");
        let trusted =
            TrustedPublisher::new(publisher.key_id(), publisher.public_key_hex()).expect("trusted");
        let mut registry = PlaybookRegistry::new();
        registry.trust(trusted);
        registry
            .publish(
                publisher
                    .publish(PlaybookContent {
                        playbook_id: "pb.uptime".to_owned(),
                        version,
                        description: "read uptime".to_owned(),
                        supported_os: vec!["linux".to_owned()],
                        required_capabilities: BTreeSet::from(["host.uptime.inspect".to_owned()]),
                        operation_id: "host.uptime.inspect".to_owned(),
                        operation_version: 1,
                        risk_class: RiskClass::R0,
                        approval_required: false,
                        timeout_ms: 5_000,
                        max_output_bytes: 16_384,
                        idempotent: true,
                        verification_steps: vec!["non-negative".to_owned()],
                        recovery_procedure: "none".to_owned(),
                        parameter_hash: parameter_hash.to_owned(),
                    })
                    .expect("publish"),
            )
            .expect("verified");
        registry
    }

    #[test]
    fn submissions_must_reference_a_published_playbook() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let (authorizer, _) = build_authorizer(PolicyEffect::Allow);
        let mut plane = ControlPlane::from_store(seeded(&path), authorizer)
            .with_playbook_registry(playbook_registry(3, HASH));

        let submitted = plane
            .submit(&submission("job-1"), None, TTL, NOW + 1)
            .expect("published playbook");
        assert_eq!(submitted.job.state, ControlJobState::Created);

        let mut missing = submission("job-2");
        missing.playbook_version = 4;
        let error = plane
            .submit(&missing, None, TTL, NOW + 2)
            .expect_err("unpublished version");
        assert_eq!(error.code(), "playbook_unknown");
        assert_eq!(plane.store().job_count(), 1);
    }
}
