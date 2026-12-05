//! Durable outbox dispatcher for authorized control-plane jobs.
//!
//! The outbox is deliberately small. It iterates the control store's
//! never-dispatched jobs, refuses any job without a persisted authorization,
//! records the dispatch **before** calling the transport, and reports an
//! uncertain send instead of silently retrying it.
//!
//! It is not a network client. A caller supplies a [`JobTransport`]. It does not
//! reconcile a failed send automatically, and it does not retry a dispatched
//! job. That keeps the non-idempotent rule explicit: an uncertain send is
//! reported, not guessed.

use agent_control::{ControlError, ControlJob, ControlStore, JobAuthorization};

/// One transport attempt.
pub trait JobTransport {
    /// Hand the job to the agent. The caller has already recorded dispatch; a
    /// failure must not be reported as success.
    fn dispatch(
        &mut self,
        job: &ControlJob,
        authorization: &JobAuthorization,
        session_id: &str,
    ) -> Result<(), TransportFailure>;
}

#[derive(Debug, thiserror::Error)]
pub enum TransportFailure {
    #[error("job was not delivered")]
    NotDelivered,
    #[error("delivery state is unknown")]
    UnknownOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchOutcome {
    Dispatched { job_id: String },
    NotAuthorized { job_id: String },
    SendFailed { job_id: String, uncertain: bool },
}

pub struct Outbox<'a> {
    store: &'a mut ControlStore,
}

impl<'a> Outbox<'a> {
    pub fn new(store: &'a mut ControlStore) -> Self {
        Self { store }
    }

    /// Dispatch every authorized `created` job for one tenant.
    ///
    /// Ordering is the store's creation order. The loop stops only on a store
    /// error; a transport failure is reported and the job stays `dispatched`
    /// for explicit reconciliation.
    pub fn dispatch_pending(
        &mut self,
        tenant_id: &str,
        session_id: &str,
        now_ms: u64,
        transport: &mut dyn JobTransport,
    ) -> Result<Vec<DispatchOutcome>, ControlError> {
        let pending = self.store.pending_jobs(tenant_id);
        let mut outcomes = Vec::with_capacity(pending.len());
        for job in pending {
            let Some(authorization) = self
                .store
                .job_authorization(tenant_id, &job.job_id)
                .cloned()
            else {
                outcomes.push(DispatchOutcome::NotAuthorized { job_id: job.job_id });
                continue;
            };

            // Persist before dispatch. If the process dies between this write
            // and the send, the job is `dispatched` and must be reconciled
            // explicitly rather than silently re-created.
            self.store
                .mark_dispatched(tenant_id, &job.job_id, session_id, now_ms)?;

            match transport.dispatch(&job, &authorization, session_id) {
                Ok(()) => outcomes.push(DispatchOutcome::Dispatched { job_id: job.job_id }),
                Err(TransportFailure::NotDelivered) => outcomes.push(DispatchOutcome::SendFailed {
                    job_id: job.job_id,
                    uncertain: false,
                }),
                Err(TransportFailure::UnknownOutcome) => {
                    outcomes.push(DispatchOutcome::SendFailed {
                        job_id: job.job_id,
                        uncertain: true,
                    })
                }
            }
        }
        Ok(outcomes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet};
    use agent_control::ControlJobState;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
    const NOW: u64 = 1_700_000_000_000;
    const PARAM_HASH: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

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
                "agent-outbox-test-{}-{}-{}",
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

        fn failing(failure: TransportFailure) -> Self {
            Self {
                calls: Vec::new(),
                failure: Some(failure),
            }
        }
    }

    impl JobTransport for FakeTransport {
        fn dispatch(
            &mut self,
            job: &ControlJob,
            _authorization: &JobAuthorization,
            session_id: &str,
        ) -> Result<(), TransportFailure> {
            assert_eq!(session_id, "ses_1");
            self.calls.push(job.job_id.clone());
            match &self.failure {
                Some(TransportFailure::NotDelivered) => Err(TransportFailure::NotDelivered),
                Some(TransportFailure::UnknownOutcome) => Err(TransportFailure::UnknownOutcome),
                None => Ok(()),
            }
        }
    }

    fn seed(store: &mut ControlStore) {
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "a".repeat(64), NOW + 1)
            .expect("agent");
    }

    fn create_job(store: &mut ControlStore, job_id: &str) {
        store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                job_id,
                "host.uptime.inspect",
                1,
                PARAM_HASH,
                NOW + 10,
            )
            .expect("job");
    }

    fn authorize(store: &mut ControlStore, job_id: &str, now_ms: u64) {
        let job = store.job("tenant-a", job_id).expect("job").clone();
        let request = agent_authorization::AuthorizationRequest::new(
            job.tenant_id.clone(),
            job.host_id.clone(),
            "prod",
            job.agent_id.clone(),
            job.job_id.clone(),
            job.operation_id.clone(),
            job.operation_version,
            job.parameter_hash.clone(),
            1,
        )
        .expect("request");
        let policy = PolicySet::new(
            1,
            vec![
                PolicyRule::new(
                    "tenant-a",
                    "prod",
                    job.operation_id.clone(),
                    job.operation_version,
                    PolicyEffect::Allow,
                )
                .expect("rule"),
            ],
        )
        .expect("policy");
        let issuer = GrantIssuer::from_seed("key-1", [5u8; 32]).expect("issuer");
        let authorizer = Authorizer::new(policy, issuer);
        let grant = authorizer
            .authorize(&request, None, now_ms, 60_000)
            .expect("grant");
        store.authorize_job(grant, None, now_ms).expect("authorize");
    }

    #[test]
    fn only_authorized_jobs_are_dispatched_in_order() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "job-1");
        create_job(&mut store, "job-2");
        create_job(&mut store, "job-3");
        authorize(&mut store, "job-1", NOW + 20);
        authorize(&mut store, "job-3", NOW + 20);

        let mut transport = FakeTransport::ok();
        let outcomes = Outbox::new(&mut store)
            .dispatch_pending("tenant-a", "ses_1", NOW + 30, &mut transport)
            .expect("dispatch");

        assert_eq!(transport.calls, vec!["job-1", "job-3"]);
        assert_eq!(
            outcomes,
            vec![
                DispatchOutcome::Dispatched {
                    job_id: "job-1".to_owned()
                },
                DispatchOutcome::NotAuthorized {
                    job_id: "job-2".to_owned()
                },
                DispatchOutcome::Dispatched {
                    job_id: "job-3".to_owned()
                },
            ]
        );
        assert_eq!(
            store.job("tenant-a", "job-1").expect("job").state,
            ControlJobState::Dispatched
        );
        assert_eq!(
            store.job("tenant-a", "job-2").expect("job").state,
            ControlJobState::Created
        );
    }

    #[test]
    fn a_failed_send_is_reported_and_leaves_the_job_dispatched() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "job-1");
        authorize(&mut store, "job-1", NOW + 20);

        let mut transport = FakeTransport::failing(TransportFailure::UnknownOutcome);
        let outcomes = Outbox::new(&mut store)
            .dispatch_pending("tenant-a", "ses_1", NOW + 30, &mut transport)
            .expect("dispatch");
        assert_eq!(
            outcomes,
            vec![DispatchOutcome::SendFailed {
                job_id: "job-1".to_owned(),
                uncertain: true
            }]
        );
        let job = store.job("tenant-a", "job-1").expect("job");
        assert_eq!(job.state, ControlJobState::Dispatched);
        assert_eq!(job.session_id.as_deref(), Some("ses_1"));

        // A second pass must not resend a dispatched job.
        let mut second = FakeTransport::ok();
        let outcomes = Outbox::new(&mut store)
            .dispatch_pending("tenant-a", "ses_1", NOW + 31, &mut second)
            .expect("second");
        assert!(outcomes.is_empty());
        assert!(second.calls.is_empty());
    }

    #[test]
    fn an_unauthorized_job_never_reaches_the_transport() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "job-1");

        let mut transport = FakeTransport::ok();
        let outcomes = Outbox::new(&mut store)
            .dispatch_pending("tenant-a", "ses_1", NOW + 30, &mut transport)
            .expect("dispatch");
        assert_eq!(
            outcomes,
            vec![DispatchOutcome::NotAuthorized {
                job_id: "job-1".to_owned()
            }]
        );
        assert!(transport.calls.is_empty());
        assert_eq!(
            store.job("tenant-a", "job-1").expect("job").state,
            ControlJobState::Created
        );
    }

    #[test]
    fn dispatch_is_tenant_scoped() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "job-1");
        authorize(&mut store, "job-1", NOW + 20);

        let mut transport = FakeTransport::ok();
        let outcomes = Outbox::new(&mut store)
            .dispatch_pending("tenant-b", "ses_1", NOW + 30, &mut transport)
            .expect("dispatch");
        assert!(outcomes.is_empty());
        assert!(transport.calls.is_empty());
        assert_eq!(
            store.job("tenant-a", "job-1").expect("job").state,
            ControlJobState::Created
        );
    }
}
