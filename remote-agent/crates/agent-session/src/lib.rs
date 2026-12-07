//! Transport-agnostic agent session: enrollment, heartbeats, job lifecycle.
//!
//! [`AgentSession`] is the boundary between a wire transport and the local
//! [`agent_journal::Journal`]. It deliberately does not perform I/O and does not
//! execute diagnostics. A transport must call [`AgentSession::accept_assignment`]
//! first, dispatch only if the outcome is [`AssignmentOutcome::Accepted`], call
//! [`AgentSession::mark_running`], and then record a terminal or
//! `unknown_outcome` result.
//!
//! The session is bound to the enrollment grant: tenant, host, environment,
//! agent, and the subset of capabilities the agent requested. Every assignment
//! is checked against that binding before it reaches the journal.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use agent_contracts::{
    AgentHello, ContractError, Heartbeat, HeartbeatAck, JobAssignment, JobCancellation,
    JobCancellationAck, JobResultAck, ResultStatus, ResumeHello, ServerHello,
};
use agent_enrollment::{
    EnrollmentBinding, EnrollmentConsumer, EnrollmentError, EnrollmentIdentity, SessionResumeError,
    SessionResumeIdentity, SessionResumer, generate_session_token, hash_session_token,
    session_token_is_well_formed,
};
use agent_journal::{AssignOutcome, JobIntent, JobRecord, JobState, Journal, JournalError};
use agent_protocol::OperationId;
use sha2::{Digest, Sha256};

/// Canonical JSON bytes for a v1 operation. Every v1 R0 operation accepts no
/// arguments, so the canonical parameter object is exactly `{}`.
const CANONICAL_EMPTY_ARGUMENTS: &[u8] = b"{}";
pub const EMPTY_PARAMETER_HASH: &str =
    "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

pub const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 15_000;
pub const DEFAULT_SESSION_TTL_MS: u64 = 5 * 60_000;
pub const DEFAULT_MAX_IN_FLIGHT: usize = 4;
pub const MAX_HEARTBEAT_INTERVAL_MS: u64 = 60_000;
pub const MAX_SESSION_TTL_MS: u64 = 60 * 60_000;
pub const MAX_IN_FLIGHT_LIMIT: usize = 16;
pub const MAX_ASSIGNMENT_NONCES: usize = 4_096;
pub const MAX_CLOCK_SKEW_MS: u64 = 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionConfig {
    pub heartbeat_interval_ms: u64,
    pub session_ttl_ms: u64,
    pub max_in_flight: usize,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms: DEFAULT_HEARTBEAT_INTERVAL_MS,
            session_ttl_ms: DEFAULT_SESSION_TTL_MS,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
        }
    }
}

impl SessionConfig {
    pub fn validate(&self) -> Result<(), SessionError> {
        if self.heartbeat_interval_ms == 0 || self.heartbeat_interval_ms > MAX_HEARTBEAT_INTERVAL_MS
        {
            return Err(SessionError::InvalidConfig("heartbeat_interval_ms"));
        }
        if self.session_ttl_ms < self.heartbeat_interval_ms.saturating_mul(3)
            || self.session_ttl_ms > MAX_SESSION_TTL_MS
        {
            return Err(SessionError::InvalidConfig("session_ttl_ms"));
        }
        if self.max_in_flight == 0 || self.max_in_flight > MAX_IN_FLIGHT_LIMIT {
            return Err(SessionError::InvalidConfig("max_in_flight"));
        }
        Ok(())
    }
}

/// Outcome of accepting an assignment. `Duplicate` means the journal already
/// holds the same intent, so the caller must not dispatch the operation again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssignmentOutcome {
    Accepted(JobRecord),
    Duplicate(JobRecord),
}

impl AssignmentOutcome {
    pub fn record(&self) -> &JobRecord {
        match self {
            Self::Accepted(record) | Self::Duplicate(record) => record,
        }
    }

    pub const fn should_dispatch(&self) -> bool {
        matches!(self, Self::Accepted(_))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error(transparent)]
    Contract(#[from] ContractError),
    #[error(transparent)]
    Enrollment(#[from] EnrollmentError),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(transparent)]
    Resume(#[from] SessionResumeError),
    #[error("invalid session configuration: {0}")]
    InvalidConfig(&'static str),
    #[error("session is not active at the supplied time")]
    SessionInactive,
    #[error("session has expired")]
    SessionExpired,
    #[error("heartbeat sequence {0} is not greater than the last accepted sequence")]
    HeartbeatReplay(u64),
    #[error("operation `{0}` is not registered by this agent")]
    UnknownOperation(String),
    #[error("operation `{operation_id}` version {version} is not supported")]
    UnsupportedOperationVersion { operation_id: String, version: u32 },
    #[error("session was not granted capability `{0}`")]
    CapabilityNotGranted(String),
    #[error("assignment has expired")]
    AssignmentExpired,
    #[error("assignment timestamps are invalid")]
    InvalidAssignmentTime,
    #[error("assignment nonce was already used")]
    ReplayedAssignmentNonce,
    #[error("assignment nonce capacity is exhausted")]
    NonceCapacityExhausted,
    #[error("v1 R0 operations accept no arguments")]
    UnsupportedArguments,
    #[error("assignment parameter hash does not match the canonical parameters")]
    ParameterHashMismatch,
    #[error("job `{0}` does not belong to this session")]
    JobNotOwned(String),
    #[error("job `{0}` is not in a state that accepts this operation")]
    InvalidJobState(String),
    #[error("the session in-flight job limit of {0} is reached")]
    InFlightLimit(usize),
    #[error("result status is unspecified")]
    UnspecifiedResultStatus,
    #[error("failed result is missing an error code")]
    MissingErrorCode,
}

impl SessionError {
    /// Bounded machine code suitable for a `ServerError` or `JobResultAck`.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Contract(_) => "contract_invalid",
            Self::Enrollment(error) => match error {
                EnrollmentError::MalformedToken => "enrollment_malformed_token",
                EnrollmentError::UnknownToken => "enrollment_unknown_token",
                EnrollmentError::AlreadyConsumed => "enrollment_already_consumed",
                EnrollmentError::Expired => "enrollment_expired",
                EnrollmentError::BindingMismatch => "enrollment_binding_mismatch",
                EnrollmentError::CapabilityNotGranted(_) => "enrollment_capability_not_granted",
                EnrollmentError::InvalidField(_) => "enrollment_invalid_field",
                EnrollmentError::InvalidTtl(_) => "enrollment_invalid_ttl",
                EnrollmentError::AuthorityFull => "enrollment_authority_full",
                EnrollmentError::Randomness => "enrollment_randomness",
                EnrollmentError::Unavailable => "enrollment_unavailable",
            },
            Self::Journal(_) => "journal_error",
            Self::Resume(error) => error.code(),
            Self::InvalidConfig(_) => "invalid_config",
            Self::SessionInactive => "session_inactive",
            Self::SessionExpired => "session_expired",
            Self::HeartbeatReplay(_) => "heartbeat_replay",
            Self::UnknownOperation(_) => "unknown_operation",
            Self::UnsupportedOperationVersion { .. } => "unsupported_operation_version",
            Self::CapabilityNotGranted(_) => "capability_not_granted",
            Self::AssignmentExpired => "assignment_expired",
            Self::InvalidAssignmentTime => "invalid_assignment_time",
            Self::ReplayedAssignmentNonce => "replayed_assignment_nonce",
            Self::NonceCapacityExhausted => "nonce_capacity_exhausted",
            Self::UnsupportedArguments => "unsupported_arguments",
            Self::ParameterHashMismatch => "parameter_hash_mismatch",
            Self::JobNotOwned(_) => "job_not_owned",
            Self::InvalidJobState(_) => "invalid_job_state",
            Self::InFlightLimit(_) => "in_flight_limit",
            Self::UnspecifiedResultStatus => "unspecified_result_status",
            Self::MissingErrorCode => "missing_error_code",
        }
    }
}

/// An established, authenticated agent session.
#[derive(Debug)]
pub struct AgentSession {
    session_id: String,
    server_nonce: String,
    resume_token: String,
    resumed: bool,
    tenant_id: String,
    host_id: String,
    environment: String,
    agent_id: String,
    capabilities: BTreeSet<String>,
    heartbeat_interval_ms: u64,
    expires_at_unix_ms: u64,
    last_heartbeat_sequence: u64,
    max_in_flight: usize,
    owned_jobs: BTreeSet<String>,
    seen_nonces: BTreeMap<String, u64>,
}

impl AgentSession {
    /// Redeem a single-use enrollment token and establish a session.
    ///
    /// The protocol version comes from the enclosing `AgentMessage`; it is
    /// checked before the token is consumed, so a version mismatch does not burn
    /// a legitimate grant.
    pub fn establish<A: EnrollmentConsumer>(
        protocol_version: u32,
        hello: &AgentHello,
        authority: &mut A,
        config: SessionConfig,
        now_ms: u64,
    ) -> Result<Self, SessionError> {
        agent_contracts::validate_protocol_version(protocol_version)?;
        config.validate()?;
        agent_contracts::validate_id(&hello.tenant_id, "tenant_id")?;
        agent_contracts::validate_id(&hello.host_id, "host_id")?;
        agent_contracts::validate_id(&hello.environment, "environment")?;
        agent_contracts::validate_id(&hello.agent_id, "agent_id")?;
        agent_contracts::validate_nonce(&hello.nonce)?;
        agent_contracts::validate_capabilities(&hello.requested_capabilities)?;
        if hello.enrollment_token.is_empty()
            || hello.enrollment_token.chars().count() > agent_contracts::MAX_ENROLLMENT_TOKEN_CHARS
        {
            return Err(SessionError::Contract(ContractError::InvalidField(
                "enrollment_token",
            )));
        }
        if hello.sent_at_unix_ms == 0 {
            return Err(SessionError::Contract(ContractError::InvalidField(
                "sent_at_unix_ms",
            )));
        }

        let requested_capabilities: BTreeSet<String> =
            hello.requested_capabilities.iter().cloned().collect();
        if requested_capabilities.is_empty() {
            return Err(SessionError::Contract(ContractError::InvalidField(
                "capabilities",
            )));
        }
        let binding = EnrollmentBinding::new(
            hello.tenant_id.clone(),
            hello.host_id.clone(),
            hello.environment.clone(),
            hello.agent_id.clone(),
            requested_capabilities,
        )?;
        let session_id = random_id("ses_");
        let identity: EnrollmentIdentity =
            authority.consume(&hello.enrollment_token, &binding, &session_id, now_ms)?;

        let expires_at_unix_ms = now_ms
            .checked_add(config.session_ttl_ms)
            .ok_or(SessionError::InvalidConfig("session_ttl_ms"))?;
        let resume_token = generate_session_token()?;
        Ok(Self {
            session_id,
            server_nonce: random_id("snonce_"),
            resume_token,
            resumed: false,
            tenant_id: identity.tenant_id,
            host_id: identity.host_id,
            environment: identity.environment,
            agent_id: identity.agent_id,
            capabilities: identity.capabilities,
            heartbeat_interval_ms: config.heartbeat_interval_ms,
            expires_at_unix_ms,
            last_heartbeat_sequence: 0,
            max_in_flight: config.max_in_flight,
            owned_jobs: BTreeSet::new(),
            seen_nonces: BTreeMap::new(),
        })
    }

    /// Resume a previously established session without redeeming an enrollment
    /// token. The presented resume token is rotated by the authority, and the
    /// new token is returned once in the next `ServerHello`.
    pub fn resume<R: SessionResumer>(
        protocol_version: u32,
        resume: &ResumeHello,
        authority: &mut R,
        config: SessionConfig,
        now_ms: u64,
    ) -> Result<Self, SessionError> {
        agent_contracts::validate_protocol_version(protocol_version)?;
        config.validate()?;
        agent_contracts::validate_id(&resume.tenant_id, "tenant_id")?;
        agent_contracts::validate_id(&resume.host_id, "host_id")?;
        agent_contracts::validate_id(&resume.environment, "environment")?;
        agent_contracts::validate_id(&resume.agent_id, "agent_id")?;
        agent_contracts::validate_id(&resume.session_id, "session_id")?;
        agent_contracts::validate_nonce(&resume.nonce)?;
        agent_contracts::validate_capabilities(&resume.requested_capabilities)?;
        if !session_token_is_well_formed(&resume.resume_token) {
            return Err(SessionError::Resume(SessionResumeError::MalformedToken));
        }
        if resume.sent_at_unix_ms == 0 {
            return Err(SessionError::Contract(ContractError::InvalidField(
                "sent_at_unix_ms",
            )));
        }

        let requested_capabilities: BTreeSet<String> =
            resume.requested_capabilities.iter().cloned().collect();
        if requested_capabilities.is_empty() {
            return Err(SessionError::Contract(ContractError::InvalidField(
                "capabilities",
            )));
        }
        let binding = EnrollmentBinding::new(
            resume.tenant_id.clone(),
            resume.host_id.clone(),
            resume.environment.clone(),
            resume.agent_id.clone(),
            requested_capabilities,
        )?;

        let new_token = generate_session_token()?;
        let new_token_hash = hash_session_token(&new_token);
        let identity: SessionResumeIdentity = authority.resume(
            &resume.resume_token,
            &resume.session_id,
            &new_token_hash,
            &binding,
            now_ms,
        )?;
        if now_ms >= identity.expires_at_unix_ms {
            return Err(SessionError::Resume(SessionResumeError::Expired));
        }

        Ok(Self {
            session_id: resume.session_id.clone(),
            server_nonce: random_id("snonce_"),
            resume_token: new_token,
            resumed: true,
            tenant_id: identity.tenant_id,
            host_id: identity.host_id,
            environment: identity.environment,
            agent_id: identity.agent_id,
            capabilities: identity.capabilities,
            heartbeat_interval_ms: config.heartbeat_interval_ms,
            expires_at_unix_ms: identity.expires_at_unix_ms,
            last_heartbeat_sequence: 0,
            max_in_flight: config.max_in_flight,
            owned_jobs: BTreeSet::new(),
            seen_nonces: BTreeMap::new(),
        })
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub fn host_id(&self) -> &str {
        &self.host_id
    }

    pub fn environment(&self) -> &str {
        &self.environment
    }

    pub fn agent_id(&self) -> &str {
        &self.agent_id
    }

    pub fn capabilities(&self) -> &BTreeSet<String> {
        &self.capabilities
    }

    pub fn expires_at_unix_ms(&self) -> u64 {
        self.expires_at_unix_ms
    }

    /// The one-time session resume token. Callers must return it to the agent and
    /// must never log or persist the plaintext.
    pub fn resume_token(&self) -> &str {
        &self.resume_token
    }

    pub fn resume_token_hash(&self) -> String {
        hash_session_token(&self.resume_token)
    }

    pub fn is_resumed(&self) -> bool {
        self.resumed
    }

    pub fn is_active(&self, now_ms: u64) -> bool {
        now_ms < self.expires_at_unix_ms
    }

    pub fn server_hello(&self, now_ms: u64) -> ServerHello {
        ServerHello {
            session_id: self.session_id.clone(),
            tenant_id: self.tenant_id.clone(),
            host_id: self.host_id.clone(),
            environment: self.environment.clone(),
            granted_capabilities: self.capabilities.iter().cloned().collect(),
            server_time_unix_ms: now_ms,
            heartbeat_interval_ms: self.heartbeat_interval_ms,
            session_expires_at_unix_ms: self.expires_at_unix_ms,
            server_nonce: self.server_nonce.clone(),
            denial_code: String::new(),
            session_resume_token: self.resume_token.clone(),
            resumed: self.resumed,
        }
    }

    /// Accept and persist an assignment. The journal write completes before this
    /// returns `Accepted`, so a caller may dispatch only after this call.
    pub fn accept_assignment(
        &mut self,
        assignment: &JobAssignment,
        journal: &mut Journal,
        now_ms: u64,
    ) -> Result<AssignmentOutcome, SessionError> {
        self.ensure_active(now_ms)?;
        let operation = OperationId::parse(&assignment.operation_id)
            .ok_or_else(|| SessionError::UnknownOperation(assignment.operation_id.clone()))?;
        let spec = operation.spec();
        if assignment.operation_version != spec.version {
            return Err(SessionError::UnsupportedOperationVersion {
                operation_id: assignment.operation_id.clone(),
                version: assignment.operation_version,
            });
        }
        if !self.capabilities.contains(operation.as_str()) {
            return Err(SessionError::CapabilityNotGranted(
                operation.as_str().to_owned(),
            ));
        }
        self.validate_assignment_time(assignment, now_ms)?;
        agent_contracts::validate_nonce(&assignment.nonce)?;
        let parameter_hash = self.validate_parameters(assignment)?;

        let intent = JobIntent::new(
            assignment.job_id.clone(),
            operation,
            parameter_hash.as_str(),
        )?;

        // A duplicate delivery of the same job is idempotent and must not be
        // treated as a nonce replay or dispatched twice.
        if let Some(existing) = journal.get(&assignment.job_id) {
            if existing.operation_id == intent.operation_id
                && existing.operation_version == intent.operation_version
                && existing.parameter_hash == intent.parameter_hash
            {
                self.owned_jobs.insert(assignment.job_id.clone());
                return Ok(AssignmentOutcome::Duplicate(existing.clone()));
            }
        } else {
            self.ensure_nonce_unused(&assignment.nonce)?;
            if self.in_flight(journal) >= self.max_in_flight {
                return Err(SessionError::InFlightLimit(self.max_in_flight));
            }
        }

        let outcome = journal.assign(intent, now_ms)?;
        match outcome {
            AssignOutcome::Created(record) => {
                self.owned_jobs.insert(record.job_id.clone());
                self.remember_nonce(&assignment.nonce, now_ms);
                Ok(AssignmentOutcome::Accepted(record))
            }
            AssignOutcome::AlreadyAssigned(record) => {
                self.owned_jobs.insert(record.job_id.clone());
                Ok(AssignmentOutcome::Duplicate(record))
            }
        }
    }

    /// Mark an accepted job as running. This is the last step before the caller
    /// invokes the operation; it is idempotent while the job is running.
    ///
    /// An already-assigned job may start after the session TTL expires. Session
    /// expiry blocks new assignments and heartbeats, not completion of work that
    /// was accepted before expiry.
    pub fn mark_running(
        &mut self,
        job_id: &str,
        journal: &mut Journal,
        now_ms: u64,
    ) -> Result<JobRecord, SessionError> {
        self.ensure_owned(job_id)?;
        let record = journal
            .get(job_id)
            .ok_or_else(|| SessionError::Journal(JournalError::NotFound(job_id.to_owned())))?;
        match record.state {
            JobState::Assigned => Ok(journal.mark_running(job_id, now_ms)?),
            JobState::Running => Ok(record.clone()),
            _ => Err(SessionError::InvalidJobState(job_id.to_owned())),
        }
    }

    /// Record a result. A timeout or an explicit unknown outcome is persisted as
    /// `unknown_outcome`, never as success or a blind retry.
    ///
    /// A late result is still recorded after the session TTL expires; expiry
    /// prevents new work, not completion of accepted work.
    pub fn record_result(
        &mut self,
        job_id: &str,
        status: ResultStatus,
        error_code: Option<&str>,
        journal: &mut Journal,
        now_ms: u64,
    ) -> Result<JobResultAck, SessionError> {
        self.ensure_owned(job_id)?;

        if let Some(code) = error_code {
            agent_contracts::validate_error_code(code, "error_code")?;
        }

        let current = journal
            .get(job_id)
            .ok_or_else(|| SessionError::Journal(JournalError::NotFound(job_id.to_owned())))?;
        if current.state.is_terminal() {
            return Ok(JobResultAck {
                job_id: job_id.to_owned(),
                accepted: false,
                error_code: "job_terminal".to_owned(),
            });
        }

        let outcome = match status {
            ResultStatus::Unspecified => return Err(SessionError::UnspecifiedResultStatus),
            ResultStatus::Ok => journal.mark_succeeded(job_id, now_ms),
            ResultStatus::Failed => {
                let code = error_code.ok_or(SessionError::MissingErrorCode)?;
                journal.mark_failed(job_id, code, now_ms)
            }
            ResultStatus::Denied => journal.mark_failed(job_id, "policy_denied", now_ms),
            ResultStatus::Timeout => journal.mark_unknown_outcome(job_id, "timeout", now_ms),
            ResultStatus::UnknownOutcome => journal.mark_unknown_outcome(
                job_id,
                error_code.unwrap_or("unknown_outcome"),
                now_ms,
            ),
        };

        match outcome {
            Ok(_) => Ok(JobResultAck {
                job_id: job_id.to_owned(),
                accepted: true,
                error_code: String::new(),
            }),
            Err(JournalError::InvalidTransition { .. }) => Ok(JobResultAck {
                job_id: job_id.to_owned(),
                accepted: false,
                error_code: "invalid_transition".to_owned(),
            }),
            Err(error) => Err(SessionError::Journal(error)),
        }
    }

    /// Cancel an assignment that has not been dispatched. A running blocking
    /// operation cannot be cancelled safely, so the request is refused.
    pub fn cancel(
        &mut self,
        request: &JobCancellation,
        journal: &mut Journal,
        now_ms: u64,
    ) -> Result<JobCancellationAck, SessionError> {
        self.ensure_owned(&request.job_id)?;
        let record = journal
            .get(&request.job_id)
            .ok_or_else(|| SessionError::Journal(JournalError::NotFound(request.job_id.clone())))?;
        match record.state {
            JobState::Assigned => {
                journal.cancel(&request.job_id, now_ms)?;
                Ok(JobCancellationAck {
                    job_id: request.job_id.clone(),
                    accepted: true,
                    error_code: String::new(),
                })
            }
            JobState::Running => Ok(JobCancellationAck {
                job_id: request.job_id.clone(),
                accepted: false,
                error_code: "cancel_running_unsupported".to_owned(),
            }),
            _ => Ok(JobCancellationAck {
                job_id: request.job_id.clone(),
                accepted: false,
                error_code: "job_terminal".to_owned(),
            }),
        }
    }

    /// Accept a heartbeat with a strictly increasing sequence number.
    pub fn heartbeat(
        &mut self,
        heartbeat: &Heartbeat,
        now_ms: u64,
    ) -> Result<HeartbeatAck, SessionError> {
        self.ensure_active(now_ms)?;
        if heartbeat.session_id != self.session_id {
            return Err(SessionError::SessionInactive);
        }
        if heartbeat.sequence <= self.last_heartbeat_sequence {
            return Err(SessionError::HeartbeatReplay(heartbeat.sequence));
        }
        self.last_heartbeat_sequence = heartbeat.sequence;
        Ok(HeartbeatAck {
            session_id: self.session_id.clone(),
            sequence: heartbeat.sequence,
            server_time_unix_ms: now_ms,
        })
    }

    fn ensure_active(&self, now_ms: u64) -> Result<(), SessionError> {
        if self.is_active(now_ms) {
            Ok(())
        } else {
            Err(SessionError::SessionExpired)
        }
    }

    fn ensure_owned(&self, job_id: &str) -> Result<(), SessionError> {
        if self.owned_jobs.contains(job_id) {
            Ok(())
        } else {
            Err(SessionError::JobNotOwned(job_id.to_owned()))
        }
    }

    fn validate_assignment_time(
        &self,
        assignment: &JobAssignment,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        if assignment.issued_at_unix_ms == 0 || assignment.expires_at_unix_ms == 0 {
            return Err(SessionError::InvalidAssignmentTime);
        }
        if assignment.expires_at_unix_ms <= assignment.issued_at_unix_ms {
            return Err(SessionError::InvalidAssignmentTime);
        }
        if assignment.issued_at_unix_ms > now_ms.saturating_add(MAX_CLOCK_SKEW_MS) {
            return Err(SessionError::InvalidAssignmentTime);
        }
        if assignment.expires_at_unix_ms <= now_ms {
            return Err(SessionError::AssignmentExpired);
        }
        Ok(())
    }

    fn validate_parameters(&self, assignment: &JobAssignment) -> Result<String, SessionError> {
        // Arguments are validated by the operation's own typed rules and then
        // bound to the signed grant through the shared canonical hash.
        let operation = OperationId::parse(&assignment.operation_id)
            .ok_or_else(|| SessionError::UnknownOperation(assignment.operation_id.clone()))?;
        let arguments: serde_json::Value = if assignment.arguments_json.is_empty() {
            serde_json::Value::Object(serde_json::Map::new())
        } else {
            serde_json::from_slice(&assignment.arguments_json)
                .map_err(|_| SessionError::UnsupportedArguments)?
        };
        operation
            .validate_arguments(&arguments)
            .map_err(|_| SessionError::UnsupportedArguments)?;
        let hash = agent_protocol::canonical_parameter_hash(&arguments)
            .map_err(|_| SessionError::UnsupportedArguments)?;
        if assignment.parameter_hash != hash {
            return Err(SessionError::ParameterHashMismatch);
        }
        Ok(hash)
    }

    fn ensure_nonce_unused(&mut self, nonce: &str) -> Result<(), SessionError> {
        if self.seen_nonces.contains_key(nonce) {
            return Err(SessionError::ReplayedAssignmentNonce);
        }
        if self.seen_nonces.len() >= MAX_ASSIGNMENT_NONCES {
            return Err(SessionError::NonceCapacityExhausted);
        }
        Ok(())
    }

    fn remember_nonce(&mut self, nonce: &str, now_ms: u64) {
        // Retain nonces only while an assignment could still be replayed.
        let expiry = now_ms.saturating_add(MAX_CLOCK_SKEW_MS);
        self.seen_nonces
            .retain(|_, seen_expiry| *seen_expiry > now_ms);
        self.seen_nonces.insert(nonce.to_owned(), expiry);
    }

    fn in_flight(&self, journal: &Journal) -> usize {
        self.owned_jobs
            .iter()
            .filter_map(|job_id| journal.get(job_id))
            .filter(|record| matches!(record.state, JobState::Assigned | JobState::Running))
            .count()
    }
}

pub const BACKOFF_BASE_MS: u64 = 250;
pub const BACKOFF_MAX_MS: u64 = 30_000;
pub const MAX_BACKOFF_ATTEMPTS: u32 = 16;

/// Deterministic, bounded exponential reconnect backoff.
///
/// The reconnect loop itself is not part of this crate; this value only bounds
/// how long a caller should wait. It never waits longer than [`BACKOFF_MAX_MS`]
/// and refuses to keep retrying after [`MAX_BACKOFF_ATTEMPTS`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectBackoff {
    base_ms: u64,
    max_ms: u64,
    attempts: u32,
}

impl Default for ReconnectBackoff {
    fn default() -> Self {
        Self::new()
    }
}

impl ReconnectBackoff {
    pub fn new() -> Self {
        Self {
            base_ms: BACKOFF_BASE_MS,
            max_ms: BACKOFF_MAX_MS,
            attempts: 0,
        }
    }

    pub fn with_bounds(base_ms: u64, max_ms: u64) -> Self {
        let base = base_ms.max(1);
        Self {
            base_ms: base,
            max_ms: max_ms.max(base),
            attempts: 0,
        }
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Return the next delay in milliseconds, or `None` when the attempt budget
    /// is exhausted. The caller must still decide whether to retry.
    pub fn next_delay_ms(&mut self) -> Option<u64> {
        if self.attempts >= MAX_BACKOFF_ATTEMPTS {
            return None;
        }
        let exponent = self.attempts.min(32);
        let delay = self
            .base_ms
            .saturating_mul(1u64 << exponent.min(20))
            .min(self.max_ms);
        self.attempts = self.attempts.saturating_add(1);
        Some(delay)
    }

    pub fn reset(&mut self) {
        self.attempts = 0;
    }
}

/// The SHA-256 of the canonical empty parameter object `{}`.
pub fn canonical_empty_parameter_hash() -> String {
    sha256_hex(CANONICAL_EMPTY_ARGUMENTS)
}

fn sha256_hex(input: &[u8]) -> String {
    hex(&Sha256::digest(input))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut output, "{byte:02x}").expect("writing to a String cannot fail");
    }
    output
}

fn random_id(prefix: &str) -> String {
    let mut bytes = [0u8; 16];
    // A session identifier is not a secret, but it must be unpredictable. If
    // the OS RNG is unavailable the process cannot establish a safe session.
    getrandom::fill(&mut bytes).expect("operating-system randomness is required");
    format!("{prefix}{}", hex(&bytes))
}

impl fmt::Display for SessionConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "heartbeat={}ms ttl={}ms max_in_flight={}",
            self.heartbeat_interval_ms, self.session_ttl_ms, self.max_in_flight
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_contracts::PROTOCOL_VERSION;
    use agent_enrollment::{EnrollmentAuthority, MIN_TTL_MS};
    use std::path::PathBuf;

    struct TempJournal {
        directory: PathBuf,
        path: PathBuf,
    }

    impl TempJournal {
        fn new(label: &str) -> Self {
            let unique = format!(
                "agent-session-{label}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("clock")
                    .as_nanos()
            );
            let directory = std::env::temp_dir().join(unique);
            std::fs::create_dir_all(&directory).expect("temp dir");
            let path = directory.join("journal.jsonl");
            Self { directory, path }
        }
    }

    impl Drop for TempJournal {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }

    fn capabilities(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    fn authority() -> (EnrollmentAuthority, String) {
        let mut authority = EnrollmentAuthority::new();
        let issued = authority
            .issue(
                "tenant-a",
                "host-1",
                "prod",
                capabilities(&["host.uptime.inspect", "host.memory.inspect"]),
                MIN_TTL_MS,
                1_000,
            )
            .expect("issue");
        let secret = issued.expose_secret().to_owned();
        (authority, secret)
    }

    fn hello(token: &str) -> AgentHello {
        AgentHello {
            agent_id: "agent-1".to_owned(),
            tenant_id: "tenant-a".to_owned(),
            host_id: "host-1".to_owned(),
            environment: "prod".to_owned(),
            enrollment_token: token.to_owned(),
            requested_capabilities: vec![
                "host.uptime.inspect".to_owned(),
                "host.memory.inspect".to_owned(),
            ],
            nonce: "hello-nonce".to_owned(),
            sent_at_unix_ms: 1_000,
        }
    }

    fn establish(authority: &mut EnrollmentAuthority, token: &str, now_ms: u64) -> AgentSession {
        AgentSession::establish(
            PROTOCOL_VERSION,
            &hello(token),
            authority,
            SessionConfig::default(),
            now_ms,
        )
        .expect("session")
    }

    fn assignment(job_id: &str, operation: &str) -> JobAssignment {
        JobAssignment {
            job_id: job_id.to_owned(),
            operation_id: operation.to_owned(),
            operation_version: 1,
            parameter_hash: canonical_empty_parameter_hash(),
            arguments_json: b"{}".to_vec(),
            issued_at_unix_ms: 2_000,
            expires_at_unix_ms: 60_000,
            nonce: format!("assign-{job_id}"),
            playbook_version: 0,
            authorization_json: Vec::new(),
        }
    }

    #[test]
    fn protocol_version_mismatch_does_not_consume_the_token() {
        let (mut authority, token) = authority();
        let error = AgentSession::establish(
            2,
            &hello(&token),
            &mut authority,
            SessionConfig::default(),
            2_000,
        )
        .expect_err("version");
        assert_eq!(error.code(), "contract_invalid");
        assert_eq!(authority.len(), 1);

        establish(&mut authority, &token, 2_000);
    }

    #[test]
    fn session_binds_enrollment_identity_and_capabilities() {
        let (mut authority, token) = authority();
        let session = establish(&mut authority, &token, 2_000);
        assert_eq!(session.tenant_id(), "tenant-a");
        assert_eq!(session.host_id(), "host-1");
        assert_eq!(session.environment(), "prod");
        assert_eq!(session.agent_id(), "agent-1");
        assert!(session.capabilities().contains("host.uptime.inspect"));
        assert!(session.session_id().starts_with("ses_"));
        assert!(session.is_active(2_000));

        let hello = session.server_hello(2_001);
        assert_eq!(hello.session_id, session.session_id());
        assert_eq!(hello.heartbeat_interval_ms, DEFAULT_HEARTBEAT_INTERVAL_MS);
        assert!(hello.denial_code.is_empty());
    }

    #[test]
    fn token_cannot_establish_a_second_session() {
        let (mut authority, token) = authority();
        let _ = establish(&mut authority, &token, 2_000);
        let error = AgentSession::establish(
            PROTOCOL_VERSION,
            &hello(&token),
            &mut authority,
            SessionConfig::default(),
            2_100,
        )
        .expect_err("reuse");
        assert_eq!(error.code(), "enrollment_already_consumed");
    }

    #[test]
    fn assignment_is_persisted_before_dispatch_and_marked_running() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("assign");
        let mut journal = Journal::open(&temp.path).expect("journal");

        let outcome = session
            .accept_assignment(
                &assignment("job-1", "host.uptime.inspect"),
                &mut journal,
                2_000,
            )
            .expect("accept");
        assert!(outcome.should_dispatch());
        assert_eq!(outcome.record().state, JobState::Assigned);

        // Reopen the journal to prove the intent was durable before dispatch.
        drop(journal);
        let mut journal = Journal::open(&temp.path).expect("reopen");
        assert_eq!(journal.get("job-1").expect("job").state, JobState::Assigned);

        let running = session
            .mark_running("job-1", &mut journal, 2_010)
            .expect("running");
        assert_eq!(running.state, JobState::Running);
        assert_eq!(running.attempts, 1);
    }

    #[test]
    fn duplicate_assignment_is_idempotent_and_not_dispatched_twice() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("duplicate");
        let mut journal = Journal::open(&temp.path).expect("journal");
        let assignment = assignment("job-1", "host.uptime.inspect");

        let first = session
            .accept_assignment(&assignment, &mut journal, 2_000)
            .expect("first");
        assert!(first.should_dispatch());

        let second = session
            .accept_assignment(&assignment, &mut journal, 2_001)
            .expect("second");
        assert!(!second.should_dispatch());
        assert!(matches!(second, AssignmentOutcome::Duplicate(_)));
        assert_eq!(journal.len(), 1);
    }

    #[test]
    fn conflicting_intent_for_the_same_job_is_rejected() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("conflict");
        let mut journal = Journal::open(&temp.path).expect("journal");

        session
            .accept_assignment(
                &assignment("job-1", "host.uptime.inspect"),
                &mut journal,
                2_000,
            )
            .expect("first");

        let mut conflicting = assignment("job-1", "host.memory.inspect");
        conflicting.nonce = "different-nonce".to_owned();
        let error = session
            .accept_assignment(&conflicting, &mut journal, 2_001)
            .expect_err("conflict");
        assert!(matches!(
            error,
            SessionError::Journal(JournalError::Conflict(_))
        ));
    }

    #[test]
    fn unsupported_operation_version_and_capability_are_rejected() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("operation");
        let mut journal = Journal::open(&temp.path).expect("journal");

        let mut unknown = assignment("job-1", "query_db");
        unknown.nonce = "n1".to_owned();
        assert!(matches!(
            session.accept_assignment(&unknown, &mut journal, 2_000),
            Err(SessionError::UnknownOperation(_))
        ));

        let mut version = assignment("job-2", "host.uptime.inspect");
        version.operation_version = 2;
        version.nonce = "n2".to_owned();
        assert!(matches!(
            session.accept_assignment(&version, &mut journal, 2_000),
            Err(SessionError::UnsupportedOperationVersion { .. })
        ));

        // `host.network.inspect` is a registered operation but was not granted.
        let mut capability = assignment("job-3", "host.network.inspect");
        capability.nonce = "n3".to_owned();
        assert!(matches!(
            session.accept_assignment(&capability, &mut journal, 2_000),
            Err(SessionError::CapabilityNotGranted(_))
        ));
        assert_eq!(journal.len(), 0);
    }

    #[test]
    fn expired_assignments_and_bad_parameter_hashes_are_rejected() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("validation");
        let mut journal = Journal::open(&temp.path).expect("journal");

        let mut expired = assignment("job-1", "host.uptime.inspect");
        expired.issued_at_unix_ms = 1_000;
        expired.expires_at_unix_ms = 2_000;
        assert!(matches!(
            session.accept_assignment(&expired, &mut journal, 2_000),
            Err(SessionError::AssignmentExpired)
        ));

        let mut bad_hash = assignment("job-2", "host.uptime.inspect");
        bad_hash.nonce = "n2".to_owned();
        bad_hash.parameter_hash = "0".repeat(64);
        assert!(matches!(
            session.accept_assignment(&bad_hash, &mut journal, 2_000),
            Err(SessionError::ParameterHashMismatch)
        ));

        let mut bad_args = assignment("job-3", "host.uptime.inspect");
        bad_args.nonce = "n3".to_owned();
        bad_args.arguments_json = br#"{"path":"/etc/shadow"}"#.to_vec();
        assert!(matches!(
            session.accept_assignment(&bad_args, &mut journal, 2_000),
            Err(SessionError::UnsupportedArguments)
        ));
        assert_eq!(journal.len(), 0);
    }

    #[test]
    fn helper_backed_operation_arguments_are_typed_and_hash_bound() {
        let mut authority = EnrollmentAuthority::new();
        let issued = authority
            .issue(
                "tenant-a",
                "host-1",
                "prod",
                capabilities(&["service.restart"]),
                MIN_TTL_MS,
                1_000,
            )
            .expect("issue");
        let token = issued.expose_secret().to_owned();
        let mut hello = hello(&token);
        hello.requested_capabilities = vec!["service.restart".to_owned()];
        let mut session = AgentSession::establish(
            PROTOCOL_VERSION,
            &hello,
            &mut authority,
            SessionConfig::default(),
            2_000,
        )
        .expect("session");
        let temp = TempJournal::new("restart-arguments");
        let mut journal = Journal::open(&temp.path).expect("journal");

        let arguments = serde_json::json!({"unit": "worker.service"});
        let hash = agent_protocol::canonical_parameter_hash(&arguments).expect("hash");
        let mut valid = assignment("job-1", "service.restart");
        valid.parameter_hash = hash.clone();
        valid.arguments_json = serde_json::to_vec(&arguments).expect("json");
        session
            .accept_assignment(&valid, &mut journal, 2_000)
            .expect("accepted");

        // Different arguments never match the same grant hash.
        let mut mismatched = assignment("job-2", "service.restart");
        mismatched.nonce = "assign-n2".to_owned();
        mismatched.arguments_json = br#"{"unit":"other.service"}"#.to_vec();
        mismatched.parameter_hash = hash;
        assert!(matches!(
            session.accept_assignment(&mismatched, &mut journal, 2_000),
            Err(SessionError::ParameterHashMismatch)
        ));

        // Typed validation rejects a shell fragment even with a matching hash.
        let injected = serde_json::json!({"unit": "worker.service; id"});
        let mut invalid = assignment("job-3", "service.restart");
        invalid.nonce = "assign-n3".to_owned();
        invalid.arguments_json = serde_json::to_vec(&injected).expect("json");
        invalid.parameter_hash = agent_protocol::canonical_parameter_hash(&injected).expect("hash");
        assert!(matches!(
            session.accept_assignment(&invalid, &mut journal, 2_000),
            Err(SessionError::UnsupportedArguments)
        ));
    }

    #[test]
    fn replayed_assignment_nonce_for_a_new_job_is_rejected() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("nonce");
        let mut journal = Journal::open(&temp.path).expect("journal");

        let first = assignment("job-1", "host.uptime.inspect");
        session
            .accept_assignment(&first, &mut journal, 2_000)
            .expect("first");

        let mut second = assignment("job-2", "host.uptime.inspect");
        second.nonce = first.nonce.clone();
        assert!(matches!(
            session.accept_assignment(&second, &mut journal, 2_001),
            Err(SessionError::ReplayedAssignmentNonce)
        ));
        assert_eq!(journal.len(), 1);
    }

    #[test]
    fn results_map_to_terminal_states_and_timeout_is_unknown() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("results");
        let mut journal = Journal::open(&temp.path).expect("journal");

        for (job_id, status, code) in [
            ("job-ok", ResultStatus::Ok, None),
            ("job-failed", ResultStatus::Failed, Some("execution_error")),
            ("job-timeout", ResultStatus::Timeout, None),
            (
                "job-unknown",
                ResultStatus::UnknownOutcome,
                Some("transport_lost"),
            ),
        ] {
            let mut assignment = assignment(job_id, "host.uptime.inspect");
            assignment.nonce = format!("nonce-{job_id}");
            session
                .accept_assignment(&assignment, &mut journal, 2_000)
                .expect("accept");
            session
                .mark_running(job_id, &mut journal, 2_010)
                .expect("running");
            let ack = session
                .record_result(job_id, status, code, &mut journal, 2_020)
                .expect("result");
            assert!(ack.accepted);
        }

        assert_eq!(
            journal.get("job-ok").expect("job").state,
            JobState::Succeeded
        );
        assert_eq!(
            journal.get("job-failed").expect("job").state,
            JobState::Failed
        );
        assert_eq!(
            journal.get("job-timeout").expect("job").state,
            JobState::UnknownOutcome
        );
        assert_eq!(
            journal
                .get("job-timeout")
                .expect("job")
                .last_error_code
                .as_deref(),
            Some("timeout")
        );
        assert_eq!(
            journal.get("job-unknown").expect("job").state,
            JobState::UnknownOutcome
        );

        // A duplicate result is acknowledged but does not rewrite the record.
        let ack = session
            .record_result("job-ok", ResultStatus::Ok, None, &mut journal, 2_030)
            .expect("duplicate");
        assert!(!ack.accepted);
        assert_eq!(ack.error_code, "job_terminal");
    }

    #[test]
    fn failed_result_requires_an_error_code() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("missing-code");
        let mut journal = Journal::open(&temp.path).expect("journal");
        session
            .accept_assignment(
                &assignment("job-1", "host.uptime.inspect"),
                &mut journal,
                2_000,
            )
            .expect("accept");
        session
            .mark_running("job-1", &mut journal, 2_010)
            .expect("running");

        let error = session
            .record_result("job-1", ResultStatus::Failed, None, &mut journal, 2_020)
            .expect_err("missing code");
        assert!(matches!(error, SessionError::MissingErrorCode));
        assert_eq!(journal.get("job-1").expect("job").state, JobState::Running);
    }

    #[test]
    fn cancellation_is_accepted_only_before_dispatch() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("cancel");
        let mut journal = Journal::open(&temp.path).expect("journal");

        session
            .accept_assignment(
                &assignment("job-1", "host.uptime.inspect"),
                &mut journal,
                2_000,
            )
            .expect("accept");
        let ack = session
            .cancel(
                &JobCancellation {
                    job_id: "job-1".to_owned(),
                    reason_code: "operator".to_owned(),
                    requested_at_unix_ms: 2_010,
                },
                &mut journal,
                2_010,
            )
            .expect("cancel");
        assert!(ack.accepted);
        assert_eq!(
            journal.get("job-1").expect("job").state,
            JobState::Cancelled
        );

        let mut running = assignment("job-2", "host.uptime.inspect");
        running.nonce = "n2".to_owned();
        session
            .accept_assignment(&running, &mut journal, 2_000)
            .expect("accept");
        session
            .mark_running("job-2", &mut journal, 2_010)
            .expect("running");
        let ack = session
            .cancel(
                &JobCancellation {
                    job_id: "job-2".to_owned(),
                    reason_code: "operator".to_owned(),
                    requested_at_unix_ms: 2_020,
                },
                &mut journal,
                2_020,
            )
            .expect("cancel");
        assert!(!ack.accepted);
        assert_eq!(ack.error_code, "cancel_running_unsupported");
    }

    #[test]
    fn heartbeats_require_strictly_increasing_sequences() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let session_id = session.session_id().to_owned();

        let ack = session
            .heartbeat(
                &Heartbeat {
                    session_id: session_id.clone(),
                    sequence: 1,
                    sent_at_unix_ms: 2_100,
                },
                2_100,
            )
            .expect("heartbeat");
        assert_eq!(ack.sequence, 1);

        assert!(matches!(
            session.heartbeat(
                &Heartbeat {
                    session_id: session_id.clone(),
                    sequence: 1,
                    sent_at_unix_ms: 2_200,
                },
                2_200
            ),
            Err(SessionError::HeartbeatReplay(1))
        ));
        session
            .heartbeat(
                &Heartbeat {
                    session_id,
                    sequence: 2,
                    sent_at_unix_ms: 2_300,
                },
                2_300,
            )
            .expect("next heartbeat");
    }

    #[test]
    fn expired_session_rejects_work_and_never_touches_the_journal() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("expired");
        let mut journal = Journal::open(&temp.path).expect("journal");
        let expires = session.expires_at_unix_ms();

        assert!(matches!(
            session.accept_assignment(
                &assignment("job-1", "host.uptime.inspect"),
                &mut journal,
                expires
            ),
            Err(SessionError::SessionExpired)
        ));
        assert_eq!(journal.len(), 0);
    }

    #[test]
    fn in_flight_limit_is_enforced() {
        let (mut authority, token) = authority();
        let mut session = AgentSession::establish(
            PROTOCOL_VERSION,
            &hello(&token),
            &mut authority,
            SessionConfig {
                max_in_flight: 1,
                ..SessionConfig::default()
            },
            2_000,
        )
        .expect("session");
        let temp = TempJournal::new("inflight");
        let mut journal = Journal::open(&temp.path).expect("journal");

        session
            .accept_assignment(
                &assignment("job-1", "host.uptime.inspect"),
                &mut journal,
                2_000,
            )
            .expect("first");
        let mut second = assignment("job-2", "host.uptime.inspect");
        second.nonce = "n2".to_owned();
        assert!(matches!(
            session.accept_assignment(&second, &mut journal, 2_001),
            Err(SessionError::InFlightLimit(1))
        ));
        assert_eq!(journal.len(), 1);
    }

    #[test]
    fn jobs_from_another_session_cannot_be_mutated() {
        let (mut authority, token) = authority();
        let mut session = establish(&mut authority, &token, 2_000);
        let temp = TempJournal::new("ownership");
        let mut journal = Journal::open(&temp.path).expect("journal");

        session
            .accept_assignment(
                &assignment("job-1", "host.uptime.inspect"),
                &mut journal,
                2_000,
            )
            .expect("accept");
        let error = session
            .mark_running("job-other", &mut journal, 2_010)
            .expect_err("not owned");
        assert!(matches!(error, SessionError::JobNotOwned(_)));
    }

    #[test]
    fn empty_parameter_hash_is_stable() {
        assert_eq!(canonical_empty_parameter_hash(), EMPTY_PARAMETER_HASH);
        assert_eq!(
            canonical_empty_parameter_hash(),
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
        );
    }

    struct FakeResumer {
        session_id: String,
        token_hash: String,
        revoked: bool,
        expired: bool,
        rotated_hash: Option<String>,
    }

    impl FakeResumer {
        fn new(token: &str) -> Self {
            Self {
                session_id: "ses_1".to_owned(),
                token_hash: hash_session_token(token),
                revoked: false,
                expired: false,
                rotated_hash: None,
            }
        }
    }

    impl SessionResumer for FakeResumer {
        fn resume(
            &mut self,
            token: &str,
            session_id: &str,
            new_token_hash: &str,
            binding: &EnrollmentBinding,
            now_ms: u64,
        ) -> Result<SessionResumeIdentity, SessionResumeError> {
            if !session_token_is_well_formed(token) {
                return Err(SessionResumeError::MalformedToken);
            }
            if hash_session_token(token) != self.token_hash || session_id != self.session_id {
                return Err(SessionResumeError::UnknownToken);
            }
            if self.revoked {
                return Err(SessionResumeError::Revoked);
            }
            if self.expired || now_ms >= 60_000 {
                return Err(SessionResumeError::Expired);
            }
            if binding.tenant_id != "tenant-a"
                || binding.host_id != "host-1"
                || binding.environment != "prod"
                || binding.agent_id != "agent-1"
            {
                return Err(SessionResumeError::BindingMismatch);
            }
            for capability in &binding.requested_capabilities {
                if !capabilities(&["host.uptime.inspect", "host.memory.inspect"])
                    .contains(capability)
                {
                    return Err(SessionResumeError::BindingMismatch);
                }
            }
            self.rotated_hash = Some(new_token_hash.to_owned());
            Ok(SessionResumeIdentity {
                tenant_id: "tenant-a".to_owned(),
                host_id: "host-1".to_owned(),
                environment: "prod".to_owned(),
                agent_id: "agent-1".to_owned(),
                capabilities: capabilities(&["host.uptime.inspect", "host.memory.inspect"]),
                expires_at_unix_ms: 60_000,
            })
        }
    }

    fn resume_hello(token: &str) -> ResumeHello {
        ResumeHello {
            session_id: "ses_1".to_owned(),
            agent_id: "agent-1".to_owned(),
            tenant_id: "tenant-a".to_owned(),
            host_id: "host-1".to_owned(),
            environment: "prod".to_owned(),
            resume_token: token.to_owned(),
            requested_capabilities: vec![
                "host.uptime.inspect".to_owned(),
                "host.memory.inspect".to_owned(),
            ],
            nonce: "resume-nonce".to_owned(),
            sent_at_unix_ms: 2_000,
        }
    }

    #[test]
    fn resume_rotates_the_token_and_preserves_identity() {
        let token = generate_session_token().expect("token");
        let mut resumer = FakeResumer::new(&token);
        let session = AgentSession::resume(
            PROTOCOL_VERSION,
            &resume_hello(&token),
            &mut resumer,
            SessionConfig::default(),
            2_000,
        )
        .expect("resume");
        assert!(session.is_resumed());
        assert_eq!(session.session_id(), "ses_1");
        assert_eq!(session.agent_id(), "agent-1");
        assert_ne!(session.resume_token(), token);
        assert_eq!(
            resumer.rotated_hash.as_deref(),
            Some(session.resume_token_hash().as_str())
        );
        let hello = session.server_hello(2_001);
        assert!(hello.resumed);
        assert_eq!(hello.session_resume_token, session.resume_token());
        assert!(hello.denial_code.is_empty());
    }

    #[test]
    fn resume_rejects_unknown_revoked_expired_and_mismatched_requests() {
        let token = generate_session_token().expect("token");
        let mut wrong_token = FakeResumer::new(&token);
        let mut request = resume_hello(&generate_session_token().expect("other"));
        let error = AgentSession::resume(
            PROTOCOL_VERSION,
            &request,
            &mut wrong_token,
            SessionConfig::default(),
            2_000,
        )
        .expect_err("unknown");
        assert!(matches!(
            error,
            SessionError::Resume(SessionResumeError::UnknownToken)
        ));

        let mut revoked = FakeResumer::new(&token);
        revoked.revoked = true;
        let error = AgentSession::resume(
            PROTOCOL_VERSION,
            &resume_hello(&token),
            &mut revoked,
            SessionConfig::default(),
            2_000,
        )
        .expect_err("revoked");
        assert!(matches!(
            error,
            SessionError::Resume(SessionResumeError::Revoked)
        ));

        let mut expired = FakeResumer::new(&token);
        expired.expired = true;
        let error = AgentSession::resume(
            PROTOCOL_VERSION,
            &resume_hello(&token),
            &mut expired,
            SessionConfig::default(),
            2_000,
        )
        .expect_err("expired");
        assert!(matches!(
            error,
            SessionError::Resume(SessionResumeError::Expired)
        ));

        let mut mismatched = FakeResumer::new(&token);
        request = resume_hello(&token);
        request.tenant_id = "tenant-b".to_owned();
        let error = AgentSession::resume(
            PROTOCOL_VERSION,
            &request,
            &mut mismatched,
            SessionConfig::default(),
            2_000,
        )
        .expect_err("mismatch");
        assert!(matches!(
            error,
            SessionError::Resume(SessionResumeError::BindingMismatch)
        ));
    }

    #[test]
    fn reconnect_backoff_is_bounded_and_exhausts() {
        let mut backoff = ReconnectBackoff::with_bounds(100, 1_000);
        assert_eq!(backoff.next_delay_ms(), Some(100));
        assert_eq!(backoff.next_delay_ms(), Some(200));
        assert_eq!(backoff.next_delay_ms(), Some(400));
        assert_eq!(backoff.next_delay_ms(), Some(800));
        assert_eq!(backoff.next_delay_ms(), Some(1_000));
        assert_eq!(backoff.next_delay_ms(), Some(1_000));
        backoff.reset();
        assert_eq!(backoff.attempts(), 0);
        assert_eq!(backoff.next_delay_ms(), Some(100));

        let mut exhausted = ReconnectBackoff::new();
        for _ in 0..MAX_BACKOFF_ATTEMPTS {
            assert!(exhausted.next_delay_ms().is_some());
        }
        assert_eq!(exhausted.next_delay_ms(), None);
    }
}
