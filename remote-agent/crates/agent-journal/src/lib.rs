//! Durable, append-only job journal for the unprivileged node agent.
//!
//! A caller must persist an [`JobIntent`] in this journal before dispatching the
//! operation. The journal records the immutable intent and a monotonic state
//! machine. If the agent crashes while a job is `running`, reopening the journal
//! leaves that job in `running`; [`Journal::recover_running`] reconciles it as
//! `unknown_outcome`, and a non-idempotent job in that state cannot be retried.
//!
//! The journal is a local file, not a distributed database. It holds one
//! exclusive advisory lock for the lifetime of the [`Journal`] value, appends one
//! JSON entry per transition, and calls `sync_data` before returning success.
//! It does not provide an outbox, cross-process transaction, or replication.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use agent_protocol::{OperationId, OperationSpec};
use serde::{Deserialize, Serialize};

pub const JOURNAL_SCHEMA_VERSION: u32 = 1;
pub const MAX_JOB_ID_CHARS: usize = 128;
pub const MAX_ERROR_CODE_CHARS: usize = 64;
pub const MAX_ATTEMPTS: u32 = 100;
pub const MAX_LINE_BYTES: usize = 64 * 1024;
pub const MAX_ENTRIES: usize = 1_000_000;

/// Lifecycle of one typed operation.
///
/// `unknown_outcome` means the request may have reached the host. It is not a
/// success, a failure, or a licence to retry blindly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Assigned,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    UnknownOutcome,
}

impl JobState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Assigned => "assigned",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::UnknownOutcome => "unknown_outcome",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

impl fmt::Display for JobState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Immutable identity of a job.
///
/// The parameter hash is a lowercase 64-character SHA-256 hex digest supplied by
/// the caller. This crate deliberately does not compute it; the future grant and
/// transport layer must derive it from the exact canonical parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobIntent {
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
}

impl JobIntent {
    /// Build an intent for a registered operation at its registry version.
    pub fn new(
        job_id: impl Into<String>,
        operation: OperationId,
        parameter_hash: impl Into<String>,
    ) -> Result<Self, JournalError> {
        let spec = operation.spec();
        let intent = Self {
            job_id: job_id.into(),
            operation_id: operation.as_str().to_owned(),
            operation_version: spec.version,
            parameter_hash: parameter_hash.into(),
        };
        intent.validate()?;
        Ok(intent)
    }

    /// Validate the intent and return the matching registry specification.
    pub fn validate(&self) -> Result<OperationSpec, JournalError> {
        validate_job_id(&self.job_id)?;
        let operation = OperationId::parse(&self.operation_id).ok_or_else(|| {
            JournalError::InvalidIntent(format!(
                "operation `{}` is not registered by this agent",
                self.operation_id
            ))
        })?;
        let spec = operation.spec();
        if self.operation_version != spec.version {
            return Err(JournalError::InvalidIntent(format!(
                "operation `{}` version {} is not supported; expected version {}",
                self.operation_id, self.operation_version, spec.version
            )));
        }
        validate_parameter_hash(&self.parameter_hash)?;
        Ok(spec)
    }
}

/// Persisted job record. Callers should obtain and mutate records through
/// [`Journal`], not by constructing this type directly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRecord {
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
    pub idempotent: bool,
    pub state: JobState,
    pub attempts: u32,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    /// A bounded machine code such as `timeout`, never a raw error message.
    pub last_error_code: Option<String>,
}

impl JobRecord {
    /// Retry is allowed only when the outcome is unknown *and* the operation is
    /// declared idempotent by the registry.
    pub const fn retry_allowed(&self) -> bool {
        matches!(self.state, JobState::UnknownOutcome) && self.idempotent
    }

    fn matches_intent(&self, intent: &JobIntent) -> bool {
        self.operation_id == intent.operation_id
            && self.operation_version == intent.operation_version
            && self.parameter_hash == intent.parameter_hash
    }
}

/// Result of an idempotent assignment attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssignOutcome {
    Created(JobRecord),
    AlreadyAssigned(JobRecord),
}

impl AssignOutcome {
    pub fn record(&self) -> &JobRecord {
        match self {
            Self::Created(record) | Self::AlreadyAssigned(record) => record,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    #[error("journal I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("journal record could not be serialized: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("journal is already locked by another open process or handle: {0}")]
    LockedAt(PathBuf),
    #[error("journal schema version {0} is not supported")]
    SchemaUnsupported(u32),
    #[error("journal is corrupt: {0}")]
    Corrupt(String),
    #[error("journal exceeds the supported entry count")]
    JournalTooLarge,
    #[error("journal entry is {0} bytes, above the {MAX_LINE_BYTES}-byte bound")]
    RecordTooLarge(usize),
    #[error("invalid job intent: {0}")]
    InvalidIntent(String),
    #[error("job `{0}` already exists with a different intent")]
    Conflict(String),
    #[error("job `{0}` was not found")]
    NotFound(String),
    #[error("job `{job_id}` cannot move from {from} to {to}")]
    InvalidTransition {
        job_id: String,
        from: JobState,
        to: JobState,
    },
    #[error("job `{0}` is not idempotent and its outcome is unknown; automatic retry is refused")]
    RetryNotAllowed(String),
    #[error("invalid error code `{0}`")]
    InvalidErrorCode(String),
    #[error("job `{job_id}` cannot be resolved as {state} with the supplied error code")]
    InvalidResolution { job_id: String, state: JobState },
    #[error("job `{0}` reached the attempt limit of {MAX_ATTEMPTS}")]
    AttemptsExhausted(String),
}

#[derive(Debug, Serialize, Deserialize)]
struct JournalEntry {
    schema_version: u32,
    seq: u64,
    record: JobRecord,
}

/// File-backed journal. Dropping it releases the exclusive advisory lock.
#[derive(Debug)]
pub struct Journal {
    file: File,
    path: PathBuf,
    records: BTreeMap<String, JobRecord>,
    next_seq: u64,
}

impl Journal {
    /// Open or create a journal, acquire its exclusive lock, and replay entries.
    ///
    /// A trailing partial entry without a newline is treated as a torn append,
    /// truncated, and not replayed. Any complete but malformed entry fails closed.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, JournalError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }

        let existed = path.exists();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        lock_exclusive(&file, &path)?;
        let (records, next_seq, torn_tail) = replay(&file)?;
        if let Some(valid_len) = torn_tail {
            // A previous append was torn. Discard the incomplete record so the
            // next append starts on a clean line rather than concatenating onto
            // the partial bytes.
            file.set_len(valid_len)?;
            file.sync_data()?;
        }
        if !existed {
            sync_parent(&path)?;
        }
        Ok(Self {
            file,
            path,
            records,
            next_seq,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn get(&self, job_id: &str) -> Option<&JobRecord> {
        self.records.get(job_id)
    }

    pub fn list(&self) -> Vec<&JobRecord> {
        self.records.values().collect()
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Persist a new job intent. The record is durable before this returns
    /// `Created`, so the caller may dispatch only after a successful result.
    ///
    /// Assigning the same job ID with the same intent returns
    /// [`AssignOutcome::AlreadyAssigned`] and does not create a second record.
    pub fn assign(
        &mut self,
        intent: JobIntent,
        now_ms: u64,
    ) -> Result<AssignOutcome, JournalError> {
        let spec = intent.validate()?;
        if let Some(existing) = self.records.get(&intent.job_id) {
            if existing.matches_intent(&intent) {
                return Ok(AssignOutcome::AlreadyAssigned(existing.clone()));
            }
            return Err(JournalError::Conflict(intent.job_id));
        }

        let record = JobRecord {
            job_id: intent.job_id,
            operation_id: intent.operation_id,
            operation_version: intent.operation_version,
            parameter_hash: intent.parameter_hash,
            idempotent: spec.idempotent,
            state: JobState::Assigned,
            attempts: 0,
            created_at_unix_ms: now_ms,
            updated_at_unix_ms: now_ms,
            last_error_code: None,
        };
        self.persist(record.clone())?;
        Ok(AssignOutcome::Created(record))
    }

    /// Mark an assigned job as dispatched. This increments the attempt count and
    /// must happen only after the persisted assignment is in place.
    pub fn mark_running(&mut self, job_id: &str, now_ms: u64) -> Result<JobRecord, JournalError> {
        let mut record = self.require(job_id)?.clone();
        if record.state != JobState::Assigned {
            return Err(JournalError::InvalidTransition {
                job_id: job_id.to_owned(),
                from: record.state,
                to: JobState::Running,
            });
        }
        record.state = JobState::Running;
        record.attempts += 1;
        record.updated_at_unix_ms = now_ms;
        record.last_error_code = None;
        self.persist(record.clone())?;
        Ok(record)
    }

    /// Retry a job whose outcome is unknown. Only idempotent operations are
    /// allowed. The caller should use this instead of `mark_running`.
    pub fn begin_retry(&mut self, job_id: &str, now_ms: u64) -> Result<JobRecord, JournalError> {
        let mut record = self.require(job_id)?.clone();
        if record.state != JobState::UnknownOutcome {
            return Err(JournalError::InvalidTransition {
                job_id: job_id.to_owned(),
                from: record.state,
                to: JobState::Running,
            });
        }
        if !record.idempotent {
            return Err(JournalError::RetryNotAllowed(job_id.to_owned()));
        }
        if record.attempts >= MAX_ATTEMPTS {
            return Err(JournalError::AttemptsExhausted(job_id.to_owned()));
        }
        record.state = JobState::Running;
        record.attempts += 1;
        record.updated_at_unix_ms = now_ms;
        record.last_error_code = None;
        self.persist(record.clone())?;
        Ok(record)
    }

    pub fn mark_succeeded(&mut self, job_id: &str, now_ms: u64) -> Result<JobRecord, JournalError> {
        self.transition_to(
            job_id,
            JobState::Succeeded,
            None,
            now_ms,
            &[JobState::Running],
        )
    }

    pub fn mark_failed(
        &mut self,
        job_id: &str,
        error_code: impl Into<String>,
        now_ms: u64,
    ) -> Result<JobRecord, JournalError> {
        let error_code = error_code.into();
        validate_error_code(&error_code)?;
        self.transition_to(
            job_id,
            JobState::Failed,
            Some(error_code),
            now_ms,
            &[JobState::Running],
        )
    }

    /// Record that the operation may have reached the host but its result is not
    /// known. This is the required state after a transport timeout or crash.
    pub fn mark_unknown_outcome(
        &mut self,
        job_id: &str,
        error_code: impl Into<String>,
        now_ms: u64,
    ) -> Result<JobRecord, JournalError> {
        let error_code = error_code.into();
        validate_error_code(&error_code)?;
        self.transition_to(
            job_id,
            JobState::UnknownOutcome,
            Some(error_code),
            now_ms,
            &[JobState::Running],
        )
    }

    /// Cancel a job that has not been dispatched. A running job is not cancelled
    /// here; its outcome must first be resolved or marked unknown.
    pub fn cancel(&mut self, job_id: &str, now_ms: u64) -> Result<JobRecord, JournalError> {
        self.transition_to(
            job_id,
            JobState::Cancelled,
            None,
            now_ms,
            &[JobState::Assigned],
        )
    }

    /// Operator reconciliation of an unknown outcome. Only terminal resolutions
    /// are accepted.
    pub fn resolve_unknown(
        &mut self,
        job_id: &str,
        resolution: JobState,
        error_code: Option<String>,
        now_ms: u64,
    ) -> Result<JobRecord, JournalError> {
        if !resolution.is_terminal() {
            return Err(JournalError::InvalidTransition {
                job_id: job_id.to_owned(),
                from: JobState::UnknownOutcome,
                to: resolution,
            });
        }
        if let Some(code) = &error_code {
            validate_error_code(code)?;
        }
        let code_matches = match resolution {
            JobState::Succeeded | JobState::Cancelled => error_code.is_none(),
            JobState::Failed => error_code.is_some(),
            JobState::Assigned | JobState::Running | JobState::UnknownOutcome => false,
        };
        if !code_matches {
            return Err(JournalError::InvalidResolution {
                job_id: job_id.to_owned(),
                state: resolution,
            });
        }
        self.transition_to(
            job_id,
            resolution,
            error_code,
            now_ms,
            &[JobState::UnknownOutcome],
        )
    }

    /// Reconcile every `running` record as `unknown_outcome` after a restart.
    ///
    /// A running record found by a new process means the previous process did not
    /// durably record a terminal result. The operation may still be in flight or
    /// may have completed on the host, so a blind retry is unsafe for
    /// non-idempotent jobs.
    pub fn recover_running(&mut self, now_ms: u64) -> Result<Vec<JobRecord>, JournalError> {
        let job_ids: Vec<String> = self
            .records
            .values()
            .filter(|record| record.state == JobState::Running)
            .map(|record| record.job_id.clone())
            .collect();

        let mut recovered = Vec::with_capacity(job_ids.len());
        for job_id in job_ids {
            recovered.push(self.mark_unknown_outcome(&job_id, "agent_restarted", now_ms)?);
        }
        Ok(recovered)
    }

    fn require(&self, job_id: &str) -> Result<&JobRecord, JournalError> {
        self.records
            .get(job_id)
            .ok_or_else(|| JournalError::NotFound(job_id.to_owned()))
    }

    fn transition_to(
        &mut self,
        job_id: &str,
        to: JobState,
        error_code: Option<String>,
        now_ms: u64,
        allowed_from: &[JobState],
    ) -> Result<JobRecord, JournalError> {
        let mut record = self.require(job_id)?.clone();
        if !allowed_from.contains(&record.state) {
            return Err(JournalError::InvalidTransition {
                job_id: job_id.to_owned(),
                from: record.state,
                to,
            });
        }
        record.state = to;
        record.updated_at_unix_ms = now_ms;
        record.last_error_code = error_code;
        self.persist(record.clone())?;
        Ok(record)
    }

    fn persist(&mut self, record: JobRecord) -> Result<(), JournalError> {
        validate_record(&record)?;
        if let Some(previous) = self.records.get(&record.job_id) {
            validate_successor(previous, &record)?;
        } else if self.records.len() >= MAX_ENTRIES {
            return Err(JournalError::JournalTooLarge);
        }

        let entry = JournalEntry {
            schema_version: JOURNAL_SCHEMA_VERSION,
            seq: self.next_seq,
            record: record.clone(),
        };
        let mut line = serde_json::to_vec(&entry)?;
        line.push(b'\n');
        if line.len() > MAX_LINE_BYTES {
            return Err(JournalError::RecordTooLarge(line.len()));
        }

        // Append at the end even if a reader moved the shared offset.
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&line)?;
        self.file.flush()?;
        self.file.sync_data()?;

        self.records.insert(record.job_id.clone(), record);
        self.next_seq += 1;
        Ok(())
    }
}

type ReplayResult = (BTreeMap<String, JobRecord>, u64, Option<u64>);

fn replay(file: &File) -> Result<ReplayResult, JournalError> {
    let mut reader = BufReader::new(file);
    let mut records: BTreeMap<String, JobRecord> = BTreeMap::new();
    let mut expected_seq = 1u64;
    let mut valid_len = 0u64;
    let mut buf = Vec::new();

    loop {
        buf.clear();
        let read = {
            // Bound each line so a corrupt file cannot force an unbounded read.
            let mut limited = (&mut reader).take((MAX_LINE_BYTES + 1) as u64);
            limited.read_until(b'\n', &mut buf)?
        };
        if read == 0 {
            break;
        }
        if buf.len() > MAX_LINE_BYTES {
            return Err(JournalError::Corrupt(format!(
                "journal line exceeds the {MAX_LINE_BYTES}-byte bound"
            )));
        }
        if buf.last() != Some(&b'\n') {
            // An append can be torn by a crash. Only the final partial line is
            // ignored, and the caller truncates it before the next append.
            return Ok((records, expected_seq, Some(valid_len)));
        }
        valid_len += read as u64;
        buf.pop();
        if buf.iter().all(u8::is_ascii_whitespace) {
            continue;
        }

        let entry: JournalEntry = serde_json::from_slice(&buf).map_err(|error| {
            JournalError::Corrupt(format!(
                "journal entry at sequence {expected_seq} is not valid JSON: {error}"
            ))
        })?;
        if entry.schema_version != JOURNAL_SCHEMA_VERSION {
            return Err(JournalError::SchemaUnsupported(entry.schema_version));
        }
        if entry.seq != expected_seq {
            return Err(JournalError::Corrupt(format!(
                "journal sequence {} is out of order; expected {expected_seq}",
                entry.seq
            )));
        }
        validate_record(&entry.record)?;
        if let Some(previous) = records.get(&entry.record.job_id) {
            validate_successor(previous, &entry.record)?;
        } else if records.len() >= MAX_ENTRIES {
            return Err(JournalError::JournalTooLarge);
        }
        records.insert(entry.record.job_id.clone(), entry.record);
        expected_seq += 1;
    }

    Ok((records, expected_seq, None))
}

#[cfg(unix)]
fn sync_parent(path: &Path) -> Result<(), JournalError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let directory = File::open(parent)?;
        directory.sync_all()?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn sync_parent(_path: &Path) -> Result<(), JournalError> {
    Ok(())
}

fn validate_record(record: &JobRecord) -> Result<(), JournalError> {
    validate_job_id(&record.job_id)?;
    let operation = OperationId::parse(&record.operation_id).ok_or_else(|| {
        JournalError::Corrupt(format!(
            "job `{}` names unregistered operation `{}`",
            record.job_id, record.operation_id
        ))
    })?;
    let spec = operation.spec();
    if record.operation_version != spec.version {
        return Err(JournalError::Corrupt(format!(
            "job `{}` has unsupported operation version {}",
            record.job_id, record.operation_version
        )));
    }
    if record.idempotent != spec.idempotent {
        return Err(JournalError::Corrupt(format!(
            "job `{}` idempotency flag does not match the registry",
            record.job_id
        )));
    }
    validate_parameter_hash(&record.parameter_hash)?;
    if record.created_at_unix_ms > record.updated_at_unix_ms {
        return Err(JournalError::Corrupt(format!(
            "job `{}` has a timestamp that moves backwards",
            record.job_id
        )));
    }
    if record.attempts > MAX_ATTEMPTS {
        return Err(JournalError::Corrupt(format!(
            "job `{}` exceeds the attempt bound",
            record.job_id
        )));
    }
    if let Some(code) = &record.last_error_code {
        validate_error_code(code)?;
    }

    let error_code_allowed = match record.state {
        JobState::Assigned | JobState::Running | JobState::Succeeded | JobState::Cancelled => {
            record.last_error_code.is_none()
        }
        JobState::Failed | JobState::UnknownOutcome => record.last_error_code.is_some(),
    };
    if !error_code_allowed {
        return Err(JournalError::Corrupt(format!(
            "job `{}` has an error code inconsistent with state {}",
            record.job_id,
            record.state.as_str()
        )));
    }
    Ok(())
}

fn validate_successor(previous: &JobRecord, next: &JobRecord) -> Result<(), JournalError> {
    if previous.job_id != next.job_id
        || previous.operation_id != next.operation_id
        || previous.operation_version != next.operation_version
        || previous.parameter_hash != next.parameter_hash
        || previous.idempotent != next.idempotent
        || previous.created_at_unix_ms != next.created_at_unix_ms
    {
        return Err(JournalError::Corrupt(format!(
            "job `{}` changed an immutable field",
            next.job_id
        )));
    }
    if next.updated_at_unix_ms < previous.updated_at_unix_ms {
        return Err(JournalError::Corrupt(format!(
            "job `{}` timestamp moves backwards",
            next.job_id
        )));
    }
    if !transition_allowed(previous.state, next.state) {
        return Err(JournalError::Corrupt(format!(
            "job `{}` has invalid transition {} -> {}",
            next.job_id,
            previous.state.as_str(),
            next.state.as_str()
        )));
    }
    if previous.state == JobState::UnknownOutcome
        && next.state == JobState::Running
        && !next.idempotent
    {
        return Err(JournalError::Corrupt(format!(
            "job `{}` retried a non-idempotent unknown outcome",
            next.job_id
        )));
    }

    let dispatch_transition = matches!(
        (previous.state, next.state),
        (JobState::Assigned, JobState::Running) | (JobState::UnknownOutcome, JobState::Running)
    );
    let expected_attempts = if dispatch_transition {
        previous.attempts + 1
    } else {
        previous.attempts
    };
    if next.attempts != expected_attempts {
        return Err(JournalError::Corrupt(format!(
            "job `{}` changed attempts from {} to {} unexpectedly",
            next.job_id, previous.attempts, next.attempts
        )));
    }
    Ok(())
}

fn transition_allowed(from: JobState, to: JobState) -> bool {
    matches!(
        (from, to),
        (JobState::Assigned, JobState::Running)
            | (JobState::Assigned, JobState::Cancelled)
            | (JobState::Running, JobState::Succeeded)
            | (JobState::Running, JobState::Failed)
            | (JobState::Running, JobState::UnknownOutcome)
            | (JobState::UnknownOutcome, JobState::Running)
            | (JobState::UnknownOutcome, JobState::Succeeded)
            | (JobState::UnknownOutcome, JobState::Failed)
            | (JobState::UnknownOutcome, JobState::Cancelled)
    )
}

fn validate_job_id(value: &str) -> Result<(), JournalError> {
    if value.trim().is_empty() {
        return Err(JournalError::InvalidIntent(
            "job_id must not be empty".to_owned(),
        ));
    }
    if value.chars().count() > MAX_JOB_ID_CHARS {
        return Err(JournalError::InvalidIntent(format!(
            "job_id exceeds {MAX_JOB_ID_CHARS} characters"
        )));
    }
    if value.chars().any(char::is_control) {
        return Err(JournalError::InvalidIntent(
            "job_id must not contain control characters".to_owned(),
        ));
    }
    Ok(())
}

fn validate_parameter_hash(value: &str) -> Result<(), JournalError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(JournalError::InvalidIntent(
            "parameter_hash must be a lowercase 64-character SHA-256 hex digest".to_owned(),
        ));
    }
    Ok(())
}

fn validate_error_code(value: &str) -> Result<(), JournalError> {
    if value.is_empty() || value.chars().count() > MAX_ERROR_CODE_CHARS {
        return Err(JournalError::InvalidErrorCode(value.to_owned()));
    }
    if !value.bytes().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'.' | b'-')
    }) {
        return Err(JournalError::InvalidErrorCode(value.to_owned()));
    }
    Ok(())
}

#[cfg(unix)]
fn lock_exclusive(file: &File, path: &Path) -> Result<(), JournalError> {
    use std::os::unix::io::AsRawFd;

    // SAFETY: `flock` only inspects the valid descriptor and retains no pointer.
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result == 0 {
        return Ok(());
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::WouldBlock {
        Err(JournalError::LockedAt(path.to_path_buf()))
    } else {
        Err(JournalError::Io(error))
    }
}

#[cfg(not(unix))]
fn lock_exclusive(_file: &File, _path: &Path) -> Result<(), JournalError> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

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
                "agent-journal-test-{}-{}-{}",
                std::process::id(),
                nanos,
                unique
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self { path }
        }

        fn journal_path(&self) -> PathBuf {
            self.path.join("jobs.jsonl")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn parameter_hash() -> String {
        "a".repeat(64)
    }

    fn intent(job_id: &str) -> JobIntent {
        JobIntent::new(job_id, OperationId::HostUptimeInspect, parameter_hash()).expect("intent")
    }

    fn open_error(path: &Path) -> JournalError {
        match Journal::open(path) {
            Ok(_) => panic!("expected the journal open to fail"),
            Err(error) => error,
        }
    }

    #[test]
    fn assignment_is_durable_and_survives_reopen() {
        let dir = TempDir::new();
        let path = dir.journal_path();
        {
            let mut journal = Journal::open(&path).expect("open");
            let outcome = journal.assign(intent("job-1"), 1_000).expect("assign");
            assert!(matches!(outcome, AssignOutcome::Created(_)));
            assert_eq!(
                journal.get("job-1").expect("record").state,
                JobState::Assigned
            );
        }

        let journal = Journal::open(&path).expect("reopen");
        let record = journal.get("job-1").expect("record");
        assert_eq!(record.state, JobState::Assigned);
        assert_eq!(record.attempts, 0);
        assert_eq!(record.operation_id, "host.uptime.inspect");
        assert!(record.idempotent);
    }

    #[test]
    fn duplicate_assignment_is_idempotent_including_terminal_jobs() {
        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");

        let first = journal.assign(intent("job-1"), 1_000).expect("assign");
        let second = journal.assign(intent("job-1"), 2_000).expect("assign");
        assert!(matches!(first, AssignOutcome::Created(_)));
        assert!(matches!(second, AssignOutcome::AlreadyAssigned(_)));
        assert_eq!(journal.len(), 1);

        journal.mark_running("job-1", 3_000).expect("running");
        journal.mark_succeeded("job-1", 4_000).expect("success");

        let third = journal
            .assign(intent("job-1"), 5_000)
            .expect("terminal assign is idempotent");
        assert!(matches!(third, AssignOutcome::AlreadyAssigned(_)));
        assert_eq!(
            journal.get("job-1").expect("record").state,
            JobState::Succeeded
        );
    }

    #[test]
    fn conflicting_intent_is_rejected() {
        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");
        journal.assign(intent("job-1"), 1_000).expect("assign");

        let mut conflicting = intent("job-1");
        conflicting.parameter_hash = "b".repeat(64);
        let error = journal
            .assign(conflicting, 2_000)
            .expect_err("must conflict");
        assert!(matches!(error, JournalError::Conflict(_)));
    }

    #[test]
    fn running_success_is_persisted_and_terminal() {
        let dir = TempDir::new();
        let path = dir.journal_path();
        {
            let mut journal = Journal::open(&path).expect("open");
            journal.assign(intent("job-1"), 1_000).expect("assign");
            let running = journal.mark_running("job-1", 2_000).expect("running");
            assert_eq!(running.state, JobState::Running);
            assert_eq!(running.attempts, 1);
            let done = journal.mark_succeeded("job-1", 3_000).expect("success");
            assert_eq!(done.state, JobState::Succeeded);
            assert!(done.last_error_code.is_none());
        }

        let mut journal = Journal::open(&path).expect("reopen");
        let record = journal.get("job-1").expect("record");
        assert_eq!(record.state, JobState::Succeeded);
        assert_eq!(record.attempts, 1);

        let error = journal.mark_running("job-1", 4_000).expect_err("terminal");
        assert!(matches!(error, JournalError::InvalidTransition { .. }));
    }

    #[test]
    fn unknown_outcome_allows_explicit_retry_for_idempotent_jobs() {
        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");
        journal.assign(intent("job-1"), 1_000).expect("assign");
        journal.mark_running("job-1", 2_000).expect("running");

        let unknown = journal
            .mark_unknown_outcome("job-1", "transport_timeout", 3_000)
            .expect("unknown");
        assert_eq!(unknown.state, JobState::UnknownOutcome);
        assert!(unknown.retry_allowed());

        let retried = journal.begin_retry("job-1", 4_000).expect("retry");
        assert_eq!(retried.state, JobState::Running);
        assert_eq!(retried.attempts, 2);
        assert!(retried.last_error_code.is_none());
    }

    #[test]
    fn non_idempotent_unknown_outcome_is_not_retryable() {
        let record = JobRecord {
            job_id: "job-1".to_owned(),
            operation_id: OperationId::HostUptimeInspect.as_str().to_owned(),
            operation_version: 1,
            parameter_hash: parameter_hash(),
            idempotent: false,
            state: JobState::UnknownOutcome,
            attempts: 1,
            created_at_unix_ms: 1_000,
            updated_at_unix_ms: 2_000,
            last_error_code: Some("transport_timeout".to_owned()),
        };
        assert!(!record.retry_allowed());

        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");
        journal.records.insert(record.job_id.clone(), record);

        let error = journal
            .begin_retry("job-1", 3_000)
            .expect_err("must refuse");
        assert!(matches!(error, JournalError::RetryNotAllowed(_)));
    }

    #[test]
    fn restart_recovers_running_jobs_as_unknown_outcome() {
        let dir = TempDir::new();
        let path = dir.journal_path();
        {
            let mut journal = Journal::open(&path).expect("open");
            journal.assign(intent("job-1"), 1_000).expect("assign");
            journal.mark_running("job-1", 2_000).expect("running");
        }

        let mut journal = Journal::open(&path).expect("reopen");
        assert_eq!(
            journal.get("job-1").expect("record").state,
            JobState::Running
        );

        let recovered = journal.recover_running(3_000).expect("recover");
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].state, JobState::UnknownOutcome);
        assert_eq!(
            recovered[0].last_error_code.as_deref(),
            Some("agent_restarted")
        );
        assert!(recovered[0].retry_allowed());
    }

    #[test]
    fn operator_can_resolve_unknown_outcome() {
        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");
        journal.assign(intent("job-1"), 1_000).expect("assign");
        journal.mark_running("job-1", 2_000).expect("running");
        journal
            .mark_unknown_outcome("job-1", "agent_restarted", 3_000)
            .expect("unknown");

        let error = journal
            .resolve_unknown(
                "job-1",
                JobState::Succeeded,
                Some("not_allowed".to_owned()),
                4_000,
            )
            .expect_err("success must not carry an error code");
        assert!(matches!(error, JournalError::InvalidResolution { .. }));
        assert_eq!(
            journal.get("job-1").expect("record").state,
            JobState::UnknownOutcome
        );

        let resolved = journal
            .resolve_unknown(
                "job-1",
                JobState::Failed,
                Some("operator_reconciled".to_owned()),
                4_000,
            )
            .expect("resolve");
        assert_eq!(resolved.state, JobState::Failed);
        assert_eq!(
            resolved.last_error_code.as_deref(),
            Some("operator_reconciled")
        );

        let error = journal
            .resolve_unknown("job-1", JobState::Succeeded, None, 5_000)
            .expect_err("terminal");
        assert!(matches!(error, JournalError::InvalidTransition { .. }));
    }

    #[test]
    fn assigned_job_can_be_cancelled_but_not_run() {
        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");
        journal.assign(intent("job-1"), 1_000).expect("assign");
        let cancelled = journal.cancel("job-1", 2_000).expect("cancel");
        assert_eq!(cancelled.state, JobState::Cancelled);

        let error = journal.mark_running("job-1", 3_000).expect_err("terminal");
        assert!(matches!(error, JournalError::InvalidTransition { .. }));
    }

    #[test]
    fn invalid_intents_are_rejected_before_persistence() {
        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");

        assert!(matches!(
            JobIntent::new("", OperationId::HostUptimeInspect, parameter_hash()),
            Err(JournalError::InvalidIntent(_))
        ));

        let mut unknown_operation = intent("job-1");
        unknown_operation.operation_id = "query_db".to_owned();
        assert!(matches!(
            journal.assign(unknown_operation, 1_000),
            Err(JournalError::InvalidIntent(_))
        ));

        let mut wrong_version = intent("job-1");
        wrong_version.operation_version = 2;
        assert!(matches!(
            journal.assign(wrong_version, 1_000),
            Err(JournalError::InvalidIntent(_))
        ));

        let mut bad_hash = intent("job-1");
        bad_hash.parameter_hash = "not-a-hash".to_owned();
        assert!(matches!(
            journal.assign(bad_hash, 1_000),
            Err(JournalError::InvalidIntent(_))
        ));

        assert!(journal.is_empty());
    }

    #[test]
    fn error_codes_are_bounded_and_machine_readable() {
        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");
        journal.assign(intent("job-1"), 1_000).expect("assign");
        journal.mark_running("job-1", 2_000).expect("running");

        for code in ["raw secret text", "TOO_UPPER", &"a".repeat(65)] {
            let error = journal
                .mark_failed("job-1", code, 3_000)
                .expect_err("invalid code");
            assert!(matches!(error, JournalError::InvalidErrorCode(_)));
        }

        let failed = journal
            .mark_failed("job-1", "execution_error", 4_000)
            .expect("valid code");
        assert_eq!(failed.state, JobState::Failed);
    }

    #[test]
    fn torn_trailing_entry_is_ignored_on_reopen() {
        let dir = TempDir::new();
        let path = dir.journal_path();
        {
            let mut journal = Journal::open(&path).expect("open");
            journal.assign(intent("job-1"), 1_000).expect("assign");
        }

        let mut file = OpenOptions::new().append(true).open(&path).expect("append");
        file.write_all(b"{\"schema_version\":1,\"seq\":2")
            .expect("torn append");
        drop(file);

        let mut journal = Journal::open(&path).expect("reopen");
        assert!(journal.get("job-1").is_some());
        assert_eq!(journal.len(), 1);

        // The torn tail must be truncated before a new append, otherwise the
        // next entry would be concatenated onto the partial bytes.
        journal
            .assign(intent("job-2"), 2_000)
            .expect("assign after repair");
        drop(journal);

        let journal = Journal::open(&path).expect("reopen after repair");
        assert!(journal.get("job-2").is_some());
        assert_eq!(journal.len(), 2);
    }

    #[test]
    fn corrupt_complete_entry_fails_closed() {
        let dir = TempDir::new();
        let path = dir.journal_path();
        {
            let mut journal = Journal::open(&path).expect("open");
            journal.assign(intent("job-1"), 1_000).expect("assign");
        }

        let mut file = OpenOptions::new().append(true).open(&path).expect("append");
        file.write_all(b"not-json\n").expect("corrupt append");
        drop(file);

        let error = open_error(&path);
        assert!(matches!(error, JournalError::Corrupt(_)));
    }

    #[cfg(unix)]
    #[test]
    fn a_second_open_is_locked_until_the_first_is_dropped() {
        let dir = TempDir::new();
        let path = dir.journal_path();
        let journal = Journal::open(&path).expect("open");
        let error = open_error(&path);
        assert!(matches!(error, JournalError::LockedAt(_)));
        drop(journal);
        assert!(Journal::open(&path).is_ok());
    }

    #[test]
    fn list_is_ordered_by_job_id() {
        let dir = TempDir::new();
        let mut journal = Journal::open(dir.journal_path()).expect("open");
        journal.assign(intent("job-b"), 1_000).expect("assign b");
        journal.assign(intent("job-a"), 1_001).expect("assign a");
        let ids: Vec<&str> = journal
            .list()
            .into_iter()
            .map(|record| record.job_id.as_str())
            .collect();
        assert_eq!(ids, vec!["job-a", "job-b"]);
    }

    /// Deterministic xorshift generator: property tests need many cases but no
    /// external dependency and no wall-clock nondeterminism.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut value = self.0;
            value ^= value << 13;
            value ^= value >> 7;
            value ^= value << 17;
            self.0 = value;
            value
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }
    }

    fn allowed_transition(from: JobState, to: JobState) -> bool {
        match from {
            JobState::Assigned => matches!(to, JobState::Running | JobState::Cancelled),
            JobState::Running => matches!(
                to,
                JobState::Succeeded | JobState::Failed | JobState::UnknownOutcome
            ),
            JobState::UnknownOutcome => matches!(
                to,
                JobState::Running | JobState::Succeeded | JobState::Failed | JobState::Cancelled
            ),
            JobState::Succeeded | JobState::Failed | JobState::Cancelled => false,
        }
    }

    #[test]
    fn random_transition_sequences_never_escape_the_state_machine() {
        let dir = TempDir::new();
        let path = dir.journal_path();
        let mut journal = Journal::open(&path).expect("open");
        journal.assign(intent("job-1"), 1_000).expect("assign");
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut state = JobState::Assigned;
        let mut now = 1_000u64;
        let mut accepted = 0usize;
        let mut rejected = 0usize;

        for _ in 0..5_000 {
            now += 1 + rng.below(10);
            let outcome = match rng.below(8) {
                0 => journal.mark_running("job-1", now).map(|_| JobState::Running),
                1 => journal
                    .mark_succeeded("job-1", now)
                    .map(|_| JobState::Succeeded),
                2 => journal
                    .mark_failed("job-1", "synthetic", now)
                    .map(|_| JobState::Failed),
                3 => journal
                    .mark_unknown_outcome("job-1", "transport", now)
                    .map(|_| JobState::UnknownOutcome),
                4 => journal.cancel("job-1", now).map(|_| JobState::Cancelled),
                5 => journal.begin_retry("job-1", now).map(|_| JobState::Running),
                6 => journal
                    .resolve_unknown("job-1", JobState::Succeeded, None, now)
                    .map(|_| JobState::Succeeded),
                _ => journal
                    .resolve_unknown(
                        "job-1",
                        JobState::Failed,
                        Some("manual".to_owned()),
                        now,
                    )
                    .map(|_| JobState::Failed),
            };
            match outcome {
                Ok(next) => {
                    assert!(
                        allowed_transition(state, next),
                        "illegal transition {state} -> {next}"
                    );
                    state = next;
                    accepted += 1;
                }
                Err(_) => rejected += 1,
            }
            let record = journal.get("job-1").expect("record");
            assert_eq!(record.state, state);
            assert!(record.attempts <= MAX_ATTEMPTS);
        }
        assert!(accepted > 0 && rejected > 0, "{accepted}/{rejected}");
        assert!(matches!(
            state,
            JobState::Assigned
                | JobState::Running
                | JobState::Succeeded
                | JobState::Failed
                | JobState::Cancelled
                | JobState::UnknownOutcome
        ));
        drop(journal);

        let reopened = Journal::open(&path).expect("reopen");
        assert_eq!(reopened.get("job-1").expect("record").state, state);
        let content = std::fs::read_to_string(&path).expect("read");
        assert!(content.lines().count() <= MAX_ENTRIES);
        assert!(
            content
                .lines()
                .all(|line| line.len() <= MAX_LINE_BYTES),
            "a journal entry exceeded the line bound"
        );
    }

    #[test]
    fn random_recovery_moves_every_running_job_to_unknown_outcome() {
        let dir = TempDir::new();
        let path = dir.journal_path();
        let mut journal = Journal::open(&path).expect("open");
        let mut rng = Rng(0x1234_5678_9abc_def0);
        for index in 0..32 {
            let id = format!("job-{index}");
            journal.assign(intent(&id), 1_000 + index).expect("assign");
            if rng.below(2) == 0 {
                journal
                    .mark_running(&id, 2_000 + index)
                    .expect("running");
            }
        }
        let running_before = journal
            .list()
            .iter()
            .filter(|record| record.state == JobState::Running)
            .count();
        let recovered = journal.recover_running(3_000).expect("recover");
        assert_eq!(recovered.len(), running_before);
        assert!(running_before > 0);
        assert!(
            recovered
                .iter()
                .all(|record| record.state == JobState::UnknownOutcome)
        );
        assert!(
            journal
                .list()
                .iter()
                .filter(|record| record.state == JobState::Running)
                .count()
                == 0
        );
    }
}
