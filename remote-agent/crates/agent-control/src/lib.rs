//! Durable control-plane state for the remote operations platform.
//!
//! This crate is the first durable control-plane boundary. It records:
//!
//! - tenant-scoped host and agent registrations,
//! - single-use enrollment grants (token hashes only),
//! - durable job intent before dispatch, and
//! - job dispatch and terminal state transitions.
//!
//! The store is one append-only JSON Lines file with one exclusive advisory
//! lock. Every mutation is appended and `sync_data`d before the in-memory
//! projection changes. Reopening replays the log, truncates a torn tail, and
//! fails closed on a corrupt complete record or an unsupported schema version.
//!
//! This is **not** a complete control plane. It has no central policy engine,
//! approval binding, signed execution grants, certificate authority, session
//! store, HTTP/gRPC control API, or outbox dispatcher. A job is persisted here
//! before dispatch, but a caller must supply a valid grant before dispatch once
//! that boundary exists. Plaintext enrollment tokens are returned once and are
//! never written to the log; only SHA-256 hashes and public keys are stored.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use agent_authorization::{Approval, ExecutionGrant};
use agent_contracts::{ResultStatus, validate_capabilities, validate_error_code, validate_id};
use agent_enrollment::{
    EnrollmentBinding, EnrollmentConsumer, EnrollmentError, EnrollmentIdentity, MAX_TTL_MS,
    MIN_TTL_MS, SessionResumeError, SessionResumeIdentity, SessionResumer, TOKEN_CHARS,
    TOKEN_PREFIX, hash_session_token, session_token_is_well_formed,
};
use agent_metrics::{BoundedMetricSink, MetricPoint};
use agent_protocol::OperationId;
use getrandom::fill;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const CONTROL_SCHEMA_VERSION: u32 = 1;
pub const MAX_LINE_BYTES: usize = 256 * 1024;
pub const MAX_RECORDS: usize = 1_000_000;
pub const MAX_SESSION_ID_CHARS: usize = 128;
pub const MAX_MANAGED_SERVICES: usize = 256;
pub const MAX_INSTANCES_PER_SERVICE: usize = 64;

/// A registered host. A host ID is scoped to a tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostRecord {
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub registered_at_unix_ms: u64,
}

/// A registered agent. The public key is shape-validated here; it is not yet
/// used for certificate issuance or grant verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRecord {
    pub tenant_id: String,
    pub host_id: String,
    pub agent_id: String,
    pub environment: String,
    /// Lowercase 64-character Ed25519 public key bytes in hex.
    pub public_key_hex: String,
    pub registered_at_unix_ms: u64,
}

/// A persisted single-use enrollment grant. It never contains the plaintext
/// token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnrollmentGrant {
    pub token_hash: String,
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub capabilities: BTreeSet<String>,
    pub issued_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub consumed_at_unix_ms: Option<u64>,
    pub consumed_by_session_id: Option<String>,
}

impl EnrollmentGrant {
    pub fn is_consumed(&self) -> bool {
        self.consumed_at_unix_ms.is_some()
    }

    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_unix_ms
    }
}

/// The one-time plaintext token plus its persisted record.
pub struct IssuedEnrollment {
    secret: String,
    record: EnrollmentGrant,
}

impl IssuedEnrollment {
    /// Explicitly expose the plaintext token. Hand it directly to the enrolling
    /// agent and never log or persist it.
    pub fn expose_secret(&self) -> &str {
        &self.secret
    }

    pub fn record(&self) -> &EnrollmentGrant {
        &self.record
    }

    pub fn token_hash(&self) -> &str {
        &self.record.token_hash
    }
}

impl fmt::Debug for IssuedEnrollment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuedEnrollment")
            .field("token_hash", &self.record.token_hash)
            .field("secret", &"<redacted>")
            .finish()
    }
}

/// Control-plane lifecycle of one durable job.
///
/// `Dispatched` means the assignment was handed to a transport. It does not
/// mean the agent started it. `UnknownOutcome` means the operation may have
/// reached the host and is never treated as success.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlJobState {
    Created,
    Dispatched,
    /// The agent reported success and the platform is checking the observed
    /// effect before accepting it as terminal success.
    Verifying,
    Succeeded,
    Failed,
    Cancelled,
    UnknownOutcome,
}

impl ControlJobState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Dispatched => "dispatched",
            Self::Verifying => "verifying",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::UnknownOutcome => "unknown_outcome",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::UnknownOutcome
        )
    }
}

impl fmt::Display for ControlJobState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Bound on the JSON arguments stored with a job.
pub const MAX_ARGUMENTS_BYTES: usize = 64 * 1024;

fn empty_arguments_json() -> String {
    "{}".to_owned()
}

/// Durable job intent and state at the control-plane boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlJob {
    pub tenant_id: String,
    pub host_id: String,
    pub agent_id: String,
    pub job_id: String,
    pub operation_id: String,
    pub operation_version: u32,
    pub parameter_hash: String,
    /// Exact JSON object the signed grant was issued for. `{}` for operations
    /// without arguments. The agent-side gate re-hashes it and compares it with
    /// the grant; this store only carries and bounds it.
    #[serde(default = "empty_arguments_json")]
    pub arguments_json: String,
    pub state: ControlJobState,
    pub created_at_unix_ms: u64,
    pub dispatched_at_unix_ms: Option<u64>,
    pub session_id: Option<String>,
    pub finished_at_unix_ms: Option<u64>,
    pub error_code: Option<String>,
}

impl ControlJob {
    pub fn is_dispatched(&self) -> bool {
        self.state == ControlJobState::Dispatched
    }
}

/// A bounded ownership lease for coordinator work on one durable job.
///
/// `holder_id` is an opaque coordinator identity, not a secret. The lease is
/// fenced by `epoch`, which advances on every acquisition; a stale holder can
/// never renew or release a newer owner's lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobLease {
    pub tenant_id: String,
    pub job_id: String,
    pub holder_id: String,
    pub epoch: u64,
    pub acquired_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
}

impl JobLease {
    pub const MIN_TTL_MS: u64 = 1_000;
    pub const MAX_TTL_MS: u64 = 5 * 60_000;
    pub const MAX_HOLDER_CHARS: usize = 128;

    pub fn is_active_at(&self, now_ms: u64) -> bool {
        now_ms < self.expires_at_unix_ms
    }
}

/// A durable authorization for one exact job. The signed grant is stored so a
/// restart can still prove what was authorized; the approval is stored only
/// when the grant binds one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobAuthorization {
    pub tenant_id: String,
    pub job_id: String,
    pub grant: ExecutionGrant,
    pub approval: Option<Approval>,
    pub authorized_at_unix_ms: u64,
}

impl JobAuthorization {
    pub fn validate(&self) -> Result<(), ControlError> {
        validate_id(&self.tenant_id, "tenant_id")
            .map_err(|_| ControlError::InvalidField("tenant_id"))?;
        validate_id(&self.job_id, "job_id").map_err(|_| ControlError::InvalidField("job_id"))?;
        self.grant
            .validate_shape()
            .map_err(|_| ControlError::InvalidField("grant"))?;
        validate_timestamp(self.authorized_at_unix_ms)?;
        if self.grant.binding.tenant_id != self.tenant_id
            || self.grant.binding.job_id != self.job_id
        {
            return Err(ControlError::InvalidField("grant"));
        }
        match (&self.grant.binding.approval_id, &self.approval) {
            (Some(bound_id), Some(approval)) => {
                approval
                    .validate()
                    .map_err(|_| ControlError::InvalidField("approval"))?;
                if approval.approval_id != *bound_id
                    || self.grant.binding.approval_nonce.as_deref() != Some(approval.nonce.as_str())
                {
                    return Err(ControlError::InvalidField("approval"));
                }
            }
            (Some(_), None) => return Err(ControlError::InvalidField("approval")),
            (None, Some(_)) => return Err(ControlError::InvalidField("approval")),
            (None, None) => {}
        }
        Ok(())
    }
}

/// A durable session identity. Only the hash of the rotating resume token is
/// stored; the plaintext token is returned to the agent exactly once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    pub tenant_id: String,
    pub host_id: String,
    pub environment: String,
    pub agent_id: String,
    pub session_id: String,
    pub resume_token_hash: String,
    pub capabilities: BTreeSet<String>,
    pub created_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
    pub resumed_at_unix_ms: Option<u64>,
    pub revoked_at_unix_ms: Option<u64>,
}

impl SessionRecord {
    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_unix_ms
    }

    pub fn is_revoked(&self) -> bool {
        self.revoked_at_unix_ms.is_some()
    }
}

/// One process instance associated with a managed service.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedServiceInstance {
    pub instance_id: String,
    pub pid: u32,
    pub name: String,
    pub executable: String,
    pub cgroup: String,
    pub uid: u32,
    pub state: String,
    pub threads: u32,
    pub rss_kib: u64,
    pub fd_count: u32,
    pub uptime_ms: u64,
    pub cpu_percent: Option<f64>,
    #[serde(default)]
    pub vsz_kib: u64,
    #[serde(default)]
    pub io_read_bytes: u64,
    #[serde(default)]
    pub io_write_bytes: u64,
    #[serde(default)]
    pub listening_ports: Vec<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure: Option<ManagedPressure>,
    #[serde(default)]
    pub container_id: String,
}

/// A service reported by one agent on one host. Inventory and point-in-time
/// metrics only: it carries no log content and cannot control a process.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedService {
    pub tenant_id: String,
    pub host_id: String,
    pub agent_id: String,
    pub service_id: String,
    pub observed_at_unix_ms: u64,
    pub truncated: bool,
    pub instances: Vec<ManagedServiceInstance>,
}

impl ManagedService {
    pub fn instance_count(&self) -> usize {
        self.instances.len()
    }

    pub fn total_rss_kib(&self) -> u64 {
        self.instances.iter().map(|instance| instance.rss_kib).sum()
    }

    pub fn total_fds(&self) -> u32 {
        self.instances
            .iter()
            .map(|instance| instance.fd_count)
            .sum()
    }
}

/// Bounded pressure-stall information for one metric sample.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedPressure {
    pub cpu_some_avg10: Option<f64>,
    pub memory_some_avg10: Option<f64>,
    pub io_some_avg10: Option<f64>,
}

/// Result of one bounded durable metric-history query.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricQueryResult {
    /// Matching samples, oldest first.
    pub samples: Vec<ManagedMetricSample>,
    /// More matching samples or records exist beyond the query bounds.
    pub truncated: bool,
    /// Journal records examined before the query stopped.
    pub scanned_records: u64,
}

/// One point-in-time metric sample retained in a bounded in-memory history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedMetricSample {
    pub service_id: String,
    pub instance_id: String,
    pub pid: u32,
    pub sampled_at_unix_ms: u64,
    pub cpu_percent: Option<f64>,
    pub rss_kib: Option<u64>,
    pub threads: Option<u32>,
    pub fd_count: Option<u32>,
    pub uptime_ms: Option<u64>,
    pub vsz_kib: Option<u64>,
    pub io_read_bytes: Option<u64>,
    pub io_write_bytes: Option<u64>,
    pub pressure: Option<ManagedPressure>,
}

/// One bounded, already-redacted log line retained as untrusted evidence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedLogLine {
    pub service_id: String,
    pub source: String,
    pub observed_at_unix_ms: u64,
    pub line: String,
}

/// Latest thresholded health state for one check.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedHealthCheck {
    /// When the check was observed (filled from the report snapshot).
    #[serde(default)]
    pub observed_at_unix_ms: u64,
    pub check_id: String,
    pub service_id: String,
    pub status: String,
    pub consecutive_failures: u32,
    pub consecutive_successes: u32,
    pub last_success: bool,
    pub latency_ms: u64,
    pub status_code: Option<u32>,
    pub error_code: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedSystemdUnit {
    pub unit: String,
    pub description: String,
    pub state: String,
    pub instances: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedContainer {
    pub container_id: String,
    pub service_id: String,
    pub name: String,
    pub image: String,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedRegisteredService {
    pub service_id: String,
    pub display_name: String,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryMetadata {
    pub tenant_id: String,
    pub host_id: String,
    pub agent_id: String,
    pub observed_at_unix_ms: u64,
    pub systemd_units: Vec<ManagedSystemdUnit>,
    pub containers: Vec<ManagedContainer>,
    pub registered_services: Vec<ManagedRegisteredService>,
}

pub const MAX_METRIC_HISTORY: usize = 32;
/// Maximum samples returned by one durable metric-history query.
pub const MAX_METRIC_QUERY_RESULTS: usize = 1_024;
/// Maximum journal records scanned by one durable metric-history query.
pub const MAX_METRIC_QUERY_SCAN_RECORDS: u64 = 2_000_000;
pub const MAX_METRIC_SERIES: usize = 4_096;
pub const MAX_METRICS_PER_REPORT: usize = 1_024;
pub const MAX_HEALTH_CHECKS_PER_REPORT: usize = 256;
pub const MAX_STORED_HEALTH_CHECKS: usize = 4_096;
/// In-memory log lines retained per service; the ring keeps the newest window.
pub const MAX_LOG_HISTORY: usize = 256;
/// Maximum log lines accepted from one agent report.
pub const MAX_LOG_LINES_PER_REPORT: usize = 128;
/// Maximum services with an in-memory log ring buffer.
pub const MAX_LOG_SERVICES: usize = 256;
/// Maximum characters retained in one stored log line.
pub const MAX_LOG_LINE_CHARS: usize = 400;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ServiceInventorySnapshot {
    tenant_id: String,
    host_id: String,
    agent_id: String,
    observed_at_unix_ms: u64,
    truncated: bool,
    services: Vec<ManagedService>,
    #[serde(default)]
    systemd_units: Vec<ManagedSystemdUnit>,
    #[serde(default)]
    containers: Vec<ManagedContainer>,
    #[serde(default)]
    registered_services: Vec<ManagedRegisteredService>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ServiceMetricsSnapshot {
    tenant_id: String,
    host_id: String,
    agent_id: String,
    observed_at_unix_ms: u64,
    samples: Vec<ManagedMetricSample>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ServiceHealthSnapshot {
    tenant_id: String,
    host_id: String,
    agent_id: String,
    observed_at_unix_ms: u64,
    checks: Vec<ManagedHealthCheck>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ServiceLogsSnapshot {
    tenant_id: String,
    host_id: String,
    agent_id: String,
    observed_at_unix_ms: u64,
    lines: Vec<ManagedLogLine>,
}

#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    #[error("control store I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("control record could not be serialized: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("control store is already locked: {0}")]
    LockedAt(PathBuf),
    #[error("control store schema version {0} is not supported")]
    SchemaUnsupported(u32),
    #[error("control store is corrupt: {0}")]
    Corrupt(String),
    #[error("control record is {0} bytes, above the {MAX_LINE_BYTES}-byte bound")]
    RecordTooLarge(usize),
    #[error("control store exceeds the supported record count")]
    StoreTooLarge,
    #[error("invalid control-plane field: {0}")]
    InvalidField(&'static str),
    #[error("secure randomness is unavailable")]
    Randomness,
    #[error("host `{0}` is already registered with a different environment")]
    HostConflict(String),
    #[error("agent `{0}` is already registered with a different identity")]
    AgentConflict(String),
    #[error("{kind} `{id}` was not found")]
    NotFound { kind: &'static str, id: String },
    #[error("enrollment token is unknown")]
    EnrollmentUnknown,
    #[error("enrollment token was already consumed")]
    EnrollmentConsumed,
    #[error("enrollment token expired")]
    EnrollmentExpired,
    #[error("enrollment binding does not match the issued grant")]
    EnrollmentBindingMismatch,
    #[error("requested capability is not granted: {0}")]
    EnrollmentCapabilityNotGranted(String),
    #[error("job `{0}` already exists with a different intent")]
    JobConflict(String),
    #[error("job `{0}` has no durable authorization")]
    NotAuthorized(String),
    #[error("session `{0}` already exists with a different identity")]
    SessionConflict(String),
    #[error("session `{0}` was not found")]
    SessionUnknown(String),
    #[error("session `{0}` is revoked")]
    SessionRevoked(String),
    #[error("session `{0}` is expired")]
    SessionExpired(String),
    #[error("job `{job_id}` cannot move from {from} to {to}")]
    InvalidTransition {
        job_id: String,
        from: ControlJobState,
        to: ControlJobState,
    },
    #[error("invalid operation `{0}`")]
    InvalidOperation(String),
    #[error("operation `{operation_id}` has no version {version}")]
    InvalidOperationVersion { operation_id: String, version: u32 },
    #[error("parameter hash must be a lowercase 64-character SHA-256 digest")]
    InvalidParameterHash,
    #[error("public key must be lowercase 64-character hex")]
    InvalidPublicKey,
    #[error("job `{0}` is leased by another owner")]
    LeaseConflict(String),
    #[error("job `{0}` has no active lease")]
    LeaseUnknown(String),
    #[error("job `{0}` lease expired")]
    LeaseExpired(String),
}

impl ControlError {
    /// Stable machine code for logs and API responses.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Io(_) => "io_error",
            Self::Serialization(_) => "serialization_error",
            Self::LockedAt(_) => "store_locked",
            Self::SchemaUnsupported(_) => "schema_unsupported",
            Self::Corrupt(_) => "store_corrupt",
            Self::RecordTooLarge(_) => "record_too_large",
            Self::StoreTooLarge => "store_too_large",
            Self::InvalidField(_) => "invalid_field",
            Self::Randomness => "randomness_unavailable",
            Self::HostConflict(_) => "host_conflict",
            Self::AgentConflict(_) => "agent_conflict",
            Self::NotFound { .. } => "not_found",
            Self::EnrollmentUnknown => "enrollment_unknown_token",
            Self::EnrollmentConsumed => "enrollment_already_consumed",
            Self::EnrollmentExpired => "enrollment_expired",
            Self::EnrollmentBindingMismatch => "enrollment_binding_mismatch",
            Self::EnrollmentCapabilityNotGranted(_) => "enrollment_capability_not_granted",
            Self::JobConflict(_) => "job_conflict",
            Self::NotAuthorized(_) => "job_not_authorized",
            Self::SessionConflict(_) => "session_conflict",
            Self::SessionUnknown(_) => "session_unknown",
            Self::SessionRevoked(_) => "session_revoked",
            Self::SessionExpired(_) => "session_expired",
            Self::InvalidTransition { .. } => "invalid_transition",
            Self::InvalidOperation(_) => "invalid_operation",
            Self::InvalidOperationVersion { .. } => "unsupported_version",
            Self::InvalidParameterHash => "invalid_parameter_hash",
            Self::InvalidPublicKey => "invalid_public_key",
            Self::LeaseConflict(_) => "lease_conflict",
            Self::LeaseUnknown(_) => "lease_unknown",
            Self::LeaseExpired(_) => "lease_expired",
        }
    }
}

/// Let the transport consume enrollment grants from this durable store instead
/// of the in-memory authority. The session ID is persisted on the consumed
/// grant, which is what a future session-resume design can audit against.
impl EnrollmentConsumer for ControlStore {
    fn consume(
        &mut self,
        token: &str,
        binding: &EnrollmentBinding,
        session_id: &str,
        now_ms: u64,
    ) -> Result<EnrollmentIdentity, EnrollmentError> {
        self.consume_enrollment(token, binding, session_id, now_ms)
            .map_err(map_control_error)
    }
}

fn map_control_error(error: ControlError) -> EnrollmentError {
    match error {
        ControlError::EnrollmentUnknown => EnrollmentError::UnknownToken,
        ControlError::EnrollmentConsumed => EnrollmentError::AlreadyConsumed,
        ControlError::EnrollmentExpired => EnrollmentError::Expired,
        ControlError::EnrollmentBindingMismatch => EnrollmentError::BindingMismatch,
        ControlError::EnrollmentCapabilityNotGranted(capability) => {
            EnrollmentError::CapabilityNotGranted(capability)
        }
        ControlError::InvalidField(field) => EnrollmentError::InvalidField(field),
        ControlError::InvalidOperation(_) => EnrollmentError::InvalidField("capabilities"),
        _ => EnrollmentError::Unavailable,
    }
}

#[derive(Debug, Default)]
struct State {
    hosts: BTreeMap<(String, String), HostRecord>,
    agents: BTreeMap<(String, String), AgentRecord>,
    enrollments: BTreeMap<String, EnrollmentGrant>,
    jobs: BTreeMap<(String, String), ControlJob>,
    authorizations: BTreeMap<(String, String), JobAuthorization>,
    sessions: BTreeMap<String, SessionRecord>,
    session_tokens: BTreeMap<String, String>,
    reconciliations: BTreeMap<(String, String), Vec<ReconciliationRecord>>,
    verifications: BTreeMap<(String, String), Vec<VerificationRecord>>,
    attempts: BTreeMap<(String, String), Vec<JobAttempt>>,
    leases: BTreeMap<(String, String), JobLease>,
    services: BTreeMap<(String, String), ManagedService>,
    inventory_metadata: BTreeMap<(String, String, String), InventoryMetadata>,
    metrics: BTreeMap<(String, String, String), VecDeque<ManagedMetricSample>>,
    health: BTreeMap<(String, String, String), ManagedHealthCheck>,
    logs: BTreeMap<(String, String), VecDeque<ManagedLogLine>>,
}

/// File-backed control-plane store. Dropping it releases the exclusive lock.
#[derive(Debug)]
pub struct ControlStore {
    file: File,
    path: PathBuf,
    state: State,
    next_seq: u64,
    chain_head: String,
}

impl ControlStore {
    /// Open or create a store, acquire its exclusive lock, and replay entries.
    ///
    /// A trailing partial line without a newline is treated as a torn append,
    /// truncated, and not replayed. Any complete but malformed line, invalid
    /// transition, or unsupported schema version fails closed.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ControlError> {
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
        let (state, next_seq, torn_tail, chain_head) = replay(&file)?;
        if let Some(valid_len) = torn_tail {
            file.set_len(valid_len)?;
            file.sync_data()?;
        }
        if !existed {
            sync_parent(&path)?;
        }
        Ok(Self {
            file,
            path,
            state,
            next_seq,
            chain_head,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn last_sequence(&self) -> u64 {
        self.next_seq
    }

    /// Every registered host for one tenant, sorted by host id.
    pub fn hosts(&self, tenant_id: &str) -> Vec<HostRecord> {
        self.state
            .hosts
            .values()
            .filter(|host| host.tenant_id == tenant_id)
            .cloned()
            .collect()
    }

    /// Every registered agent for one tenant, sorted by (host, agent).
    pub fn agents(&self, tenant_id: &str) -> Vec<AgentRecord> {
        self.state
            .agents
            .values()
            .filter(|agent| agent.tenant_id == tenant_id)
            .cloned()
            .collect()
    }

    pub fn host(&self, tenant_id: &str, host_id: &str) -> Option<&HostRecord> {
        self.state
            .hosts
            .get(&(tenant_id.to_owned(), host_id.to_owned()))
    }

    pub fn agent(&self, tenant_id: &str, agent_id: &str) -> Option<&AgentRecord> {
        self.state
            .agents
            .get(&(tenant_id.to_owned(), agent_id.to_owned()))
    }

    pub fn job(&self, tenant_id: &str, job_id: &str) -> Option<&ControlJob> {
        self.state
            .jobs
            .get(&(tenant_id.to_owned(), job_id.to_owned()))
    }

    pub fn job_authorization(&self, tenant_id: &str, job_id: &str) -> Option<&JobAuthorization> {
        self.state
            .authorizations
            .get(&(tenant_id.to_owned(), job_id.to_owned()))
    }

    /// Look up an enrollment grant by its SHA-256 hash. The hash is not secret.
    pub fn enrollment_by_hash(&self, token_hash: &str) -> Option<&EnrollmentGrant> {
        self.state.enrollments.get(token_hash)
    }

    pub fn host_count(&self) -> usize {
        self.state.hosts.len()
    }

    pub fn agent_count(&self) -> usize {
        self.state.agents.len()
    }

    pub fn enrollment_count(&self) -> usize {
        self.state.enrollments.len()
    }

    pub fn job_count(&self) -> usize {
        self.state.jobs.len()
    }

    pub fn authorization_count(&self) -> usize {
        self.state.authorizations.len()
    }

    pub fn session(&self, session_id: &str) -> Option<&SessionRecord> {
        self.state.sessions.get(session_id)
    }

    pub fn session_count(&self) -> usize {
        self.state.sessions.len()
    }

    /// Durable jobs that have never been handed to a transport, oldest first.
    /// This is the retry set after a restart; it is not an outbox dispatcher.
    /// Every job for one tenant, in creation order (bounded by the store).
    pub fn jobs(&self, tenant_id: &str) -> Vec<ControlJob> {
        self.state
            .jobs
            .iter()
            .filter(|((tenant, _), _)| tenant == tenant_id)
            .map(|(_, job)| job.clone())
            .collect()
    }

    pub fn pending_jobs(&self, tenant_id: &str) -> Vec<ControlJob> {
        let mut jobs: Vec<_> = self
            .state
            .jobs
            .values()
            .filter(|job| job.tenant_id == tenant_id && job.state == ControlJobState::Created)
            .cloned()
            .collect();
        jobs.sort_by(|left, right| {
            left.created_at_unix_ms
                .cmp(&right.created_at_unix_ms)
                .then_with(|| left.job_id.cmp(&right.job_id))
        });
        jobs
    }

    /// Register a host. Re-registering the same tenant/host/environment is
    /// idempotent; changing the environment is a conflict.
    pub fn register_host(
        &mut self,
        tenant_id: impl Into<String>,
        host_id: impl Into<String>,
        environment: impl Into<String>,
        now_ms: u64,
    ) -> Result<HostRecord, ControlError> {
        let record = HostRecord {
            tenant_id: tenant_id.into(),
            host_id: host_id.into(),
            environment: environment.into(),
            registered_at_unix_ms: now_ms,
        };
        validate_host_record(&record)?;
        if let Some(existing) = self.host(&record.tenant_id, &record.host_id) {
            if existing.environment == record.environment {
                return Ok(existing.clone());
            }
            return Err(ControlError::HostConflict(record.host_id));
        }
        self.append(Event::HostRegistered(record.clone()), now_ms)?;
        Ok(record)
    }

    /// Register an agent on an already-registered host. Re-registering the same
    /// host and public key is idempotent; changing either is a conflict.
    pub fn register_agent(
        &mut self,
        tenant_id: impl Into<String>,
        host_id: impl Into<String>,
        agent_id: impl Into<String>,
        public_key_hex: impl Into<String>,
        now_ms: u64,
    ) -> Result<AgentRecord, ControlError> {
        let tenant_id = tenant_id.into();
        let host_id = host_id.into();
        let agent_id = agent_id.into();
        let public_key_hex = public_key_hex.into();
        let host = self
            .host(&tenant_id, &host_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "host",
                id: host_id.clone(),
            })?
            .clone();
        let record = AgentRecord {
            tenant_id,
            host_id,
            agent_id,
            environment: host.environment,
            public_key_hex,
            registered_at_unix_ms: now_ms,
        };
        validate_agent_record(&record)?;
        if let Some(existing) = self.agent(&record.tenant_id, &record.agent_id) {
            if existing.host_id == record.host_id
                && existing.public_key_hex == record.public_key_hex
            {
                return Ok(existing.clone());
            }
            return Err(ControlError::AgentConflict(record.agent_id));
        }
        self.append(Event::AgentRegistered(record.clone()), now_ms)?;
        Ok(record)
    }

    /// Issue a single-use enrollment token bound to a registered agent, its
    /// host, its environment, and an explicit capability subset. The plaintext
    /// token is returned once; only its SHA-256 hash is persisted.
    pub fn issue_enrollment(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        capabilities: BTreeSet<String>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<IssuedEnrollment, ControlError> {
        validate_timestamp(now_ms)?;
        let host = self
            .host(tenant_id, host_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "host",
                id: host_id.to_owned(),
            })?
            .clone();
        let agent = self
            .agent(tenant_id, agent_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "agent",
                id: agent_id.to_owned(),
            })?
            .clone();
        if agent.host_id != host_id {
            return Err(ControlError::EnrollmentBindingMismatch);
        }
        validate_capability_set(&capabilities)?;
        validate_ttl(ttl_ms)?;
        let expires_at_unix_ms = now_ms
            .checked_add(ttl_ms)
            .ok_or(ControlError::InvalidField("ttl_ms"))?;

        let secret = generate_token()?;
        let record = EnrollmentGrant {
            token_hash: sha256_hex(secret.as_bytes()),
            tenant_id: host.tenant_id,
            host_id: host.host_id,
            environment: host.environment,
            agent_id: agent.agent_id,
            capabilities,
            issued_at_unix_ms: now_ms,
            expires_at_unix_ms,
            consumed_at_unix_ms: None,
            consumed_by_session_id: None,
        };
        validate_enrollment_record(&record)?;
        if self.state.enrollments.contains_key(&record.token_hash) {
            // A 256-bit collision is effectively impossible. Fail closed rather
            // than overwrite an existing grant.
            return Err(ControlError::Corrupt(
                "enrollment token hash collision".to_owned(),
            ));
        }
        self.append(Event::EnrollmentIssued(record.clone()), now_ms)?;
        Ok(IssuedEnrollment { secret, record })
    }

    /// Redeem an enrollment token exactly once. A binding or capability
    /// mismatch does not consume the token, so a legitimate agent can retry.
    pub fn consume_enrollment(
        &mut self,
        token: &str,
        binding: &EnrollmentBinding,
        session_id: &str,
        now_ms: u64,
    ) -> Result<EnrollmentIdentity, ControlError> {
        validate_timestamp(now_ms)?;
        validate_session_id(session_id)?;
        if !token_is_well_formed(token) {
            return Err(ControlError::EnrollmentUnknown);
        }
        validate_id(&binding.tenant_id, "tenant_id")
            .map_err(|_| ControlError::InvalidField("tenant_id"))?;
        validate_id(&binding.host_id, "host_id")
            .map_err(|_| ControlError::InvalidField("host_id"))?;
        validate_id(&binding.environment, "environment")
            .map_err(|_| ControlError::InvalidField("environment"))?;
        validate_id(&binding.agent_id, "agent_id")
            .map_err(|_| ControlError::InvalidField("agent_id"))?;
        if binding.requested_capabilities.is_empty() {
            return Err(ControlError::InvalidField("capabilities"));
        }
        let requested: Vec<String> = binding.requested_capabilities.iter().cloned().collect();
        validate_capabilities(&requested)
            .map_err(|_| ControlError::InvalidField("capabilities"))?;
        let token_hash = sha256_hex(token.as_bytes());
        let grant = self
            .state
            .enrollments
            .get(&token_hash)
            .ok_or(ControlError::EnrollmentUnknown)?
            .clone();
        if grant.is_consumed() {
            return Err(ControlError::EnrollmentConsumed);
        }
        if now_ms >= grant.expires_at_unix_ms {
            return Err(ControlError::EnrollmentExpired);
        }
        if now_ms < grant.issued_at_unix_ms {
            return Err(ControlError::InvalidField("consumed_at_unix_ms"));
        }
        if grant.tenant_id != binding.tenant_id
            || grant.host_id != binding.host_id
            || grant.environment != binding.environment
            || grant.agent_id != binding.agent_id
        {
            return Err(ControlError::EnrollmentBindingMismatch);
        }
        for capability in &binding.requested_capabilities {
            if !grant.capabilities.contains(capability) {
                return Err(ControlError::EnrollmentCapabilityNotGranted(
                    capability.clone(),
                ));
            }
        }

        self.append(
            Event::EnrollmentConsumed(EnrollmentConsumption {
                token_hash: token_hash.clone(),
                agent_id: grant.agent_id.clone(),
                session_id: session_id.to_owned(),
                consumed_at_unix_ms: now_ms,
            }),
            now_ms,
        )?;

        Ok(EnrollmentIdentity {
            tenant_id: grant.tenant_id,
            host_id: grant.host_id,
            environment: grant.environment,
            agent_id: grant.agent_id,
            capabilities: grant.capabilities,
        })
    }

    /// Persist a job intent before any dispatch. A duplicate with the same
    /// immutable intent is idempotent; a conflicting intent is rejected.
    #[allow(clippy::too_many_arguments)]
    pub fn create_job(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        job_id: &str,
        operation_id: &str,
        operation_version: u32,
        parameter_hash: &str,
        now_ms: u64,
    ) -> Result<ControlJob, ControlError> {
        self.create_job_with_arguments(
            tenant_id,
            host_id,
            agent_id,
            job_id,
            operation_id,
            operation_version,
            parameter_hash,
            "{}",
            now_ms,
        )
    }

    /// Create a job that carries bounded JSON arguments. `parameter_hash` must
    /// be the canonical hash the grant binds; the agent verifies that binding
    /// against `arguments_json` before executing.
    #[allow(clippy::too_many_arguments)]
    pub fn create_job_with_arguments(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        job_id: &str,
        operation_id: &str,
        operation_version: u32,
        parameter_hash: &str,
        arguments_json: &str,
        now_ms: u64,
    ) -> Result<ControlJob, ControlError> {
        let host = self
            .host(tenant_id, host_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "host",
                id: host_id.to_owned(),
            })?
            .clone();
        let agent = self
            .agent(tenant_id, agent_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "agent",
                id: agent_id.to_owned(),
            })?
            .clone();
        if agent.host_id != host.host_id {
            return Err(ControlError::NotFound {
                kind: "agent on host",
                id: agent_id.to_owned(),
            });
        }
        let operation = OperationId::parse(operation_id)
            .ok_or_else(|| ControlError::InvalidOperation(operation_id.to_owned()))?;
        let spec = operation.spec();
        if spec.version != operation_version {
            return Err(ControlError::InvalidOperationVersion {
                operation_id: operation_id.to_owned(),
                version: operation_version,
            });
        }
        if !is_lower_hex_64(parameter_hash) {
            return Err(ControlError::InvalidParameterHash);
        }
        validate_arguments_json(arguments_json)?;
        validate_id(job_id, "job_id").map_err(|_| ControlError::InvalidField("job_id"))?;
        validate_timestamp(now_ms)?;

        if let Some(existing) = self.job(tenant_id, job_id) {
            if existing.host_id == host_id
                && existing.agent_id == agent_id
                && existing.operation_id == operation_id
                && existing.operation_version == operation_version
                && existing.parameter_hash == parameter_hash
                && existing.arguments_json == arguments_json
            {
                return Ok(existing.clone());
            }
            return Err(ControlError::JobConflict(job_id.to_owned()));
        }

        let job = ControlJob {
            tenant_id: tenant_id.to_owned(),
            host_id: host_id.to_owned(),
            agent_id: agent_id.to_owned(),
            job_id: job_id.to_owned(),
            operation_id: operation_id.to_owned(),
            operation_version,
            parameter_hash: parameter_hash.to_owned(),
            arguments_json: arguments_json.to_owned(),
            state: ControlJobState::Created,
            created_at_unix_ms: now_ms,
            dispatched_at_unix_ms: None,
            session_id: None,
            finished_at_unix_ms: None,
            error_code: None,
        };
        validate_job_record(&job)?;
        self.append(Event::JobCreated(job.clone()), now_ms)?;
        Ok(job)
    }

    /// Persist a session identity after its enrollment token was consumed.
    ///
    /// The session must reference an existing consumed enrollment for the same
    /// agent and session ID. Only the resume token hash is stored. Repeating the
    /// same registration is idempotent; a different record for the same session
    /// ID is a conflict.
    pub fn register_session(
        &mut self,
        identity: &EnrollmentIdentity,
        session_id: &str,
        resume_token_hash: &str,
        expires_at_unix_ms: u64,
        now_ms: u64,
    ) -> Result<SessionRecord, ControlError> {
        validate_session_id(session_id)?;
        if !is_lower_hex_64(resume_token_hash) {
            return Err(ControlError::InvalidField("resume_token_hash"));
        }
        validate_timestamp(now_ms)?;
        if expires_at_unix_ms <= now_ms {
            return Err(ControlError::InvalidField("expires_at_unix_ms"));
        }
        let record = SessionRecord {
            tenant_id: identity.tenant_id.clone(),
            host_id: identity.host_id.clone(),
            environment: identity.environment.clone(),
            agent_id: identity.agent_id.clone(),
            session_id: session_id.to_owned(),
            resume_token_hash: resume_token_hash.to_owned(),
            capabilities: identity.capabilities.clone(),
            created_at_unix_ms: now_ms,
            expires_at_unix_ms,
            resumed_at_unix_ms: None,
            revoked_at_unix_ms: None,
        };
        validate_session_record(&record)?;
        if let Some(existing) = self.session(session_id) {
            if existing == &record {
                return Ok(existing.clone());
            }
            return Err(ControlError::SessionConflict(session_id.to_owned()));
        }
        self.append(Event::SessionRegistered(record.clone()), now_ms)?;
        Ok(record)
    }

    /// Revoke a session. Revocation is durable and idempotent; a revoked session
    /// can no longer be resumed even if its token has not expired.
    pub fn revoke_session(
        &mut self,
        tenant_id: &str,
        session_id: &str,
        reason_code: &str,
        now_ms: u64,
    ) -> Result<SessionRecord, ControlError> {
        validate_id(tenant_id, "tenant_id").map_err(|_| ControlError::InvalidField("tenant_id"))?;
        validate_session_id(session_id)?;
        validate_error_code(reason_code, "reason_code")
            .map_err(|_| ControlError::InvalidField("reason_code"))?;
        validate_timestamp(now_ms)?;
        let session = self
            .session(session_id)
            .ok_or_else(|| ControlError::SessionUnknown(session_id.to_owned()))?;
        if session.tenant_id != tenant_id {
            return Err(ControlError::SessionUnknown(session_id.to_owned()));
        }
        if session.is_revoked() {
            return Ok(session.clone());
        }
        if now_ms < session.created_at_unix_ms {
            return Err(ControlError::InvalidField("revoked_at_unix_ms"));
        }
        self.append(
            Event::SessionRevoked(SessionRevocation {
                tenant_id: tenant_id.to_owned(),
                session_id: session_id.to_owned(),
                revoked_at_unix_ms: now_ms,
                reason_code: reason_code.to_owned(),
            }),
            now_ms,
        )?;
        self.session(session_id)
            .cloned()
            .ok_or_else(|| ControlError::SessionUnknown(session_id.to_owned()))
    }

    /// Persist a signed grant (and optional approval) for an existing job.
    ///
    /// The grant must match the job's immutable intent. Authorizing the same job
    /// with the same grant is idempotent; a different grant is a conflict. This
    /// does not verify the signature: the control plane issued it, and the agent
    /// verifies it against its trusted key before execution.
    pub fn authorize_job(
        &mut self,
        grant: ExecutionGrant,
        approval: Option<Approval>,
        now_ms: u64,
    ) -> Result<JobAuthorization, ControlError> {
        validate_timestamp(now_ms)?;
        let record = JobAuthorization {
            tenant_id: grant.binding.tenant_id.clone(),
            job_id: grant.binding.job_id.clone(),
            grant,
            approval,
            authorized_at_unix_ms: now_ms,
        };
        record.validate()?;
        let job = self
            .job(&record.tenant_id, &record.job_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "job",
                id: record.job_id.clone(),
            })?
            .clone();
        if job.state != ControlJobState::Created {
            return Err(ControlError::InvalidTransition {
                job_id: job.job_id.clone(),
                from: job.state,
                to: ControlJobState::Created,
            });
        }
        if record.grant.binding.host_id != job.host_id
            || record.grant.binding.agent_id != job.agent_id
            || record.grant.binding.operation_id != job.operation_id
            || record.grant.binding.operation_version != job.operation_version
            || record.grant.binding.parameter_hash != job.parameter_hash
        {
            return Err(ControlError::JobConflict(job.job_id.clone()));
        }
        if record.authorized_at_unix_ms < job.created_at_unix_ms {
            return Err(ControlError::InvalidField("authorized_at_unix_ms"));
        }
        if let Some(existing) = self.job_authorization(&record.tenant_id, &record.job_id) {
            if existing.grant == record.grant && existing.approval == record.approval {
                return Ok(existing.clone());
            }
            return Err(ControlError::JobConflict(record.job_id.clone()));
        }
        self.append(Event::JobAuthorized(Box::new(record.clone())), now_ms)?;
        Ok(record)
    }

    /// Record that a job was handed to a transport for a specific session. The
    /// job must already be durable in `Created`, and it must have a durable
    /// authorization. Repeating the same dispatch is idempotent; a different
    /// session is rejected.
    pub fn mark_dispatched(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        session_id: &str,
        now_ms: u64,
    ) -> Result<ControlJob, ControlError> {
        validate_timestamp(now_ms)?;
        validate_session_id(session_id)?;
        let job = self
            .job(tenant_id, job_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "job",
                id: job_id.to_owned(),
            })?
            .clone();
        if self.job_authorization(tenant_id, job_id).is_none() {
            return Err(ControlError::NotAuthorized(job_id.to_owned()));
        }
        match job.state {
            ControlJobState::Created => {}
            ControlJobState::Dispatched if job.session_id.as_deref() == Some(session_id) => {
                return Ok(job);
            }
            ControlJobState::Dispatched => {
                return Err(ControlError::JobConflict(job_id.to_owned()));
            }
            state => {
                return Err(ControlError::InvalidTransition {
                    job_id: job_id.to_owned(),
                    from: state,
                    to: ControlJobState::Dispatched,
                });
            }
        }
        if now_ms < job.created_at_unix_ms {
            return Err(ControlError::InvalidField("dispatched_at_unix_ms"));
        }
        self.append(
            Event::JobDispatched(JobDispatch {
                tenant_id: tenant_id.to_owned(),
                job_id: job_id.to_owned(),
                session_id: session_id.to_owned(),
                dispatched_at_unix_ms: now_ms,
            }),
            now_ms,
        )?;
        self.job(tenant_id, job_id)
            .cloned()
            .ok_or_else(|| ControlError::Corrupt("dispatched job missing".to_owned()))
    }

    /// Record a terminal result. `OK` becomes `succeeded`; `FAILED`/`DENIED`
    /// become `failed`; `TIMEOUT`/`UNKNOWN_OUTCOME` become `unknown_outcome`.
    /// A timeout is never recorded as a clean failure or success.
    pub fn record_result(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        status: ResultStatus,
        error_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlError> {
        validate_timestamp(now_ms)?;
        let (state, code) = result_transition(status, error_code)?;
        self.transition(tenant_id, job_id, state, code, now_ms)
    }

    /// Record one bounded execution attempt with the exact result identity.
    /// Attempt numbers advance per job and never wrap; the hash is the only
    /// result payload stored here.
    pub fn record_attempt(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        status: &str,
        result_hash: &str,
        error_code: Option<&str>,
        now_ms: u64,
    ) -> Result<JobAttempt, ControlError> {
        validate_timestamp(now_ms)?;
        if !is_lower_hex_64(result_hash) || status.is_empty() || status.len() > 32 {
            return Err(ControlError::InvalidField("attempt"));
        }
        if self.job(tenant_id, job_id).is_none() {
            return Err(ControlError::NotFound {
                kind: "job",
                id: job_id.to_owned(),
            });
        }
        let key = (tenant_id.to_owned(), job_id.to_owned());
        let attempts = self.state.attempts.entry(key.clone()).or_default();
        if attempts.len() >= MAX_ATTEMPTS_PER_JOB {
            return Err(ControlError::InvalidField("attempt_limit"));
        }
        let attempt = JobAttempt {
            tenant_id: tenant_id.to_owned(),
            job_id: job_id.to_owned(),
            attempt: attempts.len() as u32 + 1,
            status: status.to_owned(),
            result_hash: result_hash.to_owned(),
            error_code: error_code.map(str::to_owned),
            recorded_at_unix_ms: now_ms,
            acknowledged_at_unix_ms: None,
            ack_id: None,
        };
        self.append(Event::JobAttemptRecorded(attempt.clone()), now_ms)?;
        Ok(attempt)
    }

    /// Bind an explicit acknowledgement to a recorded attempt. Idempotent for
    /// the same attempt and acknowledgement id.
    pub fn acknowledge_attempt(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        attempt: u32,
        ack_id: &str,
        now_ms: u64,
    ) -> Result<(), ControlError> {
        validate_timestamp(now_ms)?;
        if ack_id.is_empty()
            || ack_id.len() > MAX_ACK_ID_CHARS
            || ack_id.chars().any(char::is_control)
        {
            return Err(ControlError::InvalidField("ack_id"));
        }
        let key = (tenant_id.to_owned(), job_id.to_owned());
        let existing = self
            .state
            .attempts
            .get(&key)
            .and_then(|attempts| attempts.iter().find(|a| a.attempt == attempt))
            .cloned()
            .ok_or(ControlError::NotFound {
                kind: "attempt",
                id: job_id.to_owned(),
            })?;
        if existing.ack_id.as_deref() == Some(ack_id) {
            return Ok(());
        }
        self.append(
            Event::JobResultAcknowledged(ResultAcknowledgement {
                tenant_id: tenant_id.to_owned(),
                job_id: job_id.to_owned(),
                attempt,
                ack_id: ack_id.to_owned(),
                acknowledged_at_unix_ms: now_ms,
            }),
            now_ms,
        )?;
        Ok(())
    }

    /// Bounded attempt history for one job.
    pub fn attempts(&self, tenant_id: &str, job_id: &str) -> &[JobAttempt] {
        self.state
            .attempts
            .get(&(tenant_id.to_owned(), job_id.to_owned()))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    /// Acquire or renew a coordinator lease on a non-terminal job.
    pub fn acquire_lease(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        holder_id: &str,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<JobLease, ControlError> {
        validate_timestamp(now_ms)?;
        if !(JobLease::MIN_TTL_MS..=JobLease::MAX_TTL_MS).contains(&ttl_ms) {
            return Err(ControlError::InvalidField("ttl_ms"));
        }
        if holder_id.is_empty()
            || holder_id.chars().count() > JobLease::MAX_HOLDER_CHARS
            || holder_id.chars().any(char::is_control)
        {
            return Err(ControlError::InvalidField("holder_id"));
        }
        let job = self
            .job(tenant_id, job_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "job",
                id: job_id.to_owned(),
            })?
            .clone();
        if job.state.is_terminal() {
            return Err(ControlError::InvalidField("job_state"));
        }
        let key = (tenant_id.to_owned(), job_id.to_owned());
        let existing = self.state.leases.get(&key).cloned();
        if let Some(current) = &existing
            && current.holder_id != holder_id
            && current.is_active_at(now_ms)
        {
            return Err(ControlError::LeaseConflict(job_id.to_owned()));
        }
        let epoch = existing.map_or(1, |lease| lease.epoch.saturating_add(1));
        let lease = JobLease {
            tenant_id: tenant_id.to_owned(),
            job_id: job_id.to_owned(),
            holder_id: holder_id.to_owned(),
            epoch,
            acquired_at_unix_ms: now_ms,
            expires_at_unix_ms: now_ms.saturating_add(ttl_ms),
        };
        self.append(Event::JobLeased(lease.clone()), now_ms)?;
        Ok(lease)
    }

    /// Release a lease. Only the current holder can release it.
    pub fn release_lease(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        holder_id: &str,
        now_ms: u64,
    ) -> Result<(), ControlError> {
        validate_timestamp(now_ms)?;
        let key = (tenant_id.to_owned(), job_id.to_owned());
        let current = self
            .state
            .leases
            .get(&key)
            .cloned()
            .ok_or_else(|| ControlError::LeaseUnknown(job_id.to_owned()))?;
        if current.holder_id != holder_id || !current.is_active_at(now_ms) {
            return Err(ControlError::LeaseConflict(job_id.to_owned()));
        }
        self.append(
            Event::LeaseReleased(LeaseRelease {
                tenant_id: tenant_id.to_owned(),
                job_id: job_id.to_owned(),
                holder_id: holder_id.to_owned(),
                epoch: current.epoch,
                released_at_unix_ms: now_ms,
            }),
            now_ms,
        )?;
        Ok(())
    }

    /// Current active lease for one job, if any.
    pub fn lease(&self, tenant_id: &str, job_id: &str, now_ms: u64) -> Option<&JobLease> {
        self.state
            .leases
            .get(&(tenant_id.to_owned(), job_id.to_owned()))
            .filter(|lease| lease.is_active_at(now_ms))
    }

    /// Resolve a verified job from `verifying` to a terminal state.
    ///
    /// Evidence is a bounded reference, never the raw output. A job that has
    /// not been reported by the agent cannot be verified, and verification
    /// cannot be skipped by writing success directly.
    pub fn record_verification(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        outcome: ControlJobState,
        evidence_ref: &str,
        reason_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlError> {
        validate_timestamp(now_ms)?;
        if !matches!(
            outcome,
            ControlJobState::Succeeded | ControlJobState::Failed | ControlJobState::UnknownOutcome
        ) {
            return Err(ControlError::InvalidField("outcome"));
        }
        if evidence_ref.is_empty()
            || evidence_ref.chars().count() > VerificationRecord::MAX_EVIDENCE_CHARS
            || evidence_ref.chars().any(char::is_control)
        {
            return Err(ControlError::InvalidField("evidence_ref"));
        }
        let reason = match reason_code {
            Some(code) => {
                validate_error_code(code, "reason_code")
                    .map_err(|_| ControlError::InvalidField("reason_code"))?;
                Some(code.to_owned())
            }
            None => None,
        };
        if outcome != ControlJobState::Succeeded && reason.is_none() {
            return Err(ControlError::InvalidField("reason_code"));
        }
        let job = self
            .job(tenant_id, job_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "job",
                id: job_id.to_owned(),
            })?
            .clone();
        if job.state != ControlJobState::Verifying {
            return Err(ControlError::InvalidTransition {
                job_id: job_id.to_owned(),
                from: job.state,
                to: outcome,
            });
        }
        if now_ms < job.created_at_unix_ms {
            return Err(ControlError::InvalidField("verified_at_unix_ms"));
        }
        let key = (tenant_id.to_owned(), job_id.to_owned());
        if self
            .state
            .verifications
            .get(&key)
            .is_some_and(|records| records.len() >= 4)
        {
            return Err(ControlError::InvalidField("verification_limit"));
        }
        self.append(
            Event::JobVerified(VerificationRecord {
                tenant_id: tenant_id.to_owned(),
                job_id: job_id.to_owned(),
                evidence_ref: evidence_ref.to_owned(),
                outcome,
                reason_code: reason,
                verified_at_unix_ms: now_ms,
            }),
            now_ms,
        )?;
        self.job(tenant_id, job_id)
            .cloned()
            .ok_or_else(|| ControlError::Corrupt("verified job missing".to_owned()))
    }

    /// Bounded verification records for one job.
    pub fn verifications(&self, tenant_id: &str, job_id: &str) -> &[VerificationRecord] {
        self.state
            .verifications
            .get(&(tenant_id.to_owned(), job_id.to_owned()))
            .map_or(&[], Vec::as_slice)
    }

    /// Cancel a job that has not produced a terminal result. Cancellation before
    /// dispatch is allowed; cancelling an already terminal job is rejected.
    pub fn cancel_job(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        reason_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlError> {
        validate_timestamp(now_ms)?;
        let code = match reason_code {
            Some(code) => {
                validate_error_code(code, "error_code")
                    .map_err(|_| ControlError::InvalidField("error_code"))?;
                Some(code.to_owned())
            }
            None => None,
        };
        self.transition(tenant_id, job_id, ControlJobState::Cancelled, code, now_ms)
    }

    /// Replace the service inventory reported by one agent on one host.
    ///
    /// The prior snapshot for the same tenant/host/agent is replaced, so a
    /// disappeared service does not linger. The whole snapshot is one event.
    pub fn record_service_inventory(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        observed_at_unix_ms: u64,
        truncated: bool,
        services: Vec<ManagedService>,
    ) -> Result<usize, ControlError> {
        self.record_service_inventory_with_metadata(
            tenant_id,
            host_id,
            agent_id,
            observed_at_unix_ms,
            truncated,
            services,
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
    }

    /// Replace one agent's inventory and its bounded metadata annotations.
    #[allow(clippy::too_many_arguments)]
    pub fn record_service_inventory_with_metadata(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        observed_at_unix_ms: u64,
        truncated: bool,
        services: Vec<ManagedService>,
        systemd_units: Vec<ManagedSystemdUnit>,
        containers: Vec<ManagedContainer>,
        registered_services: Vec<ManagedRegisteredService>,
    ) -> Result<usize, ControlError> {
        let count = services.len();
        self.append(
            Event::ServiceInventoryReported(Box::new(ServiceInventorySnapshot {
                tenant_id: tenant_id.to_owned(),
                host_id: host_id.to_owned(),
                agent_id: agent_id.to_owned(),
                observed_at_unix_ms,
                truncated,
                services,
                systemd_units,
                containers,
                registered_services,
            })),
            observed_at_unix_ms,
        )?;
        Ok(count)
    }

    /// Record a bounded batch of metric samples. Samples are kept in a bounded
    /// in-memory history and are never written to MySQL by this layer.
    pub fn record_service_metrics(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        observed_at_unix_ms: u64,
        samples: Vec<ManagedMetricSample>,
    ) -> Result<usize, ControlError> {
        let count = samples.len();
        self.append(
            Event::ServiceMetricsReported(Box::new(ServiceMetricsSnapshot {
                tenant_id: tenant_id.to_owned(),
                host_id: host_id.to_owned(),
                agent_id: agent_id.to_owned(),
                observed_at_unix_ms,
                samples,
            })),
            observed_at_unix_ms,
        )?;
        Ok(count)
    }

    /// Record the latest thresholded health state for one agent.
    pub fn record_service_health(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        observed_at_unix_ms: u64,
        checks: Vec<ManagedHealthCheck>,
    ) -> Result<usize, ControlError> {
        let count = checks.len();
        self.append(
            Event::ServiceHealthReported(Box::new(ServiceHealthSnapshot {
                tenant_id: tenant_id.to_owned(),
                host_id: host_id.to_owned(),
                agent_id: agent_id.to_owned(),
                observed_at_unix_ms,
                checks,
            })),
            observed_at_unix_ms,
        )?;
        Ok(count)
    }

    /// Record a bounded batch of already-redacted log lines. Lines are kept in
    /// a bounded in-memory ring buffer and the journal; they never influence
    /// execution, policy, or approval.
    pub fn record_service_logs(
        &mut self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
        observed_at_unix_ms: u64,
        lines: Vec<ManagedLogLine>,
    ) -> Result<usize, ControlError> {
        let count = lines.len();
        self.append(
            Event::ServiceLogsReported(Box::new(ServiceLogsSnapshot {
                tenant_id: tenant_id.to_owned(),
                host_id: host_id.to_owned(),
                agent_id: agent_id.to_owned(),
                observed_at_unix_ms,
                lines,
            })),
            observed_at_unix_ms,
        )?;
        Ok(count)
    }

    pub fn services(&self, tenant_id: &str) -> Vec<ManagedService> {
        self.state
            .services
            .values()
            .filter(|service| service.tenant_id == tenant_id)
            .cloned()
            .collect()
    }

    pub fn service(&self, tenant_id: &str, service_id: &str) -> Option<&ManagedService> {
        self.state
            .services
            .get(&(tenant_id.to_owned(), service_id.to_owned()))
    }

    pub fn service_count(&self) -> usize {
        self.state.services.len()
    }

    pub fn inventory_metadata(&self, tenant_id: &str) -> Vec<InventoryMetadata> {
        self.state
            .inventory_metadata
            .values()
            .filter(|metadata| metadata.tenant_id == tenant_id)
            .cloned()
            .collect()
    }

    /// Bounded metric history for one service, oldest first.
    pub fn service_metrics(&self, tenant_id: &str, service_id: &str) -> Vec<ManagedMetricSample> {
        let mut samples = Vec::new();
        for ((tenant, service, _), history) in &self.state.metrics {
            if tenant == tenant_id && service == service_id {
                samples.extend(history.iter().cloned());
            }
        }
        samples.sort_by_key(|sample| sample.sampled_at_unix_ms);
        samples.truncate(MAX_METRIC_HISTORY * 64);
        samples
    }

    /// Query durable metric history for one service over a bounded time range.
    ///
    /// The in-memory projection keeps only [`MAX_METRIC_HISTORY`] samples per
    /// series. This method scans the append-only journal, so older samples
    /// remain queryable after a restart. The scan and result size are bounded;
    /// `truncated` reports that more matching samples or records exist.
    /// A `to_unix_ms` of `None` means "until the newest sample".
    pub fn query_service_metrics(
        &self,
        tenant_id: &str,
        service_id: &str,
        from_unix_ms: u64,
        to_unix_ms: Option<u64>,
        limit: usize,
    ) -> Result<MetricQueryResult, ControlError> {
        validate_id(tenant_id, "tenant_id").map_err(|_| ControlError::InvalidField("tenant_id"))?;
        validate_id(service_id, "service_id")
            .map_err(|_| ControlError::InvalidField("service_id"))?;
        // Zero is the documented "from the beginning" sentinel.
        if let Some(to) = to_unix_ms {
            validate_timestamp(to)?;
            if to < from_unix_ms {
                return Err(ControlError::InvalidField("metric_time_range"));
            }
        }
        let limit = limit.clamp(1, MAX_METRIC_QUERY_RESULTS);
        let mut reader = BufReader::new(File::open(&self.path)?);
        let mut buffer = Vec::new();
        let mut samples = Vec::new();
        let mut scanned_records = 0u64;
        let mut truncated = false;
        let mut full = false;
        loop {
            match read_bounded_line(&mut reader, &mut buffer)? {
                LineRead::Eof => break,
                LineRead::Line { complete } => {
                    if !complete {
                        // A torn tail is not part of the durable history.
                        break;
                    }
                    let content = &buffer[..buffer.len().saturating_sub(1)];
                    let entry: LogEntry = serde_json::from_slice(content).map_err(|error| {
                        ControlError::Corrupt(format!("metric query record: {error}"))
                    })?;
                    if entry.schema_version != CONTROL_SCHEMA_VERSION {
                        return Err(ControlError::SchemaUnsupported(entry.schema_version));
                    }
                    scanned_records += 1;
                    if let Event::ServiceMetricsReported(snapshot) = &entry.event
                        && snapshot.tenant_id == tenant_id
                    {
                        for sample in &snapshot.samples {
                            if sample.service_id != service_id
                                || sample.sampled_at_unix_ms < from_unix_ms
                                || to_unix_ms.is_some_and(|to| sample.sampled_at_unix_ms > to)
                            {
                                continue;
                            }
                            if full {
                                truncated = true;
                                return Ok(MetricQueryResult {
                                    samples,
                                    truncated,
                                    scanned_records,
                                });
                            }
                            samples.push(sample.clone());
                            if samples.len() == limit {
                                full = true;
                            }
                        }
                    }
                    if scanned_records >= MAX_METRIC_QUERY_SCAN_RECORDS {
                        truncated = true;
                        break;
                    }
                }
            }
        }
        Ok(MetricQueryResult {
            samples,
            truncated,
            scanned_records,
        })
    }

    /// Latest health check state for one service.
    pub fn service_health(&self, tenant_id: &str, service_id: &str) -> Vec<ManagedHealthCheck> {
        self.state
            .health
            .iter()
            .filter(|((tenant, service, _), _)| tenant == tenant_id && service == service_id)
            .map(|(_, check)| check.clone())
            .collect()
    }

    /// Newest retained log lines for one service, oldest first, at most
    /// `limit` of them.
    pub fn service_logs(
        &self,
        tenant_id: &str,
        service_id: &str,
        limit: usize,
    ) -> Vec<ManagedLogLine> {
        let limit = limit.clamp(1, MAX_LOG_HISTORY);
        self.state
            .logs
            .get(&(tenant_id.to_owned(), service_id.to_owned()))
            .map(|lines| {
                lines
                    .iter()
                    .skip(lines.len().saturating_sub(limit))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn log_line_count(&self) -> usize {
        self.state.logs.values().map(VecDeque::len).sum()
    }

    pub fn metric_sample_count(&self) -> usize {
        self.state.metrics.values().map(VecDeque::len).sum()
    }

    /// Render the latest metric sample per series as Prometheus text.
    ///
    /// Only the requested tenant is exposed. Series are already bounded by the
    /// store; the sink adds a second cardinality and output bound.
    pub fn render_prometheus(&self, tenant_id: &str) -> String {
        let mut sink = BoundedMetricSink::new(MAX_METRIC_SERIES * 16, 0);
        for ((tenant, service, instance), history) in &self.state.metrics {
            if tenant != tenant_id {
                continue;
            }
            let Some(sample) = history.back() else {
                continue;
            };
            let mut labels = std::collections::BTreeMap::new();
            // Bounded label names only; the pid is a high-cardinality
            // identifier and is deliberately not a Prometheus label.
            labels.insert("service_id".to_owned(), service.clone());
            labels.insert("instance_id".to_owned(), instance.clone());
            let gauges: [(&str, Option<f64>); 10] = [
                ("service_cpu_percent", sample.cpu_percent),
                ("service_rss_kib", sample.rss_kib.map(|value| value as f64)),
                ("service_threads", sample.threads.map(f64::from)),
                ("service_fd_count", sample.fd_count.map(f64::from)),
                (
                    "service_uptime_ms",
                    sample.uptime_ms.map(|value| value as f64),
                ),
                ("service_vsz_kib", sample.vsz_kib.map(|value| value as f64)),
                (
                    "service_io_read_bytes",
                    sample.io_read_bytes.map(|value| value as f64),
                ),
                (
                    "service_io_write_bytes",
                    sample.io_write_bytes.map(|value| value as f64),
                ),
                (
                    "service_pressure_cpu_some_avg10",
                    sample
                        .pressure
                        .as_ref()
                        .and_then(|pressure| pressure.cpu_some_avg10),
                ),
                (
                    "service_pressure_memory_some_avg10",
                    sample
                        .pressure
                        .as_ref()
                        .and_then(|pressure| pressure.memory_some_avg10),
                ),
            ];
            for (name, value) in gauges {
                if let Some(value) = value {
                    let _ = sink.record(MetricPoint::new(
                        name,
                        labels.clone(),
                        value,
                        sample.sampled_at_unix_ms,
                    ));
                }
            }
        }
        sink.render_prometheus()
    }

    pub fn health_check_count(&self) -> usize {
        self.state.health.len()
    }

    /// Resolve a dispatched job whose delivery outcome is uncertain.
    ///
    /// `ConfirmedDelivered` records an operator confirmation and leaves the
    /// job in `dispatched`. `UnknownOutcome` and `Cancelled` are terminal.
    /// Repeating the same resolution and reason is idempotent. There is
    /// deliberately no requeue action: an uncertain operation must be retried
    /// only with a fresh intent and a fresh grant.
    pub fn reconcile_job(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        resolution: ReconciliationResolution,
        reason_code: Option<&str>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlError> {
        validate_timestamp(now_ms)?;
        let reason = match reason_code {
            Some(code) => {
                validate_error_code(code, "reason_code")
                    .map_err(|_| ControlError::InvalidField("reason_code"))?;
                Some(code.to_owned())
            }
            None => None,
        };
        let key = (tenant_id.to_owned(), job_id.to_owned());
        let job = self
            .state
            .jobs
            .get(&key)
            .ok_or_else(|| ControlError::NotFound {
                kind: "job",
                id: job_id.to_owned(),
            })?
            .clone();
        if self.state.reconciliations.get(&key).is_some_and(|records| {
            records
                .iter()
                .any(|record| record.resolution == resolution && record.reason_code == reason)
        }) {
            return Ok(job);
        }

        let resulting_state = resolution.resulting_state().unwrap_or(job.state);
        self.append(
            Event::JobReconciled(ReconciliationRecord {
                tenant_id: tenant_id.to_owned(),
                job_id: job_id.to_owned(),
                resolution,
                reason_code: reason,
                reconciled_at_unix_ms: now_ms,
                resulting_state,
            }),
            now_ms,
        )?;
        self.job(tenant_id, job_id)
            .cloned()
            .ok_or_else(|| ControlError::Corrupt("reconciled job missing".to_owned()))
    }

    /// Operator resolutions recorded for one job, in append order.
    pub fn reconciliations(&self, tenant_id: &str, job_id: &str) -> &[ReconciliationRecord] {
        self.state
            .reconciliations
            .get(&(tenant_id.to_owned(), job_id.to_owned()))
            .map_or(&[], Vec::as_slice)
    }

    fn transition(
        &mut self,
        tenant_id: &str,
        job_id: &str,
        target: ControlJobState,
        error_code: Option<String>,
        now_ms: u64,
    ) -> Result<ControlJob, ControlError> {
        let job = self
            .job(tenant_id, job_id)
            .ok_or_else(|| ControlError::NotFound {
                kind: "job",
                id: job_id.to_owned(),
            })?
            .clone();
        if job.state == target {
            if job.error_code == error_code {
                return Ok(job);
            }
            return Err(ControlError::InvalidTransition {
                job_id: job_id.to_owned(),
                from: job.state,
                to: target,
            });
        }
        let allowed = match job.state {
            ControlJobState::Dispatched => true,
            ControlJobState::Verifying => target.is_terminal(),
            ControlJobState::Created => target == ControlJobState::Cancelled,
            _ => false,
        };
        if !allowed {
            return Err(ControlError::InvalidTransition {
                job_id: job_id.to_owned(),
                from: job.state,
                to: target,
            });
        }
        let earliest = job.dispatched_at_unix_ms.unwrap_or(job.created_at_unix_ms);
        if now_ms < earliest {
            return Err(ControlError::InvalidField("finished_at_unix_ms"));
        }
        self.append(
            Event::JobStateChanged(JobTransition {
                tenant_id: tenant_id.to_owned(),
                job_id: job_id.to_owned(),
                state: target,
                finished_at_unix_ms: now_ms,
                error_code,
            }),
            now_ms,
        )?;
        self.job(tenant_id, job_id)
            .cloned()
            .ok_or_else(|| ControlError::Corrupt("transitioned job missing".to_owned()))
    }

    fn append(&mut self, event: Event, now_ms: u64) -> Result<(), ControlError> {
        if self.next_seq >= MAX_RECORDS as u64 {
            return Err(ControlError::StoreTooLarge);
        }
        self.state.validate_event(&event)?;
        let chain_hash = chain_hash(
            CONTROL_SCHEMA_VERSION,
            self.next_seq,
            now_ms,
            &self.chain_head,
            &event,
        )?;
        let entry = LogEntry {
            schema_version: CONTROL_SCHEMA_VERSION,
            seq: self.next_seq,
            recorded_at_unix_ms: now_ms,
            event,
            chain_hash: Some(chain_hash.clone()),
        };
        let mut line = serde_json::to_vec(&entry)?;
        if line.len() > MAX_LINE_BYTES {
            return Err(ControlError::RecordTooLarge(line.len()));
        }
        line.push(b'\n');
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&line)?;
        self.file.flush()?;
        self.file.sync_data()?;
        self.state.apply_event(&entry.event)?;
        self.next_seq += 1;
        self.chain_head = chain_hash;
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct LogEntry {
    schema_version: u32,
    seq: u64,
    recorded_at_unix_ms: u64,
    event: Event,
    /// SHA-256 chain over the canonical record and the previous hash. Absent
    /// only in records written before chaining existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    chain_hash: Option<String>,
}

const GENESIS_CHAIN_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Canonical chain hash: schema, seq, timestamp, previous hash, and event.
fn chain_hash(
    schema_version: u32,
    seq: u64,
    recorded_at_unix_ms: u64,
    previous: &str,
    event: &Event,
) -> Result<String, ControlError> {
    let canonical = serde_json::json!([schema_version, seq, recorded_at_unix_ms, previous, event,]);
    let bytes = serde_json::to_vec(&canonical)?;
    use sha2::Digest as _;
    let digest = sha2::Sha256::digest(&bytes);
    let mut output = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    Ok(output)
}

/// One bounded execution attempt for a job, with the exact result identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobAttempt {
    pub tenant_id: String,
    pub job_id: String,
    pub attempt: u32,
    pub status: String,
    pub result_hash: String,
    pub error_code: Option<String>,
    pub recorded_at_unix_ms: u64,
    pub acknowledged_at_unix_ms: Option<u64>,
    pub ack_id: Option<String>,
}

/// Explicit acknowledgement of one reported result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultAcknowledgement {
    pub tenant_id: String,
    pub job_id: String,
    pub attempt: u32,
    pub ack_id: String,
    pub acknowledged_at_unix_ms: u64,
}

pub const MAX_ATTEMPTS_PER_JOB: usize = 32;
pub const MAX_ACK_ID_CHARS: usize = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
enum Event {
    HostRegistered(HostRecord),
    AgentRegistered(AgentRecord),
    EnrollmentIssued(EnrollmentGrant),
    EnrollmentConsumed(EnrollmentConsumption),
    SessionRegistered(SessionRecord),
    SessionResumed(SessionResumption),
    SessionRevoked(SessionRevocation),
    JobCreated(ControlJob),
    JobAuthorized(Box<JobAuthorization>),
    JobDispatched(JobDispatch),
    JobStateChanged(JobTransition),
    JobAttemptRecorded(JobAttempt),
    JobResultAcknowledged(ResultAcknowledgement),
    JobReconciled(ReconciliationRecord),
    JobVerified(VerificationRecord),
    JobLeased(JobLease),
    LeaseReleased(LeaseRelease),
    ServiceInventoryReported(Box<ServiceInventorySnapshot>),
    ServiceMetricsReported(Box<ServiceMetricsSnapshot>),
    ServiceHealthReported(Box<ServiceHealthSnapshot>),
    ServiceLogsReported(Box<ServiceLogsSnapshot>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EnrollmentConsumption {
    token_hash: String,
    agent_id: String,
    session_id: String,
    consumed_at_unix_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SessionResumption {
    session_id: String,
    old_token_hash: String,
    new_token_hash: String,
    resumed_at_unix_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SessionRevocation {
    tenant_id: String,
    session_id: String,
    revoked_at_unix_ms: u64,
    reason_code: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct JobDispatch {
    tenant_id: String,
    job_id: String,
    session_id: String,
    dispatched_at_unix_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct JobTransition {
    tenant_id: String,
    job_id: String,
    state: ControlJobState,
    finished_at_unix_ms: u64,
    error_code: Option<String>,
}

/// Release record for one job lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRelease {
    pub tenant_id: String,
    pub job_id: String,
    pub holder_id: String,
    pub epoch: u64,
    pub released_at_unix_ms: u64,
}

/// Result of one bounded post-execution verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationRecord {
    pub tenant_id: String,
    pub job_id: String,
    /// Reference to the evidence used, never the evidence body itself.
    pub evidence_ref: String,
    pub outcome: ControlJobState,
    pub reason_code: Option<String>,
    pub verified_at_unix_ms: u64,
}

impl VerificationRecord {
    pub const MAX_EVIDENCE_CHARS: usize = 256;
}

/// How an operator resolved a job whose delivery outcome was uncertain.
///
/// Requeueing is deliberately absent: an uncertain non-idempotent operation
/// must never be retried blindly. A retry requires a new intent and a new
/// grant through the normal submission path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationResolution {
    ConfirmedDelivered,
    UnknownOutcome,
    Cancelled,
}

impl ReconciliationResolution {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ConfirmedDelivered => "confirmed_delivered",
            Self::UnknownOutcome => "unknown_outcome",
            Self::Cancelled => "cancelled",
        }
    }

    /// `ConfirmedDelivered` keeps the job in `dispatched` state; the other
    /// resolutions are terminal.
    pub const fn resulting_state(self) -> Option<ControlJobState> {
        match self {
            Self::ConfirmedDelivered => None,
            Self::UnknownOutcome => Some(ControlJobState::UnknownOutcome),
            Self::Cancelled => Some(ControlJobState::Cancelled),
        }
    }
}

impl fmt::Display for ReconciliationResolution {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A durable, operator-supplied resolution for a dispatched job. It contains
/// no payload, credential, or grant material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationRecord {
    pub tenant_id: String,
    pub job_id: String,
    pub resolution: ReconciliationResolution,
    pub reason_code: Option<String>,
    pub reconciled_at_unix_ms: u64,
    pub resulting_state: ControlJobState,
}

impl State {
    fn validate_event(&self, event: &Event) -> Result<(), ControlError> {
        match event {
            Event::HostRegistered(record) => {
                validate_host_record(record)?;
                if let Some(existing) = self
                    .hosts
                    .get(&(record.tenant_id.clone(), record.host_id.clone()))
                    && existing != record
                {
                    return Err(ControlError::HostConflict(record.host_id.clone()));
                }
                Ok(())
            }
            Event::AgentRegistered(record) => {
                validate_agent_record(record)?;
                let host = self
                    .hosts
                    .get(&(record.tenant_id.clone(), record.host_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "host",
                        id: record.host_id.clone(),
                    })?;
                if host.environment != record.environment {
                    return Err(ControlError::AgentConflict(record.agent_id.clone()));
                }
                if let Some(existing) = self
                    .agents
                    .get(&(record.tenant_id.clone(), record.agent_id.clone()))
                    && existing != record
                {
                    return Err(ControlError::AgentConflict(record.agent_id.clone()));
                }
                Ok(())
            }
            Event::EnrollmentIssued(record) => {
                validate_enrollment_record(record)?;
                if let Some(existing) = self.enrollments.get(&record.token_hash) {
                    if existing != record {
                        return Err(ControlError::Corrupt(format!(
                            "conflicting enrollment record {}",
                            record.token_hash
                        )));
                    }
                    return Ok(());
                }
                let host = self
                    .hosts
                    .get(&(record.tenant_id.clone(), record.host_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "host",
                        id: record.host_id.clone(),
                    })?;
                if host.environment != record.environment {
                    return Err(ControlError::EnrollmentBindingMismatch);
                }
                let agent = self
                    .agents
                    .get(&(record.tenant_id.clone(), record.agent_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "agent",
                        id: record.agent_id.clone(),
                    })?;
                if agent.host_id != record.host_id {
                    return Err(ControlError::EnrollmentBindingMismatch);
                }
                Ok(())
            }
            Event::EnrollmentConsumed(consumption) => {
                validate_session_id(&consumption.session_id)?;
                validate_timestamp(consumption.consumed_at_unix_ms)?;
                let grant = self
                    .enrollments
                    .get(&consumption.token_hash)
                    .ok_or(ControlError::EnrollmentUnknown)?;
                if grant.agent_id != consumption.agent_id {
                    return Err(ControlError::EnrollmentBindingMismatch);
                }
                if grant.is_consumed() {
                    if grant.consumed_at_unix_ms == Some(consumption.consumed_at_unix_ms)
                        && grant.consumed_by_session_id.as_deref()
                            == Some(consumption.session_id.as_str())
                    {
                        return Ok(());
                    }
                    return Err(ControlError::EnrollmentConsumed);
                }
                if consumption.consumed_at_unix_ms >= grant.expires_at_unix_ms {
                    return Err(ControlError::EnrollmentExpired);
                }
                if consumption.consumed_at_unix_ms < grant.issued_at_unix_ms {
                    return Err(ControlError::InvalidField("consumed_at_unix_ms"));
                }
                Ok(())
            }
            Event::SessionRegistered(record) => {
                validate_session_record(record)?;
                if let Some(existing) = self.sessions.get(&record.session_id) {
                    if existing != record {
                        return Err(ControlError::SessionConflict(record.session_id.clone()));
                    }
                    return Ok(());
                }
                if let Some(owner) = self.session_tokens.get(&record.resume_token_hash) {
                    return Err(ControlError::Corrupt(format!(
                        "session resume token already owned by {owner}"
                    )));
                }
                let consumed = self.enrollments.values().any(|grant| {
                    grant.consumed_by_session_id.as_deref() == Some(record.session_id.as_str())
                        && grant.agent_id == record.agent_id
                        && grant.tenant_id == record.tenant_id
                        && grant.host_id == record.host_id
                        && grant.environment == record.environment
                });
                if !consumed {
                    return Err(ControlError::NotFound {
                        kind: "enrollment session",
                        id: record.session_id.clone(),
                    });
                }
                let agent = self
                    .agents
                    .get(&(record.tenant_id.clone(), record.agent_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "agent",
                        id: record.agent_id.clone(),
                    })?;
                if agent.host_id != record.host_id {
                    return Err(ControlError::SessionConflict(record.session_id.clone()));
                }
                Ok(())
            }
            Event::SessionResumed(resumption) => {
                validate_timestamp(resumption.resumed_at_unix_ms)?;
                let session = self
                    .sessions
                    .get(&resumption.session_id)
                    .ok_or_else(|| ControlError::SessionUnknown(resumption.session_id.clone()))?;
                if session.resume_token_hash != resumption.old_token_hash {
                    return Err(ControlError::SessionUnknown(resumption.session_id.clone()));
                }
                if session.is_revoked() {
                    return Err(ControlError::SessionRevoked(resumption.session_id.clone()));
                }
                if session.is_expired(resumption.resumed_at_unix_ms) {
                    return Err(ControlError::SessionExpired(resumption.session_id.clone()));
                }
                if !is_lower_hex_64(&resumption.new_token_hash) {
                    return Err(ControlError::InvalidField("resume_token_hash"));
                }
                if resumption.new_token_hash == resumption.old_token_hash {
                    return Err(ControlError::InvalidField("resume_token_hash"));
                }
                if self.session_tokens.contains_key(&resumption.new_token_hash) {
                    return Err(ControlError::Corrupt(
                        "rotated session resume token already exists".to_owned(),
                    ));
                }
                if resumption.resumed_at_unix_ms < session.created_at_unix_ms {
                    return Err(ControlError::InvalidField("resumed_at_unix_ms"));
                }
                Ok(())
            }
            Event::SessionRevoked(revocation) => {
                validate_id(&revocation.tenant_id, "tenant_id")
                    .map_err(|_| ControlError::InvalidField("tenant_id"))?;
                validate_session_id(&revocation.session_id)?;
                validate_error_code(&revocation.reason_code, "reason_code")
                    .map_err(|_| ControlError::InvalidField("reason_code"))?;
                validate_timestamp(revocation.revoked_at_unix_ms)?;
                let session = self
                    .sessions
                    .get(&revocation.session_id)
                    .ok_or_else(|| ControlError::SessionUnknown(revocation.session_id.clone()))?;
                if session.tenant_id != revocation.tenant_id {
                    return Err(ControlError::SessionUnknown(revocation.session_id.clone()));
                }
                if session.is_revoked() {
                    return Ok(());
                }
                if revocation.revoked_at_unix_ms < session.created_at_unix_ms {
                    return Err(ControlError::InvalidField("revoked_at_unix_ms"));
                }
                Ok(())
            }
            Event::JobCreated(job) => {
                validate_job_record(job)?;
                if !self
                    .hosts
                    .contains_key(&(job.tenant_id.clone(), job.host_id.clone()))
                {
                    return Err(ControlError::NotFound {
                        kind: "host",
                        id: job.host_id.clone(),
                    });
                }
                let agent = self
                    .agents
                    .get(&(job.tenant_id.clone(), job.agent_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "agent",
                        id: job.agent_id.clone(),
                    })?;
                if agent.host_id != job.host_id {
                    return Err(ControlError::NotFound {
                        kind: "agent on host",
                        id: job.agent_id.clone(),
                    });
                }
                if let Some(existing) = self.jobs.get(&(job.tenant_id.clone(), job.job_id.clone()))
                    && existing != job
                {
                    return Err(ControlError::JobConflict(job.job_id.clone()));
                }
                Ok(())
            }
            Event::JobAuthorized(authorization) => {
                authorization.validate()?;
                let job = self
                    .jobs
                    .get(&(
                        authorization.tenant_id.clone(),
                        authorization.job_id.clone(),
                    ))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: authorization.job_id.clone(),
                    })?;
                if job.state != ControlJobState::Created {
                    return Err(ControlError::InvalidTransition {
                        job_id: authorization.job_id.clone(),
                        from: job.state,
                        to: ControlJobState::Created,
                    });
                }
                if authorization.grant.binding.host_id != job.host_id
                    || authorization.grant.binding.agent_id != job.agent_id
                    || authorization.grant.binding.operation_id != job.operation_id
                    || authorization.grant.binding.operation_version != job.operation_version
                    || authorization.grant.binding.parameter_hash != job.parameter_hash
                {
                    return Err(ControlError::JobConflict(authorization.job_id.clone()));
                }
                if authorization.authorized_at_unix_ms < job.created_at_unix_ms {
                    return Err(ControlError::InvalidField("authorized_at_unix_ms"));
                }
                if let Some(existing) = self.authorizations.get(&(
                    authorization.tenant_id.clone(),
                    authorization.job_id.clone(),
                )) {
                    if existing == authorization.as_ref() {
                        return Ok(());
                    }
                    return Err(ControlError::JobConflict(authorization.job_id.clone()));
                }
                Ok(())
            }
            Event::JobDispatched(dispatch) => {
                validate_session_id(&dispatch.session_id)?;
                validate_timestamp(dispatch.dispatched_at_unix_ms)?;
                let job = self
                    .jobs
                    .get(&(dispatch.tenant_id.clone(), dispatch.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: dispatch.job_id.clone(),
                    })?;
                match job.state {
                    ControlJobState::Created => {}
                    ControlJobState::Dispatched
                        if job.session_id.as_deref() == Some(dispatch.session_id.as_str())
                            && job.dispatched_at_unix_ms
                                == Some(dispatch.dispatched_at_unix_ms) =>
                    {
                        return Ok(());
                    }
                    state => {
                        return Err(ControlError::InvalidTransition {
                            job_id: dispatch.job_id.clone(),
                            from: state,
                            to: ControlJobState::Dispatched,
                        });
                    }
                }
                if dispatch.dispatched_at_unix_ms < job.created_at_unix_ms {
                    return Err(ControlError::InvalidField("dispatched_at_unix_ms"));
                }
                Ok(())
            }
            Event::JobAttemptRecorded(attempt) => {
                validate_id(&attempt.tenant_id, "tenant_id")
                    .map_err(|_| ControlError::InvalidField("tenant_id"))?;
                validate_id(&attempt.job_id, "job_id")
                    .map_err(|_| ControlError::InvalidField("job_id"))?;
                if attempt.attempt == 0
                    || attempt.status.is_empty()
                    || attempt.status.len() > 32
                    || !is_lower_hex_64(&attempt.result_hash)
                {
                    return Err(ControlError::InvalidField("attempt"));
                }
                if let Some(code) = &attempt.error_code {
                    validate_error_code(code, "error_code")
                        .map_err(|_| ControlError::InvalidField("error_code"))?;
                }
                validate_timestamp(attempt.recorded_at_unix_ms)?;
                if let Some(at) = attempt.acknowledged_at_unix_ms {
                    validate_timestamp(at)?;
                }
                Ok(())
            }
            Event::JobResultAcknowledged(ack) => {
                validate_id(&ack.tenant_id, "tenant_id")
                    .map_err(|_| ControlError::InvalidField("tenant_id"))?;
                validate_id(&ack.job_id, "job_id")
                    .map_err(|_| ControlError::InvalidField("job_id"))?;
                if ack.attempt == 0
                    || ack.ack_id.is_empty()
                    || ack.ack_id.len() > MAX_ACK_ID_CHARS
                    || ack.ack_id.chars().any(char::is_control)
                {
                    return Err(ControlError::InvalidField("ack_id"));
                }
                validate_timestamp(ack.acknowledged_at_unix_ms)?;
                Ok(())
            }
            Event::JobStateChanged(transition) => {
                validate_timestamp(transition.finished_at_unix_ms)?;
                if let Some(code) = &transition.error_code {
                    validate_error_code(code, "error_code")
                        .map_err(|_| ControlError::InvalidField("error_code"))?;
                }
                let job = self
                    .jobs
                    .get(&(transition.tenant_id.clone(), transition.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: transition.job_id.clone(),
                    })?;
                if !transition.state.is_terminal() && transition.state != ControlJobState::Verifying
                {
                    return Err(ControlError::InvalidField("state"));
                }
                if job.state == transition.state
                    && job.finished_at_unix_ms == Some(transition.finished_at_unix_ms)
                    && job.error_code == transition.error_code
                {
                    return Ok(());
                }
                if job.state.is_terminal() {
                    return Err(ControlError::InvalidTransition {
                        job_id: transition.job_id.clone(),
                        from: job.state,
                        to: transition.state,
                    });
                }
                if job.state == ControlJobState::Created
                    && transition.state != ControlJobState::Cancelled
                {
                    return Err(ControlError::InvalidTransition {
                        job_id: transition.job_id.clone(),
                        from: job.state,
                        to: transition.state,
                    });
                }
                let earliest = job.dispatched_at_unix_ms.unwrap_or(job.created_at_unix_ms);
                if transition.finished_at_unix_ms < earliest {
                    return Err(ControlError::InvalidField("finished_at_unix_ms"));
                }
                validate_terminal_code(transition.state, transition.error_code.as_deref())?;
                Ok(())
            }
            Event::JobLeased(lease) => {
                validate_timestamp(lease.acquired_at_unix_ms)?;
                validate_timestamp(lease.expires_at_unix_ms)?;
                if lease.holder_id.is_empty()
                    || lease.holder_id.chars().count() > JobLease::MAX_HOLDER_CHARS
                    || lease.holder_id.chars().any(char::is_control)
                {
                    return Err(ControlError::InvalidField("holder_id"));
                }
                if lease.epoch == 0
                    || lease.expires_at_unix_ms <= lease.acquired_at_unix_ms
                    || lease.expires_at_unix_ms - lease.acquired_at_unix_ms > JobLease::MAX_TTL_MS
                {
                    return Err(ControlError::InvalidField("lease_window"));
                }
                let job = self
                    .jobs
                    .get(&(lease.tenant_id.clone(), lease.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: lease.job_id.clone(),
                    })?;
                if job.state.is_terminal() {
                    return Err(ControlError::InvalidField("job_state"));
                }
                Ok(())
            }
            Event::LeaseReleased(release) => {
                validate_timestamp(release.released_at_unix_ms)?;
                if release.holder_id.is_empty()
                    || release.holder_id.chars().count() > JobLease::MAX_HOLDER_CHARS
                    || release.epoch == 0
                {
                    return Err(ControlError::InvalidField("release"));
                }
                Ok(())
            }
            Event::JobVerified(record) => {
                validate_timestamp(record.verified_at_unix_ms)?;
                if record.evidence_ref.is_empty()
                    || record.evidence_ref.chars().count() > VerificationRecord::MAX_EVIDENCE_CHARS
                    || record.evidence_ref.chars().any(char::is_control)
                {
                    return Err(ControlError::InvalidField("evidence_ref"));
                }
                if !matches!(
                    record.outcome,
                    ControlJobState::Succeeded
                        | ControlJobState::Failed
                        | ControlJobState::UnknownOutcome
                ) {
                    return Err(ControlError::InvalidField("outcome"));
                }
                validate_terminal_code(record.outcome, record.reason_code.as_deref())?;
                let job = self
                    .jobs
                    .get(&(record.tenant_id.clone(), record.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: record.job_id.clone(),
                    })?;
                if job.state != ControlJobState::Verifying {
                    return Err(ControlError::InvalidTransition {
                        job_id: record.job_id.clone(),
                        from: job.state,
                        to: record.outcome,
                    });
                }
                Ok(())
            }
            Event::JobReconciled(record) => {
                validate_timestamp(record.reconciled_at_unix_ms)?;
                if let Some(code) = &record.reason_code {
                    validate_error_code(code, "reason_code")
                        .map_err(|_| ControlError::InvalidField("reason_code"))?;
                }
                let job = self
                    .jobs
                    .get(&(record.tenant_id.clone(), record.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: record.job_id.clone(),
                    })?;
                if record.resulting_state
                    != record.resolution.resulting_state().unwrap_or(job.state)
                {
                    return Err(ControlError::InvalidField("resulting_state"));
                }
                // Every resolution is a one-shot operator decision on a
                // dispatched job. Terminal state is final; a different answer
                // requires a new job and a new grant, not another resolution.
                if job.state != ControlJobState::Dispatched {
                    return Err(ControlError::InvalidTransition {
                        job_id: record.job_id.clone(),
                        from: job.state,
                        to: record.resulting_state,
                    });
                }
                let earliest = job.dispatched_at_unix_ms.unwrap_or(job.created_at_unix_ms);
                if record.reconciled_at_unix_ms < earliest {
                    return Err(ControlError::InvalidField("reconciled_at_unix_ms"));
                }
                if record.resolution != ReconciliationResolution::ConfirmedDelivered {
                    validate_terminal_code(record.resulting_state, record.reason_code.as_deref())?;
                }
                Ok(())
            }
            Event::ServiceInventoryReported(snapshot) => self.validate_service_snapshot(snapshot),
            Event::ServiceMetricsReported(snapshot) => self.validate_service_metrics(snapshot),
            Event::ServiceHealthReported(snapshot) => self.validate_service_health(snapshot),
            Event::ServiceLogsReported(snapshot) => self.validate_service_logs(snapshot),
        }
    }

    fn validate_service_snapshot(
        &self,
        snapshot: &ServiceInventorySnapshot,
    ) -> Result<(), ControlError> {
        validate_id(&snapshot.tenant_id, "tenant_id")
            .map_err(|_| ControlError::InvalidField("tenant_id"))?;
        validate_id(&snapshot.host_id, "host_id")
            .map_err(|_| ControlError::InvalidField("host_id"))?;
        validate_id(&snapshot.agent_id, "agent_id")
            .map_err(|_| ControlError::InvalidField("agent_id"))?;
        validate_timestamp(snapshot.observed_at_unix_ms)?;
        if snapshot.services.len() > MAX_MANAGED_SERVICES {
            return Err(ControlError::InvalidField("services"));
        }
        let agent = self
            .agents
            .get(&(snapshot.tenant_id.clone(), snapshot.agent_id.clone()))
            .ok_or_else(|| ControlError::NotFound {
                kind: "agent",
                id: snapshot.agent_id.clone(),
            })?;
        if agent.host_id != snapshot.host_id {
            return Err(ControlError::InvalidField("host_id"));
        }
        let mut service_ids: BTreeSet<&str> = BTreeSet::new();
        for service in &snapshot.services {
            if service.tenant_id != snapshot.tenant_id
                || service.host_id != snapshot.host_id
                || service.agent_id != snapshot.agent_id
                || service.observed_at_unix_ms != snapshot.observed_at_unix_ms
                || service.truncated != snapshot.truncated
            {
                return Err(ControlError::InvalidField("service_binding"));
            }
            validate_id(&service.service_id, "service_id")
                .map_err(|_| ControlError::InvalidField("service_id"))?;
            if !service_ids.insert(&service.service_id) {
                return Err(ControlError::InvalidField("service_id"));
            }
            if service.instances.len() > MAX_INSTANCES_PER_SERVICE {
                return Err(ControlError::InvalidField("instances"));
            }
            let mut instance_ids: BTreeSet<&str> = BTreeSet::new();
            for instance in &service.instances {
                validate_id(&instance.instance_id, "instance_id")
                    .map_err(|_| ControlError::InvalidField("instance_id"))?;
                if !instance_ids.insert(&instance.instance_id) || instance.pid == 0 {
                    return Err(ControlError::InvalidField("instance_id"));
                }
                for (value, field) in [
                    (&instance.name, "name"),
                    (&instance.executable, "executable"),
                    (&instance.cgroup, "cgroup"),
                    (&instance.state, "state"),
                ] {
                    if value.chars().count() > 512 || value.chars().any(char::is_control) {
                        return Err(ControlError::InvalidField(field));
                    }
                }
                if instance.threads == 0
                    || instance.fd_count > 1_000_000
                    || instance
                        .cpu_percent
                        .is_some_and(|cpu| !cpu.is_finite() || cpu < 0.0 || cpu > 102_400.0)
                    || instance.vsz_kib > 1 << 50
                    || instance.io_read_bytes > 1 << 50
                    || instance.io_write_bytes > 1 << 50
                    || instance.listening_ports.len() > 64
                    || instance.listening_ports.contains(&0)
                    || instance.container_id.chars().count() > 128
                {
                    return Err(ControlError::InvalidField("instance"));
                }
                if let Some(pressure) = &instance.pressure {
                    for value in [
                        pressure.cpu_some_avg10,
                        pressure.memory_some_avg10,
                        pressure.io_some_avg10,
                    ] {
                        if value.is_some_and(|value| {
                            !value.is_finite() || !(0.0..=100_000.0).contains(&value)
                        }) {
                            return Err(ControlError::InvalidField("pressure"));
                        }
                    }
                }
            }
        }
        if snapshot.systemd_units.len() > 512 {
            return Err(ControlError::InvalidField("systemd_units"));
        }
        for unit in &snapshot.systemd_units {
            validate_id(&unit.unit, "unit").map_err(|_| ControlError::InvalidField("unit"))?;
            if unit.description.chars().count() > 512
                || unit.description.chars().any(char::is_control)
                || unit.state.chars().count() > 32
            {
                return Err(ControlError::InvalidField("unit"));
            }
        }
        if snapshot.containers.len() > 128 {
            return Err(ControlError::InvalidField("containers"));
        }
        for container in &snapshot.containers {
            validate_id(&container.container_id, "container_id")
                .map_err(|_| ControlError::InvalidField("container_id"))?;
            validate_id(&container.service_id, "service_id")
                .map_err(|_| ControlError::InvalidField("service_id"))?;
        }
        if snapshot.registered_services.len() > 256 {
            return Err(ControlError::InvalidField("registered_services"));
        }
        for service in &snapshot.registered_services {
            validate_id(&service.service_id, "service_id")
                .map_err(|_| ControlError::InvalidField("service_id"))?;
            validate_id(&service.display_name, "display_name")
                .map_err(|_| ControlError::InvalidField("display_name"))?;
        }
        Ok(())
    }

    fn validate_agent_binding(
        &self,
        tenant_id: &str,
        host_id: &str,
        agent_id: &str,
    ) -> Result<(), ControlError> {
        validate_id(tenant_id, "tenant_id").map_err(|_| ControlError::InvalidField("tenant_id"))?;
        validate_id(host_id, "host_id").map_err(|_| ControlError::InvalidField("host_id"))?;
        validate_id(agent_id, "agent_id").map_err(|_| ControlError::InvalidField("agent_id"))?;
        let agent = self
            .agents
            .get(&(tenant_id.to_owned(), agent_id.to_owned()))
            .ok_or_else(|| ControlError::NotFound {
                kind: "agent",
                id: agent_id.to_owned(),
            })?;
        if agent.host_id != host_id {
            return Err(ControlError::InvalidField("host_id"));
        }
        Ok(())
    }

    fn validate_service_metrics(
        &self,
        snapshot: &ServiceMetricsSnapshot,
    ) -> Result<(), ControlError> {
        self.validate_agent_binding(&snapshot.tenant_id, &snapshot.host_id, &snapshot.agent_id)?;
        validate_timestamp(snapshot.observed_at_unix_ms)?;
        if snapshot.samples.len() > MAX_METRICS_PER_REPORT {
            return Err(ControlError::InvalidField("service_metrics"));
        }
        for sample in &snapshot.samples {
            validate_id(&sample.service_id, "service_id")
                .map_err(|_| ControlError::InvalidField("service_id"))?;
            validate_id(&sample.instance_id, "instance_id")
                .map_err(|_| ControlError::InvalidField("instance_id"))?;
            if sample.pid == 0 || sample.sampled_at_unix_ms == 0 {
                return Err(ControlError::InvalidField("sample"));
            }
            if sample
                .cpu_percent
                .is_some_and(|cpu| !cpu.is_finite() || !(0.0..=102_400.0).contains(&cpu))
            {
                return Err(ControlError::InvalidField("cpu_percent"));
            }
            if sample.rss_kib.unwrap_or(0) > 1 << 40
                || sample.vsz_kib.unwrap_or(0) > 1 << 50
                || sample.io_read_bytes.unwrap_or(0) > 1 << 50
                || sample.io_write_bytes.unwrap_or(0) > 1 << 50
                || sample.fd_count.unwrap_or(0) > 1_000_000
            {
                return Err(ControlError::InvalidField("sample"));
            }
            if sample
                .threads
                .is_some_and(|threads| threads == 0 || threads > 65_536)
            {
                return Err(ControlError::InvalidField("threads"));
            }
            if let Some(pressure) = &sample.pressure {
                for value in [
                    pressure.cpu_some_avg10,
                    pressure.memory_some_avg10,
                    pressure.io_some_avg10,
                ] {
                    if value.is_some_and(|value| {
                        !value.is_finite() || !(0.0..=100_000.0).contains(&value)
                    }) {
                        return Err(ControlError::InvalidField("pressure"));
                    }
                }
            }
        }
        Ok(())
    }

    fn validate_service_health(
        &self,
        snapshot: &ServiceHealthSnapshot,
    ) -> Result<(), ControlError> {
        self.validate_agent_binding(&snapshot.tenant_id, &snapshot.host_id, &snapshot.agent_id)?;
        validate_timestamp(snapshot.observed_at_unix_ms)?;
        if snapshot.checks.len() > MAX_HEALTH_CHECKS_PER_REPORT {
            return Err(ControlError::InvalidField("service_health"));
        }
        let mut seen = BTreeSet::new();
        for check in &snapshot.checks {
            validate_id(&check.check_id, "check_id")
                .map_err(|_| ControlError::InvalidField("check_id"))?;
            validate_id(&check.service_id, "service_id")
                .map_err(|_| ControlError::InvalidField("service_id"))?;
            if !seen.insert((&check.service_id, &check.check_id)) {
                return Err(ControlError::InvalidField("check_id"));
            }
            if !matches!(check.status.as_str(), "unknown" | "up" | "down") {
                return Err(ControlError::InvalidField("status"));
            }
            if check.error_code.chars().count() > 128
                || check.error_code.chars().any(char::is_control)
            {
                return Err(ControlError::InvalidField("error_code"));
            }
            if check
                .status_code
                .is_some_and(|code| !(100..=599).contains(&code))
            {
                return Err(ControlError::InvalidField("status_code"));
            }
        }
        Ok(())
    }

    fn validate_service_logs(&self, snapshot: &ServiceLogsSnapshot) -> Result<(), ControlError> {
        self.validate_agent_binding(&snapshot.tenant_id, &snapshot.host_id, &snapshot.agent_id)?;
        validate_timestamp(snapshot.observed_at_unix_ms)?;
        if snapshot.lines.len() > MAX_LOG_LINES_PER_REPORT {
            return Err(ControlError::InvalidField("service_logs"));
        }
        for line in &snapshot.lines {
            validate_id(&line.service_id, "service_id")
                .map_err(|_| ControlError::InvalidField("service_id"))?;
            validate_id(&line.source, "source")
                .map_err(|_| ControlError::InvalidField("source"))?;
            if line.source.contains('/') || line.source.contains('\\') || line.source == ".." {
                return Err(ControlError::InvalidField("source"));
            }
            if line.observed_at_unix_ms == 0 {
                return Err(ControlError::InvalidField("observed_at_unix_ms"));
            }
            if line.line.chars().count() > MAX_LOG_LINE_CHARS
                || line
                    .line
                    .chars()
                    .any(|character| character.is_control() && character != '\t')
            {
                return Err(ControlError::InvalidField("line"));
            }
        }
        Ok(())
    }

    fn apply_event(&mut self, event: &Event) -> Result<(), ControlError> {
        match event {
            Event::HostRegistered(record) => {
                self.hosts.insert(
                    (record.tenant_id.clone(), record.host_id.clone()),
                    record.clone(),
                );
            }
            Event::AgentRegistered(record) => {
                self.agents.insert(
                    (record.tenant_id.clone(), record.agent_id.clone()),
                    record.clone(),
                );
            }
            Event::EnrollmentIssued(record) => {
                self.enrollments
                    .insert(record.token_hash.clone(), record.clone());
            }
            Event::EnrollmentConsumed(consumption) => {
                let grant = self
                    .enrollments
                    .get_mut(&consumption.token_hash)
                    .ok_or(ControlError::EnrollmentUnknown)?;
                grant.consumed_at_unix_ms = Some(consumption.consumed_at_unix_ms);
                grant.consumed_by_session_id = Some(consumption.session_id.clone());
            }
            Event::SessionRegistered(record) => {
                self.session_tokens
                    .insert(record.resume_token_hash.clone(), record.session_id.clone());
                self.sessions
                    .insert(record.session_id.clone(), record.clone());
            }
            Event::SessionResumed(resumption) => {
                if let Some(session) = self.sessions.get_mut(&resumption.session_id) {
                    self.session_tokens.remove(&resumption.old_token_hash);
                    session.resume_token_hash = resumption.new_token_hash.clone();
                    session.resumed_at_unix_ms = Some(resumption.resumed_at_unix_ms);
                    self.session_tokens.insert(
                        resumption.new_token_hash.clone(),
                        resumption.session_id.clone(),
                    );
                }
            }
            Event::SessionRevoked(revocation) => {
                if let Some(session) = self.sessions.get_mut(&revocation.session_id) {
                    session.revoked_at_unix_ms = Some(revocation.revoked_at_unix_ms);
                }
            }
            Event::JobCreated(job) => {
                self.jobs
                    .insert((job.tenant_id.clone(), job.job_id.clone()), job.clone());
            }
            Event::JobAuthorized(authorization) => {
                self.authorizations.insert(
                    (
                        authorization.tenant_id.clone(),
                        authorization.job_id.clone(),
                    ),
                    authorization.as_ref().clone(),
                );
            }
            Event::JobDispatched(dispatch) => {
                let job = self
                    .jobs
                    .get_mut(&(dispatch.tenant_id.clone(), dispatch.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: dispatch.job_id.clone(),
                    })?;
                job.state = ControlJobState::Dispatched;
                job.session_id = Some(dispatch.session_id.clone());
                job.dispatched_at_unix_ms = Some(dispatch.dispatched_at_unix_ms);
            }
            Event::JobAttemptRecorded(attempt) => {
                self.attempts
                    .entry((attempt.tenant_id.clone(), attempt.job_id.clone()))
                    .or_default()
                    .push(attempt.clone());
            }
            Event::JobResultAcknowledged(ack) => {
                if let Some(attempts) = self
                    .attempts
                    .get_mut(&(ack.tenant_id.clone(), ack.job_id.clone()))
                    && let Some(attempt) = attempts.iter_mut().find(|a| a.attempt == ack.attempt)
                {
                    attempt.acknowledged_at_unix_ms = Some(ack.acknowledged_at_unix_ms);
                    attempt.ack_id = Some(ack.ack_id.clone());
                }
            }
            Event::JobStateChanged(transition) => {
                let job = self
                    .jobs
                    .get_mut(&(transition.tenant_id.clone(), transition.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: transition.job_id.clone(),
                    })?;
                job.state = transition.state;
                job.finished_at_unix_ms = Some(transition.finished_at_unix_ms);
                job.error_code = transition.error_code.clone();
            }
            Event::JobLeased(lease) => {
                self.leases.insert(
                    (lease.tenant_id.clone(), lease.job_id.clone()),
                    lease.clone(),
                );
            }
            Event::LeaseReleased(release) => {
                self.leases
                    .remove(&(release.tenant_id.clone(), release.job_id.clone()));
            }
            Event::JobVerified(record) => {
                self.verifications
                    .entry((record.tenant_id.clone(), record.job_id.clone()))
                    .or_default()
                    .push(record.clone());
                let job = self
                    .jobs
                    .get_mut(&(record.tenant_id.clone(), record.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: record.job_id.clone(),
                    })?;
                job.state = record.outcome;
                job.finished_at_unix_ms = Some(record.verified_at_unix_ms);
                job.error_code = record.reason_code.clone();
            }
            Event::JobReconciled(record) => {
                self.reconciliations
                    .entry((record.tenant_id.clone(), record.job_id.clone()))
                    .or_default()
                    .push(record.clone());
                let job = self
                    .jobs
                    .get_mut(&(record.tenant_id.clone(), record.job_id.clone()))
                    .ok_or_else(|| ControlError::NotFound {
                        kind: "job",
                        id: record.job_id.clone(),
                    })?;
                if job.state != record.resulting_state {
                    job.state = record.resulting_state;
                    job.finished_at_unix_ms = Some(record.reconciled_at_unix_ms);
                    job.error_code = record.reason_code.clone();
                }
            }
            Event::ServiceInventoryReported(snapshot) => {
                self.services.retain(|_, service| {
                    !(service.tenant_id == snapshot.tenant_id
                        && service.host_id == snapshot.host_id
                        && service.agent_id == snapshot.agent_id)
                });
                for service in &snapshot.services {
                    self.services.insert(
                        (service.tenant_id.clone(), service.service_id.clone()),
                        service.clone(),
                    );
                }
                self.inventory_metadata.insert(
                    (
                        snapshot.tenant_id.clone(),
                        snapshot.host_id.clone(),
                        snapshot.agent_id.clone(),
                    ),
                    InventoryMetadata {
                        tenant_id: snapshot.tenant_id.clone(),
                        host_id: snapshot.host_id.clone(),
                        agent_id: snapshot.agent_id.clone(),
                        observed_at_unix_ms: snapshot.observed_at_unix_ms,
                        systemd_units: snapshot.systemd_units.clone(),
                        containers: snapshot.containers.clone(),
                        registered_services: snapshot.registered_services.clone(),
                    },
                );
            }
            Event::ServiceMetricsReported(snapshot) => {
                for sample in &snapshot.samples {
                    let key = (
                        snapshot.tenant_id.clone(),
                        sample.service_id.clone(),
                        sample.instance_id.clone(),
                    );
                    if !self.metrics.contains_key(&key) && self.metrics.len() >= MAX_METRIC_SERIES {
                        continue;
                    }
                    let history = self.metrics.entry(key).or_default();
                    history.push_back(sample.clone());
                    while history.len() > MAX_METRIC_HISTORY {
                        history.pop_front();
                    }
                }
            }
            Event::ServiceHealthReported(snapshot) => {
                for check in &snapshot.checks {
                    if !self.health.contains_key(&(
                        snapshot.tenant_id.clone(),
                        check.service_id.clone(),
                        check.check_id.clone(),
                    )) && self.health.len() >= MAX_STORED_HEALTH_CHECKS
                    {
                        continue;
                    }
                    self.health.insert(
                        (
                            snapshot.tenant_id.clone(),
                            check.service_id.clone(),
                            check.check_id.clone(),
                        ),
                        {
                            let mut stamped = check.clone();
                            if stamped.observed_at_unix_ms == 0 {
                                stamped.observed_at_unix_ms = snapshot.observed_at_unix_ms;
                            }
                            stamped
                        },
                    );
                }
            }
            Event::ServiceLogsReported(snapshot) => {
                for line in &snapshot.lines {
                    let key = (snapshot.tenant_id.clone(), line.service_id.clone());
                    if !self.logs.contains_key(&key) && self.logs.len() >= MAX_LOG_SERVICES {
                        continue;
                    }
                    let history = self.logs.entry(key).or_default();
                    history.push_back(line.clone());
                    while history.len() > MAX_LOG_HISTORY {
                        history.pop_front();
                    }
                }
            }
        }
        Ok(())
    }
}

fn validate_session_record(record: &SessionRecord) -> Result<(), ControlError> {
    validate_id(&record.tenant_id, "tenant_id")
        .map_err(|_| ControlError::InvalidField("tenant_id"))?;
    validate_id(&record.host_id, "host_id").map_err(|_| ControlError::InvalidField("host_id"))?;
    validate_id(&record.environment, "environment")
        .map_err(|_| ControlError::InvalidField("environment"))?;
    validate_id(&record.agent_id, "agent_id")
        .map_err(|_| ControlError::InvalidField("agent_id"))?;
    validate_session_id(&record.session_id)?;
    if !is_lower_hex_64(&record.resume_token_hash) {
        return Err(ControlError::InvalidField("resume_token_hash"));
    }
    validate_capability_set(&record.capabilities)?;
    if record.capabilities.is_empty() {
        return Err(ControlError::InvalidField("capabilities"));
    }
    validate_timestamp(record.created_at_unix_ms)?;
    if record.expires_at_unix_ms <= record.created_at_unix_ms {
        return Err(ControlError::InvalidField("expires_at_unix_ms"));
    }
    if let Some(resumed_at) = record.resumed_at_unix_ms {
        validate_timestamp(resumed_at)?;
        if resumed_at < record.created_at_unix_ms {
            return Err(ControlError::InvalidField("resumed_at_unix_ms"));
        }
    }
    if let Some(revoked_at) = record.revoked_at_unix_ms {
        validate_timestamp(revoked_at)?;
        if revoked_at < record.created_at_unix_ms {
            return Err(ControlError::InvalidField("revoked_at_unix_ms"));
        }
    }
    Ok(())
}

fn validate_host_record(record: &HostRecord) -> Result<(), ControlError> {
    validate_id(&record.tenant_id, "tenant_id")
        .map_err(|_| ControlError::InvalidField("tenant_id"))?;
    validate_id(&record.host_id, "host_id").map_err(|_| ControlError::InvalidField("host_id"))?;
    validate_id(&record.environment, "environment")
        .map_err(|_| ControlError::InvalidField("environment"))?;
    validate_timestamp(record.registered_at_unix_ms)
}

fn validate_agent_record(record: &AgentRecord) -> Result<(), ControlError> {
    validate_id(&record.tenant_id, "tenant_id")
        .map_err(|_| ControlError::InvalidField("tenant_id"))?;
    validate_id(&record.host_id, "host_id").map_err(|_| ControlError::InvalidField("host_id"))?;
    validate_id(&record.agent_id, "agent_id")
        .map_err(|_| ControlError::InvalidField("agent_id"))?;
    validate_id(&record.environment, "environment")
        .map_err(|_| ControlError::InvalidField("environment"))?;
    if !is_lower_hex_64(&record.public_key_hex) {
        return Err(ControlError::InvalidPublicKey);
    }
    validate_timestamp(record.registered_at_unix_ms)
}

fn validate_enrollment_record(record: &EnrollmentGrant) -> Result<(), ControlError> {
    if !is_lower_hex_64(&record.token_hash) {
        return Err(ControlError::InvalidField("token_hash"));
    }
    validate_id(&record.tenant_id, "tenant_id")
        .map_err(|_| ControlError::InvalidField("tenant_id"))?;
    validate_id(&record.host_id, "host_id").map_err(|_| ControlError::InvalidField("host_id"))?;
    validate_id(&record.environment, "environment")
        .map_err(|_| ControlError::InvalidField("environment"))?;
    validate_id(&record.agent_id, "agent_id")
        .map_err(|_| ControlError::InvalidField("agent_id"))?;
    validate_capability_set(&record.capabilities)?;
    validate_timestamp(record.issued_at_unix_ms)?;
    if record.expires_at_unix_ms <= record.issued_at_unix_ms {
        return Err(ControlError::InvalidField("expires_at_unix_ms"));
    }
    let ttl_ms = record.expires_at_unix_ms - record.issued_at_unix_ms;
    if !(MIN_TTL_MS..=MAX_TTL_MS).contains(&ttl_ms) {
        return Err(ControlError::InvalidField("expires_at_unix_ms"));
    }
    if let Some(consumed_at) = record.consumed_at_unix_ms {
        validate_timestamp(consumed_at)?;
        if consumed_at < record.issued_at_unix_ms || consumed_at >= record.expires_at_unix_ms {
            return Err(ControlError::InvalidField("consumed_at_unix_ms"));
        }
        if record.consumed_by_session_id.is_none() {
            return Err(ControlError::InvalidField("consumed_by_session_id"));
        }
    }
    if let Some(session_id) = &record.consumed_by_session_id {
        validate_session_id(session_id)?;
    }
    Ok(())
}

/// Arguments must be one bounded JSON object. They are data, never a command:
/// the operation's own typed validation runs on the agent.
fn validate_arguments_json(arguments: &str) -> Result<(), ControlError> {
    if arguments.len() > MAX_ARGUMENTS_BYTES {
        return Err(ControlError::InvalidField("arguments_json"));
    }
    match serde_json::from_str::<serde_json::Value>(arguments) {
        Ok(serde_json::Value::Object(_)) => Ok(()),
        _ => Err(ControlError::InvalidField("arguments_json")),
    }
}

fn validate_job_record(job: &ControlJob) -> Result<(), ControlError> {
    validate_id(&job.tenant_id, "tenant_id")
        .map_err(|_| ControlError::InvalidField("tenant_id"))?;
    validate_id(&job.host_id, "host_id").map_err(|_| ControlError::InvalidField("host_id"))?;
    validate_id(&job.agent_id, "agent_id").map_err(|_| ControlError::InvalidField("agent_id"))?;
    validate_id(&job.job_id, "job_id").map_err(|_| ControlError::InvalidField("job_id"))?;
    let operation = OperationId::parse(&job.operation_id)
        .ok_or_else(|| ControlError::InvalidOperation(job.operation_id.clone()))?;
    if operation.spec().version != job.operation_version {
        return Err(ControlError::InvalidOperationVersion {
            operation_id: job.operation_id.clone(),
            version: job.operation_version,
        });
    }
    if !is_lower_hex_64(&job.parameter_hash) {
        return Err(ControlError::InvalidParameterHash);
    }
    validate_arguments_json(&job.arguments_json)?;
    validate_timestamp(job.created_at_unix_ms)?;
    if let Some(dispatched_at) = job.dispatched_at_unix_ms {
        validate_timestamp(dispatched_at)?;
        if dispatched_at < job.created_at_unix_ms {
            return Err(ControlError::InvalidField("dispatched_at_unix_ms"));
        }
    }
    if let Some(session_id) = &job.session_id {
        validate_session_id(session_id)?;
    }
    if let Some(finished_at) = job.finished_at_unix_ms {
        validate_timestamp(finished_at)?;
        let earliest = job.dispatched_at_unix_ms.unwrap_or(job.created_at_unix_ms);
        if finished_at < earliest {
            return Err(ControlError::InvalidField("finished_at_unix_ms"));
        }
    }
    if let Some(code) = &job.error_code {
        validate_error_code(code, "error_code")
            .map_err(|_| ControlError::InvalidField("error_code"))?;
    }
    match job.state {
        ControlJobState::Created => {
            if job.dispatched_at_unix_ms.is_some()
                || job.session_id.is_some()
                || job.finished_at_unix_ms.is_some()
                || job.error_code.is_some()
            {
                return Err(ControlError::InvalidField("state"));
            }
        }
        ControlJobState::Dispatched => {
            if job.dispatched_at_unix_ms.is_none()
                || job.session_id.is_none()
                || job.finished_at_unix_ms.is_some()
                || job.error_code.is_some()
            {
                return Err(ControlError::InvalidField("state"));
            }
        }
        ControlJobState::Cancelled => {
            if job.finished_at_unix_ms.is_none() {
                return Err(ControlError::InvalidField("finished_at_unix_ms"));
            }
            if job.dispatched_at_unix_ms.is_some() != job.session_id.is_some() {
                return Err(ControlError::InvalidField("session_id"));
            }
        }
        state => {
            if job.finished_at_unix_ms.is_none() {
                return Err(ControlError::InvalidField("finished_at_unix_ms"));
            }
            if job.dispatched_at_unix_ms.is_none() || job.session_id.is_none() {
                return Err(ControlError::InvalidField("dispatched_at_unix_ms"));
            }
            validate_terminal_code(state, job.error_code.as_deref())?;
        }
    }
    Ok(())
}

fn validate_terminal_code(
    state: ControlJobState,
    error_code: Option<&str>,
) -> Result<(), ControlError> {
    match state {
        ControlJobState::Succeeded | ControlJobState::Cancelled => Ok(()),
        ControlJobState::Verifying if error_code.is_none() => Ok(()),
        ControlJobState::Failed | ControlJobState::UnknownOutcome => {
            let code = error_code.ok_or(ControlError::InvalidField("error_code"))?;
            validate_error_code(code, "error_code")
                .map_err(|_| ControlError::InvalidField("error_code"))
        }
        ControlJobState::Verifying => Err(ControlError::InvalidField("error_code")),
        ControlJobState::Created | ControlJobState::Dispatched => {
            Err(ControlError::InvalidField("state"))
        }
    }
}

fn result_transition(
    status: ResultStatus,
    error_code: Option<&str>,
) -> Result<(ControlJobState, Option<String>), ControlError> {
    match status {
        ResultStatus::Ok => {
            if error_code.is_some() {
                return Err(ControlError::InvalidField("error_code"));
            }
            Ok((ControlJobState::Verifying, None))
        }
        ResultStatus::Failed => {
            let code = error_code.ok_or(ControlError::InvalidField("error_code"))?;
            validate_error_code(code, "error_code")
                .map_err(|_| ControlError::InvalidField("error_code"))?;
            Ok((ControlJobState::Failed, Some(code.to_owned())))
        }
        ResultStatus::Denied => {
            let code = error_code.unwrap_or("policy_denied");
            validate_error_code(code, "error_code")
                .map_err(|_| ControlError::InvalidField("error_code"))?;
            Ok((ControlJobState::Failed, Some(code.to_owned())))
        }
        ResultStatus::Timeout => {
            let code = error_code.unwrap_or("timeout");
            validate_error_code(code, "error_code")
                .map_err(|_| ControlError::InvalidField("error_code"))?;
            Ok((ControlJobState::UnknownOutcome, Some(code.to_owned())))
        }
        ResultStatus::UnknownOutcome => {
            let code = error_code.unwrap_or("unknown_outcome");
            validate_error_code(code, "error_code")
                .map_err(|_| ControlError::InvalidField("error_code"))?;
            Ok((ControlJobState::UnknownOutcome, Some(code.to_owned())))
        }
        ResultStatus::Unspecified => Err(ControlError::InvalidField("status")),
    }
}

fn validate_capability_set(capabilities: &BTreeSet<String>) -> Result<(), ControlError> {
    if capabilities.is_empty() {
        return Err(ControlError::InvalidField("capabilities"));
    }
    let values: Vec<String> = capabilities.iter().cloned().collect();
    validate_capabilities(&values).map_err(|_| ControlError::InvalidField("capabilities"))?;
    for capability in capabilities {
        if OperationId::parse(capability).is_none() {
            return Err(ControlError::InvalidOperation(capability.clone()));
        }
    }
    Ok(())
}

fn validate_ttl(ttl_ms: u64) -> Result<(), ControlError> {
    if (MIN_TTL_MS..=MAX_TTL_MS).contains(&ttl_ms) {
        Ok(())
    } else {
        Err(ControlError::InvalidField("ttl_ms"))
    }
}

fn validate_timestamp(value: u64) -> Result<(), ControlError> {
    if value == 0 {
        Err(ControlError::InvalidField("unix_ms"))
    } else {
        Ok(())
    }
}

fn validate_session_id(value: &str) -> Result<(), ControlError> {
    if value.trim().is_empty()
        || value.chars().count() > MAX_SESSION_ID_CHARS
        || value.chars().any(char::is_control)
    {
        return Err(ControlError::InvalidField("session_id"));
    }
    Ok(())
}

fn is_lower_hex_64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn token_is_well_formed(token: &str) -> bool {
    token.len() == TOKEN_CHARS
        && token.starts_with(TOKEN_PREFIX)
        && token[TOKEN_PREFIX.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn generate_token() -> Result<String, ControlError> {
    let mut bytes = [0u8; 32];
    fill(&mut bytes).map_err(|_| ControlError::Randomness)?;
    let mut token = String::with_capacity(TOKEN_CHARS);
    token.push_str(TOKEN_PREFIX);
    for byte in bytes {
        use std::fmt::Write as _;
        write!(&mut token, "{byte:02x}").map_err(|_| ControlError::Randomness)?;
    }
    Ok(token)
}

/// Hash opaque result bytes into a bounded, comparable result identity.
pub fn result_hash(bytes: &[u8]) -> String {
    sha256_hex(bytes)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut output = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

impl SessionResumer for ControlStore {
    fn resume(
        &mut self,
        token: &str,
        session_id: &str,
        new_token_hash: &str,
        binding: &EnrollmentBinding,
        now_ms: u64,
    ) -> Result<SessionResumeIdentity, SessionResumeError> {
        binding
            .validate()
            .map_err(|_| SessionResumeError::BindingMismatch)?;
        if !session_token_is_well_formed(token) {
            return Err(SessionResumeError::MalformedToken);
        }
        if !is_lower_hex_64(new_token_hash) {
            return Err(SessionResumeError::InvalidField("resume_token_hash"));
        }
        if now_ms == 0 {
            return Err(SessionResumeError::InvalidField("now_ms"));
        }
        let old_token_hash = hash_session_token(token);
        let record = self
            .state
            .session_tokens
            .get(&old_token_hash)
            .and_then(|id| self.state.sessions.get(id))
            .cloned()
            .ok_or(SessionResumeError::UnknownToken)?;
        if record.session_id != session_id {
            return Err(SessionResumeError::UnknownToken);
        }
        if record.is_revoked() {
            return Err(SessionResumeError::Revoked);
        }
        if record.is_expired(now_ms) {
            return Err(SessionResumeError::Expired);
        }
        if record.tenant_id != binding.tenant_id
            || record.host_id != binding.host_id
            || record.environment != binding.environment
            || record.agent_id != binding.agent_id
        {
            return Err(SessionResumeError::BindingMismatch);
        }
        for capability in &binding.requested_capabilities {
            if !record.capabilities.contains(capability) {
                return Err(SessionResumeError::BindingMismatch);
            }
        }
        if new_token_hash == old_token_hash {
            return Err(SessionResumeError::InvalidField("resume_token_hash"));
        }
        self.append(
            Event::SessionResumed(SessionResumption {
                session_id: record.session_id.clone(),
                old_token_hash,
                new_token_hash: new_token_hash.to_owned(),
                resumed_at_unix_ms: now_ms,
            }),
            now_ms,
        )
        .map_err(|_| SessionResumeError::Unavailable)?;
        Ok(SessionResumeIdentity {
            tenant_id: record.tenant_id,
            host_id: record.host_id,
            environment: record.environment,
            agent_id: record.agent_id,
            capabilities: record.capabilities,
            expires_at_unix_ms: record.expires_at_unix_ms,
        })
    }
}

fn replay(file: &File) -> Result<(State, u64, Option<u64>, String), ControlError> {
    let mut reader = BufReader::new(file.try_clone()?);
    let mut state = State::default();
    let mut next_seq = 0u64;
    let mut offset = 0u64;
    let mut valid_len = 0u64;
    let mut line_number = 0usize;
    let mut buffer = Vec::new();
    let mut chain_head = GENESIS_CHAIN_HASH.to_owned();

    loop {
        match read_bounded_line(&mut reader, &mut buffer)? {
            LineRead::Eof => break,
            LineRead::Line { complete } => {
                line_number += 1;
                let length = buffer.len() as u64;
                if !complete {
                    // A trailing partial record is a torn append. Discard it.
                    return Ok((state, next_seq, Some(valid_len), chain_head));
                }
                offset += length;
                let content = &buffer[..buffer.len().saturating_sub(1)];
                if content.is_empty() {
                    return Err(ControlError::Corrupt(format!(
                        "line {line_number} is empty"
                    )));
                }
                let entry: LogEntry = serde_json::from_slice(content).map_err(|error| {
                    ControlError::Corrupt(format!("line {line_number}: {error}"))
                })?;
                if entry.schema_version != CONTROL_SCHEMA_VERSION {
                    return Err(ControlError::SchemaUnsupported(entry.schema_version));
                }
                if entry.seq != next_seq {
                    return Err(ControlError::Corrupt(format!(
                        "line {line_number}: expected seq {next_seq}, found {}",
                        entry.seq
                    )));
                }
                validate_timestamp(entry.recorded_at_unix_ms)?;
                let expected = chain_hash(
                    entry.schema_version,
                    entry.seq,
                    entry.recorded_at_unix_ms,
                    &chain_head,
                    &entry.event,
                )?;
                match &entry.chain_hash {
                    Some(recorded) if recorded != &expected => {
                        return Err(ControlError::Corrupt(format!(
                            "line {line_number}: hash chain mismatch"
                        )));
                    }
                    // Legacy records are accepted, but the chain continues from
                    // their content so any later record pins them.
                    Some(_) | None => chain_head = expected,
                }
                state.validate_event(&entry.event).map_err(|error| {
                    ControlError::Corrupt(format!(
                        "line {line_number}: {} ({})",
                        error,
                        error.code()
                    ))
                })?;
                state.apply_event(&entry.event)?;
                next_seq += 1;
                valid_len = offset;
            }
        }
    }
    Ok((state, next_seq, None, chain_head))
}

enum LineRead {
    Eof,
    Line { complete: bool },
}

fn read_bounded_line(
    reader: &mut impl BufRead,
    buffer: &mut Vec<u8>,
) -> Result<LineRead, ControlError> {
    buffer.clear();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if buffer.is_empty() {
                return Ok(LineRead::Eof);
            }
            return Ok(LineRead::Line { complete: false });
        }
        if let Some(position) = available.iter().position(|byte| *byte == b'\n') {
            let take = position + 1;
            if buffer.len() + take > MAX_LINE_BYTES + 1 {
                return Err(ControlError::RecordTooLarge(buffer.len() + take));
            }
            buffer.extend_from_slice(&available[..take]);
            reader.consume(take);
            return Ok(LineRead::Line { complete: true });
        }
        if buffer.len() + available.len() > MAX_LINE_BYTES + 1 {
            return Err(ControlError::RecordTooLarge(buffer.len() + available.len()));
        }
        buffer.extend_from_slice(available);
        let take = available.len();
        reader.consume(take);
    }
}

fn lock_exclusive(file: &File, path: &Path) -> Result<(), ControlError> {
    use std::os::unix::io::AsRawFd;

    // SAFETY: `flock` only inspects the valid descriptor and retains no pointer.
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::WouldBlock {
        Err(ControlError::LockedAt(path.to_path_buf()))
    } else {
        Err(ControlError::Io(error))
    }
}

#[cfg(not(unix))]
fn lock_exclusive(_file: &File, _path: &Path) -> Result<(), ControlError> {
    Ok(())
}

fn sync_parent(path: &Path) -> Result<(), ControlError> {
    #[cfg(unix)]
    {
        let Some(parent) = path.parent() else {
            return Ok(());
        };
        if parent.as_os_str().is_empty() {
            return Ok(());
        }
        let directory = File::open(parent)?;
        directory.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use agent_authorization::{
        Approval, Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet,
    };
    use agent_enrollment::generate_session_token;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    pub(super) struct TempDir {
        pub(super) path: PathBuf,
    }

    impl TempDir {
        pub(super) fn new() -> Self {
            let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "agent-control-test-{}-{}-{}",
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

    pub(super) const NOW: u64 = 1_000_000;
    const PARAM_HASH: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

    fn public_key() -> String {
        "a".repeat(64)
    }

    fn capabilities(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    fn binding(
        tenant: &str,
        host: &str,
        environment: &str,
        agent: &str,
        caps: &[&str],
    ) -> EnrollmentBinding {
        EnrollmentBinding::new(tenant, host, environment, agent, capabilities(caps))
            .expect("binding")
    }

    pub(super) fn seed(store: &mut ControlStore) {
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", public_key(), NOW + 1)
            .expect("agent");
    }

    fn issue(store: &mut ControlStore) -> IssuedEnrollment {
        store
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                NOW,
            )
            .expect("issue")
    }

    pub(super) fn create_job(store: &mut ControlStore, tenant: &str, job_id: &str) -> ControlJob {
        store
            .create_job(
                tenant,
                "host-1",
                "agent-1",
                job_id,
                "host.uptime.inspect",
                1,
                PARAM_HASH,
                NOW + 10,
            )
            .expect("job")
    }

    fn authorization_material(
        store: &ControlStore,
        tenant: &str,
        job_id: &str,
        now_ms: u64,
    ) -> (ExecutionGrant, Option<Approval>) {
        let job = store.job(tenant, job_id).expect("job").clone();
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
        .expect("authorization request");
        let policy = PolicySet::new(
            1,
            vec![
                PolicyRule::new(
                    tenant,
                    "prod",
                    job.operation_id.clone(),
                    job.operation_version,
                    PolicyEffect::Allow,
                )
                .expect("rule"),
            ],
        )
        .expect("policy");
        let issuer = GrantIssuer::from_seed("key-1", [9u8; 32]).expect("issuer");
        let authorizer = Authorizer::new(policy, issuer);
        let grant = authorizer
            .authorize(&request, None, now_ms, 60_000)
            .expect("grant");
        (grant, None)
    }

    fn authorize(store: &mut ControlStore, tenant: &str, job_id: &str, now_ms: u64) {
        let (grant, approval) = authorization_material(store, tenant, job_id, now_ms);
        store
            .authorize_job(grant, approval, now_ms)
            .expect("authorize job");
    }

    #[test]
    fn hosts_and_agents_survive_reopen() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            assert_eq!(store.host_count(), 1);
            assert_eq!(store.agent_count(), 1);
        }

        let store = ControlStore::open(&path).expect("reopen");
        let host = store.host("tenant-a", "host-1").expect("host");
        assert_eq!(host.environment, "prod");
        let agent = store.agent("tenant-a", "agent-1").expect("agent");
        assert_eq!(agent.host_id, "host-1");
        assert_eq!(agent.public_key_hex, public_key());
        assert_eq!(store.last_sequence(), 2);
    }

    #[test]
    fn registration_is_idempotent_and_conflicts_fail() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");

        let first = store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        let second = store
            .register_host("tenant-a", "host-1", "prod", NOW + 500)
            .expect("idempotent host");
        assert_eq!(first, second);
        assert_eq!(first.registered_at_unix_ms, NOW);

        let conflict = store
            .register_host("tenant-a", "host-1", "staging", NOW + 600)
            .expect_err("conflicting environment");
        assert!(matches!(conflict, ControlError::HostConflict(_)));

        let agent = store
            .register_agent("tenant-a", "host-1", "agent-1", public_key(), NOW + 700)
            .expect("agent");
        let same = store
            .register_agent("tenant-a", "host-1", "agent-1", public_key(), NOW + 800)
            .expect("idempotent agent");
        assert_eq!(agent, same);

        let conflict = store
            .register_agent("tenant-a", "host-1", "agent-1", "b".repeat(64), NOW + 900)
            .expect_err("conflicting key");
        assert!(matches!(conflict, ControlError::AgentConflict(_)));

        let missing = store
            .register_agent("tenant-a", "host-9", "agent-9", public_key(), NOW + 1_000)
            .expect_err("unknown host");
        assert!(matches!(
            missing,
            ControlError::NotFound { kind: "host", .. }
        ));
    }

    #[test]
    fn enrollment_is_hashed_single_use_and_durable() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let secret;
        let token_hash;
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            let issued = issue(&mut store);
            secret = issued.expose_secret().to_owned();
            token_hash = issued.token_hash().to_owned();
            assert_eq!(issued.record().agent_id, "agent-1");
            assert!(!issued.record().is_consumed());
        }

        let raw = std::fs::read_to_string(&path).expect("read log");
        assert!(raw.contains(&token_hash));
        assert!(!raw.contains(&secret));
        assert!(!raw.contains("enr_"));

        let mut store = ControlStore::open(&path).expect("reopen");
        let identity = store
            .consume_enrollment(
                &secret,
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-1",
                    &["host.uptime.inspect"],
                ),
                "ses_1",
                NOW + 1,
            )
            .expect("consume");
        assert_eq!(identity.tenant_id, "tenant-a");
        assert_eq!(
            identity.capabilities,
            capabilities(&["host.uptime.inspect"])
        );

        let second = store
            .consume_enrollment(
                &secret,
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-1",
                    &["host.uptime.inspect"],
                ),
                "ses_2",
                NOW + 2,
            )
            .expect_err("single use");
        assert!(matches!(second, ControlError::EnrollmentConsumed));
        drop(store);

        let mut store = ControlStore::open(&path).expect("reopen consumed");
        let record = store.enrollment_by_hash(&token_hash).expect("record");
        assert_eq!(record.consumed_by_session_id.as_deref(), Some("ses_1"));
        let third = store
            .consume_enrollment(
                &secret,
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-1",
                    &["host.uptime.inspect"],
                ),
                "ses_3",
                NOW + 3,
            )
            .expect_err("durable single use");
        assert!(matches!(third, ControlError::EnrollmentConsumed));
    }

    #[test]
    fn binding_or_capability_mismatch_does_not_consume_the_token() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        let issued = issue(&mut store);
        let secret = issued.expose_secret();

        let wrong_host = store
            .consume_enrollment(
                secret,
                &binding(
                    "tenant-a",
                    "host-2",
                    "prod",
                    "agent-1",
                    &["host.uptime.inspect"],
                ),
                "ses_1",
                NOW + 1,
            )
            .expect_err("wrong host");
        assert!(matches!(
            wrong_host,
            ControlError::EnrollmentBindingMismatch
        ));

        let wrong_agent = store
            .consume_enrollment(
                secret,
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-2",
                    &["host.uptime.inspect"],
                ),
                "ses_1",
                NOW + 2,
            )
            .expect_err("wrong agent");
        assert!(matches!(
            wrong_agent,
            ControlError::EnrollmentBindingMismatch
        ));

        let wrong_capability = store
            .consume_enrollment(
                secret,
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-1",
                    &["host.memory.inspect"],
                ),
                "ses_1",
                NOW + 3,
            )
            .expect_err("wrong capability");
        assert!(matches!(
            wrong_capability,
            ControlError::EnrollmentCapabilityNotGranted(_)
        ));

        let unknown = store
            .consume_enrollment(
                &format!("{TOKEN_PREFIX}{}", "0".repeat(64)),
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-1",
                    &["host.uptime.inspect"],
                ),
                "ses_1",
                NOW + 4,
            )
            .expect_err("unknown token");
        assert!(matches!(unknown, ControlError::EnrollmentUnknown));

        store
            .consume_enrollment(
                secret,
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-1",
                    &["host.uptime.inspect"],
                ),
                "ses_ok",
                NOW + 5,
            )
            .expect("legitimate retry succeeds");
    }

    #[test]
    fn expired_enrollment_is_rejected() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        let issued = issue(&mut store);
        let error = store
            .consume_enrollment(
                issued.expose_secret(),
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-1",
                    &["host.uptime.inspect"],
                ),
                "ses_1",
                NOW + MIN_TTL_MS,
            )
            .expect_err("expired");
        assert!(matches!(error, ControlError::EnrollmentExpired));
    }

    #[test]
    fn enrollment_requires_a_registered_agent_and_known_capabilities() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);

        let missing = store
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "agent-9",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS,
                NOW,
            )
            .expect_err("unknown agent");
        assert!(matches!(
            missing,
            ControlError::NotFound { kind: "agent", .. }
        ));

        let unknown_operation = store
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "agent-1",
                capabilities(&["shell.exec"]),
                MIN_TTL_MS,
                NOW,
            )
            .expect_err("unknown capability");
        assert!(matches!(
            unknown_operation,
            ControlError::InvalidOperation(_)
        ));

        let empty = store
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "agent-1",
                BTreeSet::new(),
                MIN_TTL_MS,
                NOW,
            )
            .expect_err("empty capabilities");
        assert!(matches!(empty, ControlError::InvalidField("capabilities")));

        let ttl = store
            .issue_enrollment(
                "tenant-a",
                "host-1",
                "agent-1",
                capabilities(&["host.uptime.inspect"]),
                MIN_TTL_MS - 1,
                NOW,
            )
            .expect_err("ttl too small");
        assert!(matches!(ttl, ControlError::InvalidField("ttl_ms")));
    }

    #[test]
    fn job_is_persisted_before_dispatch_and_survives_reopen() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            let job = create_job(&mut store, "tenant-a", "job-1");
            assert_eq!(job.state, ControlJobState::Created);
            assert_eq!(store.pending_jobs("tenant-a").len(), 1);
        }

        let mut store = ControlStore::open(&path).expect("reopen");
        let pending = store.pending_jobs("tenant-a");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].job_id, "job-1");

        authorize(&mut store, "tenant-a", "job-1", NOW + 20);

        let dispatched = store
            .mark_dispatched("tenant-a", "job-1", "ses_1", NOW + 20)
            .expect("dispatch");
        assert_eq!(dispatched.state, ControlJobState::Dispatched);
        assert_eq!(dispatched.session_id.as_deref(), Some("ses_1"));
        assert!(store.pending_jobs("tenant-a").is_empty());
        drop(store);

        let store = ControlStore::open(&path).expect("reopen dispatched");
        let job = store.job("tenant-a", "job-1").expect("job");
        assert_eq!(job.state, ControlJobState::Dispatched);
        assert_eq!(job.dispatched_at_unix_ms, Some(NOW + 20));
        assert_eq!(store.pending_jobs("tenant-a").len(), 0);
    }

    #[test]
    fn job_creation_validates_intent_and_is_idempotent() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        let first = create_job(&mut store, "tenant-a", "job-1");
        let second = create_job(&mut store, "tenant-a", "job-1");
        assert_eq!(first, second);

        let conflict = store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-1",
                "host.uptime.inspect",
                1,
                &"b".repeat(64),
                NOW + 30,
            )
            .expect_err("conflicting intent");
        assert!(matches!(conflict, ControlError::JobConflict(_)));

        let unknown_operation = store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-2",
                "shell.exec",
                1,
                PARAM_HASH,
                NOW + 30,
            )
            .expect_err("unknown operation");
        assert!(matches!(
            unknown_operation,
            ControlError::InvalidOperation(_)
        ));

        let version = store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-2",
                "host.uptime.inspect",
                2,
                PARAM_HASH,
                NOW + 30,
            )
            .expect_err("bad version");
        assert!(matches!(
            version,
            ControlError::InvalidOperationVersion { .. }
        ));

        let hash = store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "job-2",
                "host.uptime.inspect",
                1,
                "not-a-hash",
                NOW + 30,
            )
            .expect_err("bad hash");
        assert!(matches!(hash, ControlError::InvalidParameterHash));
    }

    #[test]
    fn result_mapping_is_explicit_and_terminal() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "tenant-a", "job-ok");
        create_job(&mut store, "tenant-a", "job-timeout");
        create_job(&mut store, "tenant-a", "job-denied");

        let early = store
            .record_result("tenant-a", "job-ok", ResultStatus::Ok, None, NOW + 20)
            .expect_err("result before dispatch");
        assert!(matches!(early, ControlError::InvalidTransition { .. }));

        authorize(&mut store, "tenant-a", "job-ok", NOW + 20);
        authorize(&mut store, "tenant-a", "job-timeout", NOW + 20);
        authorize(&mut store, "tenant-a", "job-denied", NOW + 20);
        store
            .mark_dispatched("tenant-a", "job-ok", "ses_1", NOW + 20)
            .expect("dispatch");
        store
            .mark_dispatched("tenant-a", "job-timeout", "ses_1", NOW + 20)
            .expect("dispatch");
        store
            .mark_dispatched("tenant-a", "job-denied", "ses_1", NOW + 20)
            .expect("dispatch");

        let ok = store
            .record_result("tenant-a", "job-ok", ResultStatus::Ok, None, NOW + 30)
            .expect("ok");
        assert_eq!(ok.state, ControlJobState::Verifying);
        assert!(ok.error_code.is_none());
        let duplicate = store
            .record_result("tenant-a", "job-ok", ResultStatus::Ok, None, NOW + 31)
            .expect("idempotent result");
        assert_eq!(duplicate.state, ControlJobState::Verifying);

        let verified = store
            .record_verification(
                "tenant-a",
                "job-ok",
                ControlJobState::Succeeded,
                "verification:job-ok",
                None,
                NOW + 32,
            )
            .expect("verification");
        assert_eq!(verified.state, ControlJobState::Succeeded);
        assert_eq!(store.verifications("tenant-a", "job-ok").len(), 1);

        let conflicting = store
            .record_result(
                "tenant-a",
                "job-ok",
                ResultStatus::Failed,
                Some("probe_failed"),
                NOW + 33,
            )
            .expect_err("conflicting terminal state");
        assert!(matches!(
            conflicting,
            ControlError::InvalidTransition { .. }
        ));

        let missing_code = store
            .record_result(
                "tenant-a",
                "job-timeout",
                ResultStatus::Failed,
                None,
                NOW + 33,
            )
            .expect_err("failed requires a code");
        assert!(matches!(
            missing_code,
            ControlError::InvalidField("error_code")
        ));

        let timeout = store
            .record_result(
                "tenant-a",
                "job-timeout",
                ResultStatus::Timeout,
                None,
                NOW + 34,
            )
            .expect("timeout");
        assert_eq!(timeout.state, ControlJobState::UnknownOutcome);
        assert_eq!(timeout.error_code.as_deref(), Some("timeout"));

        let denied = store
            .record_result(
                "tenant-a",
                "job-denied",
                ResultStatus::Denied,
                None,
                NOW + 35,
            )
            .expect("denied");
        assert_eq!(denied.state, ControlJobState::Failed);
        assert_eq!(denied.error_code.as_deref(), Some("policy_denied"));

        let unspecified = store
            .record_result(
                "tenant-a",
                "job-denied",
                ResultStatus::Unspecified,
                None,
                NOW + 36,
            )
            .expect_err("unspecified status");
        assert!(matches!(unspecified, ControlError::InvalidField("status")));
    }

    #[test]
    fn cancel_is_allowed_before_dispatch_and_rejected_after_terminal() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "tenant-a", "job-1");
        create_job(&mut store, "tenant-a", "job-2");
        create_job(&mut store, "tenant-a", "job-3");

        let cancelled = store
            .cancel_job("tenant-a", "job-1", Some("operator_cancelled"), NOW + 20)
            .expect("cancel created");
        assert_eq!(cancelled.state, ControlJobState::Cancelled);

        authorize(&mut store, "tenant-a", "job-2", NOW + 20);
        authorize(&mut store, "tenant-a", "job-3", NOW + 20);
        store
            .mark_dispatched("tenant-a", "job-2", "ses_1", NOW + 20)
            .expect("dispatch");
        store
            .record_result("tenant-a", "job-2", ResultStatus::Ok, None, NOW + 21)
            .expect("reported");
        store
            .record_verification(
                "tenant-a",
                "job-2",
                ControlJobState::Succeeded,
                "verification:job-2",
                None,
                NOW + 22,
            )
            .expect("verified success");
        let late = store
            .cancel_job("tenant-a", "job-2", None, NOW + 23)
            .expect_err("terminal job");
        assert!(matches!(late, ControlError::InvalidTransition { .. }));

        store
            .mark_dispatched("tenant-a", "job-3", "ses_1", NOW + 20)
            .expect("dispatch");
        let cancelled = store
            .cancel_job("tenant-a", "job-3", None, NOW + 22)
            .expect("cancel dispatched");
        assert_eq!(cancelled.state, ControlJobState::Cancelled);
    }

    #[test]
    fn pending_jobs_are_ordered_and_tenant_scoped() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host a");
        store
            .register_agent("tenant-a", "host-1", "agent-1", public_key(), NOW + 1)
            .expect("agent a");
        store
            .register_host("tenant-b", "host-1", "prod", NOW)
            .expect("host b");
        store
            .register_agent("tenant-b", "host-1", "agent-1", public_key(), NOW + 1)
            .expect("agent b");

        store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "later",
                "host.uptime.inspect",
                1,
                PARAM_HASH,
                NOW + 100,
            )
            .expect("later");
        store
            .create_job(
                "tenant-a",
                "host-1",
                "agent-1",
                "earlier",
                "host.uptime.inspect",
                1,
                PARAM_HASH,
                NOW + 50,
            )
            .expect("earlier");
        create_job(&mut store, "tenant-b", "other");

        let pending = store.pending_jobs("tenant-a");
        assert_eq!(
            pending
                .iter()
                .map(|job| job.job_id.as_str())
                .collect::<Vec<_>>(),
            vec!["earlier", "later"]
        );
        assert_eq!(store.pending_jobs("tenant-b").len(), 1);
        assert_eq!(store.pending_jobs("tenant-c").len(), 0);
        assert_eq!(store.job("tenant-b", "earlier"), None);
    }

    #[test]
    fn torn_tail_is_truncated_and_corrupt_line_fails_closed() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            store
                .register_host("tenant-a", "host-1", "prod", NOW)
                .expect("host");
        }

        let mut file = OpenOptions::new().append(true).open(&path).expect("append");
        file.write_all(b"{\"schema_version\":1").expect("torn");
        file.sync_all().expect("sync");
        drop(file);

        {
            let mut store = ControlStore::open(&path).expect("reopen torn");
            assert_eq!(store.last_sequence(), 1);
            store
                .register_agent("tenant-a", "host-1", "agent-1", public_key(), NOW + 1)
                .expect("append after truncate");
        }
        let raw = std::fs::read_to_string(&path).expect("read");
        assert!(raw.ends_with('\n'));
        assert!(!raw.contains("{\"schema_version\":1\"schema_version\""));

        let corrupt_path = dir.path.join("corrupt.jsonl");
        std::fs::write(
            &corrupt_path,
            "{\"schema_version\":1,\"seq\":0,\"recorded_at_unix_ms\":1,\"event\":{\"type\":\"host_registered\",\"data\":{}}}\n",
        )
        .expect("write corrupt");
        let error = ControlStore::open(&corrupt_path).expect_err("corrupt line");
        assert!(matches!(error, ControlError::Corrupt(_)));
    }

    #[test]
    fn unsupported_schema_version_fails_closed() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            store
                .register_host("tenant-a", "host-1", "prod", NOW)
                .expect("host");
        }
        let raw = std::fs::read_to_string(&path).expect("read");
        let upgraded = raw.replace("\"schema_version\":1", "\"schema_version\":2");
        assert_ne!(raw, upgraded);
        std::fs::write(&path, upgraded).expect("write");
        let error = ControlStore::open(&path).expect_err("schema");
        assert!(matches!(error, ControlError::SchemaUnsupported(2)));
    }

    #[test]
    fn duplicate_event_replay_is_idempotent_but_conflicts_fail() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            store
                .register_host("tenant-a", "host-1", "prod", NOW)
                .expect("host");
        }

        let raw = std::fs::read_to_string(&path).expect("read");
        let mut entry: serde_json::Value =
            serde_json::from_str(raw.trim_end()).expect("parse line");
        entry["seq"] = serde_json::json!(1);
        // Written as a pre-chain legacy record so replay tests event
        // idempotency rather than rejecting the edited hash.
        entry.as_object_mut().expect("object").remove("chain_hash");
        let mut duplicate = serde_json::to_string(&entry).expect("serialize");
        duplicate.push('\n');
        std::fs::write(&path, format!("{raw}{duplicate}")).expect("write duplicate");

        let store = ControlStore::open(&path).expect("idempotent replay");
        assert_eq!(store.host_count(), 1);
        assert_eq!(store.last_sequence(), 2);
        drop(store);

        entry["event"]["data"]["environment"] = serde_json::json!("staging");
        let mut conflicting = serde_json::to_string(&entry).expect("serialize");
        conflicting.push('\n');
        std::fs::write(&path, format!("{raw}{conflicting}")).expect("write conflict");
        let error = ControlStore::open(&path).expect_err("conflicting replay");
        assert!(matches!(error, ControlError::Corrupt(_)));
    }

    #[test]
    fn exclusive_lock_rejects_a_second_open() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let _store = ControlStore::open(&path).expect("open");
        let error = ControlStore::open(&path).expect_err("second open");
        assert!(matches!(error, ControlError::LockedAt(_)));
    }

    #[test]
    fn host_and_agent_ids_are_tenant_scoped() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host a");
        store
            .register_host("tenant-b", "host-1", "prod", NOW)
            .expect("host b");
        store
            .register_agent("tenant-a", "host-1", "agent-1", public_key(), NOW + 1)
            .expect("agent a");
        store
            .register_agent("tenant-b", "host-1", "agent-1", public_key(), NOW + 1)
            .expect("agent b");

        assert_eq!(store.host_count(), 2);
        assert_eq!(store.agent_count(), 2);
        assert_eq!(
            store.host("tenant-a", "host-1").expect("a").tenant_id,
            "tenant-a"
        );
        assert_eq!(
            store.host("tenant-b", "host-1").expect("b").tenant_id,
            "tenant-b"
        );
        assert_eq!(store.host("tenant-c", "host-1"), None);
    }

    #[test]
    fn dispatch_requires_a_persisted_authorization() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "tenant-a", "job-1");

        let error = store
            .mark_dispatched("tenant-a", "job-1", "ses_1", NOW + 20)
            .expect_err("no authorization");
        assert!(matches!(error, ControlError::NotAuthorized(_)));
        assert_eq!(
            store.job("tenant-a", "job-1").expect("job").state,
            ControlJobState::Created
        );
    }

    #[test]
    fn authorization_is_durable_idempotent_and_conflict_checked() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            create_job(&mut store, "tenant-a", "job-1");
            let (grant, approval) = authorization_material(&store, "tenant-a", "job-1", NOW + 20);
            let first = store
                .authorize_job(grant.clone(), approval.clone(), NOW + 20)
                .expect("authorize");
            let second = store
                .authorize_job(grant.clone(), approval, NOW + 21)
                .expect("idempotent authorize");
            assert_eq!(first, second);
            assert_eq!(store.authorization_count(), 1);

            let (other, _) = authorization_material(&store, "tenant-a", "job-1", NOW + 22);
            let error = store
                .authorize_job(other, None, NOW + 22)
                .expect_err("conflicting grant");
            assert!(matches!(error, ControlError::JobConflict(_)));
        }

        let mut store = ControlStore::open(&path).expect("reopen");
        assert_eq!(store.authorization_count(), 1);
        store
            .mark_dispatched("tenant-a", "job-1", "ses_1", NOW + 30)
            .expect("dispatch after reopen");
        assert_eq!(
            store.job("tenant-a", "job-1").expect("job").state,
            ControlJobState::Dispatched
        );
    }

    #[test]
    fn authorization_must_match_the_job_intent() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "tenant-a", "job-1");
        let (mut grant, _) = authorization_material(&store, "tenant-a", "job-1", NOW + 20);
        grant.binding.job_id = "job-2".to_owned();
        // The signed scope is validated before any job lookup, so a widened or
        // mismatched binding fails closed at the authorization boundary.
        let error = store
            .authorize_job(grant, None, NOW + 20)
            .expect_err("wrong job");
        assert!(matches!(error, ControlError::InvalidField(_)));
    }

    fn consume(store: &mut ControlStore, secret: &str, session_id: &str) -> EnrollmentIdentity {
        store
            .consume_enrollment(
                secret,
                &binding(
                    "tenant-a",
                    "host-1",
                    "prod",
                    "agent-1",
                    &["host.uptime.inspect"],
                ),
                session_id,
                NOW + 2,
            )
            .expect("consume")
    }

    fn session_register(
        store: &mut ControlStore,
        identity: &EnrollmentIdentity,
        session_id: &str,
        token: &str,
        now_ms: u64,
    ) -> SessionRecord {
        store
            .register_session(
                identity,
                session_id,
                &hash_session_token(token),
                NOW + 300_000,
                now_ms,
            )
            .expect("session")
    }

    #[test]
    fn session_registration_requires_consumption_and_survives_reopen() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let secret;
        let token = generate_session_token().expect("token");
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            let issued = issue(&mut store);
            secret = issued.expose_secret().to_owned();
            let identity = consume(&mut store, &secret, "ses_1");
            let record = session_register(&mut store, &identity, "ses_1", &token, NOW + 3);
            assert_eq!(record.agent_id, "agent-1");
            assert_eq!(store.session_count(), 1);
        }

        let raw = std::fs::read_to_string(&path).expect("read log");
        assert!(raw.contains(&hash_session_token(&token)));
        assert!(!raw.contains(&token));
        assert!(!raw.contains("sres_"));

        let mut store = ControlStore::open(&path).expect("reopen");
        let record = store.session("ses_1").expect("session");
        assert_eq!(record.resume_token_hash, hash_session_token(&token));
        assert!(!record.is_revoked());

        let new_token = generate_session_token().expect("new token");
        let identity = SessionResumer::resume(
            &mut store,
            &token,
            "ses_1",
            &hash_session_token(&new_token),
            &binding(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                &["host.uptime.inspect"],
            ),
            NOW + 4,
        )
        .expect("resume");
        assert_eq!(identity.expires_at_unix_ms, NOW + 300_000);
        assert_eq!(
            store.session("ses_1").expect("session").resume_token_hash,
            hash_session_token(&new_token)
        );

        let replay = SessionResumer::resume(
            &mut store,
            &token,
            "ses_1",
            &hash_session_token(&generate_session_token().expect("third")),
            &binding(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                &["host.uptime.inspect"],
            ),
            NOW + 5,
        )
        .expect_err("old token rotated");
        assert!(matches!(replay, SessionResumeError::UnknownToken));

        let resumed = SessionResumer::resume(
            &mut store,
            &new_token,
            "ses_1",
            &hash_session_token(&generate_session_token().expect("fourth")),
            &binding(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                &["host.uptime.inspect"],
            ),
            NOW + 6,
        )
        .expect("rotated token works");
        assert_eq!(resumed.agent_id, "agent-1".to_owned());
    }

    #[test]
    fn session_registration_without_consumption_fails() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        let identity = EnrollmentIdentity {
            tenant_id: "tenant-a".to_owned(),
            host_id: "host-1".to_owned(),
            environment: "prod".to_owned(),
            agent_id: "agent-1".to_owned(),
            capabilities: capabilities(&["host.uptime.inspect"]),
        };
        let error = store
            .register_session(
                &identity,
                "ses_1",
                &hash_session_token(&generate_session_token().expect("token")),
                NOW + 300_000,
                NOW + 2,
            )
            .expect_err("no consumption");
        assert!(matches!(
            error,
            ControlError::NotFound {
                kind: "enrollment session",
                ..
            }
        ));
        assert_eq!(store.session_count(), 0);
    }

    #[test]
    fn revoked_and_expired_sessions_cannot_resume() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        let issued = issue(&mut store);
        let secret = issued.expose_secret().to_owned();
        let identity = consume(&mut store, &secret, "ses_1");
        let token = generate_session_token().expect("token");
        session_register(&mut store, &identity, "ses_1", &token, NOW + 3);

        let revoked = store
            .revoke_session("tenant-a", "ses_1", "operator_request", NOW + 4)
            .expect("revoke");
        assert!(revoked.is_revoked());
        let error = SessionResumer::resume(
            &mut store,
            &token,
            "ses_1",
            &hash_session_token(&generate_session_token().expect("new")),
            &binding(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                &["host.uptime.inspect"],
            ),
            NOW + 5,
        )
        .expect_err("revoked");
        assert!(matches!(error, SessionResumeError::Revoked));

        let issued = issue(&mut store);
        let secret = issued.expose_secret().to_owned();
        let identity = consume(&mut store, &secret, "ses_2");
        let token = generate_session_token().expect("token 2");
        session_register(&mut store, &identity, "ses_2", &token, NOW + 6);
        let error = SessionResumer::resume(
            &mut store,
            &token,
            "ses_2",
            &hash_session_token(&generate_session_token().expect("new 2")),
            &binding(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                &["host.uptime.inspect"],
            ),
            NOW + 300_000,
        )
        .expect_err("expired");
        assert!(matches!(error, SessionResumeError::Expired));
    }

    #[test]
    fn session_resume_rejects_a_different_binding_and_wrong_session_id() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        let issued = issue(&mut store);
        let secret = issued.expose_secret().to_owned();
        let identity = consume(&mut store, &secret, "ses_1");
        let token = generate_session_token().expect("token");
        session_register(&mut store, &identity, "ses_1", &token, NOW + 3);

        let error = SessionResumer::resume(
            &mut store,
            &token,
            "ses_1",
            &hash_session_token(&generate_session_token().expect("new")),
            &binding(
                "tenant-a",
                "host-1",
                "prod",
                "agent-2",
                &["host.uptime.inspect"],
            ),
            NOW + 4,
        )
        .expect_err("binding");
        assert!(matches!(error, SessionResumeError::BindingMismatch));

        let error = SessionResumer::resume(
            &mut store,
            &token,
            "ses_2",
            &hash_session_token(&generate_session_token().expect("new")),
            &binding(
                "tenant-a",
                "host-1",
                "prod",
                "agent-1",
                &["host.uptime.inspect"],
            ),
            NOW + 4,
        )
        .expect_err("wrong session");
        assert!(matches!(error, SessionResumeError::UnknownToken));
    }

    fn dispatched_job(store: &mut ControlStore, job_id: &str) {
        create_job(store, "tenant-a", job_id);
        authorize(store, "tenant-a", job_id, NOW + 20);
        store
            .mark_dispatched("tenant-a", job_id, "ses_1", NOW + 20)
            .expect("dispatch");
    }

    #[test]
    fn a_confirmation_keeps_the_job_dispatched_and_survives_reopen() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            dispatched_job(&mut store, "job-1");
            let job = store
                .reconcile_job(
                    "tenant-a",
                    "job-1",
                    ReconciliationResolution::ConfirmedDelivered,
                    Some("operator_confirmed"),
                    NOW + 30,
                )
                .expect("reconcile");
            assert_eq!(job.state, ControlJobState::Dispatched);
            let again = store
                .reconcile_job(
                    "tenant-a",
                    "job-1",
                    ReconciliationResolution::ConfirmedDelivered,
                    Some("operator_confirmed"),
                    NOW + 31,
                )
                .expect("idempotent");
            assert_eq!(again, job);
            assert_eq!(store.reconciliations("tenant-a", "job-1").len(), 1);
        }
        let store = ControlStore::open(&path).expect("reopen");
        assert_eq!(store.reconciliations("tenant-a", "job-1").len(), 1);
        assert_eq!(
            store.job("tenant-a", "job-1").expect("job").state,
            ControlJobState::Dispatched
        );
    }

    #[test]
    fn an_uncertain_send_can_only_be_resolved_to_a_terminal_state() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        dispatched_job(&mut store, "job-1");

        let job = store
            .reconcile_job(
                "tenant-a",
                "job-1",
                ReconciliationResolution::UnknownOutcome,
                Some("delivery_unconfirmed"),
                NOW + 30,
            )
            .expect("unknown outcome");
        assert_eq!(job.state, ControlJobState::UnknownOutcome);
        assert_eq!(job.error_code.as_deref(), Some("delivery_unconfirmed"));

        // No requeue path: a terminal job cannot be dispatched again.
        let error = store
            .mark_dispatched("tenant-a", "job-1", "ses_2", NOW + 31)
            .expect_err("no retry");
        assert!(matches!(error, ControlError::InvalidTransition { .. }));
        let error = store
            .reconcile_job(
                "tenant-a",
                "job-1",
                ReconciliationResolution::Cancelled,
                None,
                NOW + 32,
            )
            .expect_err("conflicting resolution");
        assert!(matches!(error, ControlError::InvalidTransition { .. }));
    }

    #[test]
    fn cancellation_and_input_validation_are_explicit() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        dispatched_job(&mut store, "job-1");

        let error = store
            .reconcile_job(
                "tenant-a",
                "job-1",
                ReconciliationResolution::UnknownOutcome,
                Some("BAD CODE"),
                NOW + 30,
            )
            .expect_err("bad reason");
        assert!(matches!(error, ControlError::InvalidField("reason_code")));
        let error = store
            .reconcile_job(
                "tenant-a",
                "job-missing",
                ReconciliationResolution::Cancelled,
                None,
                NOW + 30,
            )
            .expect_err("unknown job");
        assert!(matches!(error, ControlError::NotFound { .. }));

        let job = store
            .reconcile_job(
                "tenant-a",
                "job-1",
                ReconciliationResolution::Cancelled,
                None,
                NOW + 30,
            )
            .expect("cancel");
        assert_eq!(job.state, ControlJobState::Cancelled);
    }

    #[test]
    fn a_created_job_cannot_be_confirmed_as_delivered() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        create_job(&mut store, "tenant-a", "job-1");
        let error = store
            .reconcile_job(
                "tenant-a",
                "job-1",
                ReconciliationResolution::ConfirmedDelivered,
                None,
                NOW + 30,
            )
            .expect_err("never dispatched");
        assert!(matches!(error, ControlError::InvalidTransition { .. }));
    }

    fn managed_service(service_id: &str, instance_id: &str, pid: u32) -> ManagedService {
        ManagedService {
            tenant_id: "tenant-a".to_owned(),
            host_id: "host-1".to_owned(),
            agent_id: "agent-1".to_owned(),
            service_id: service_id.to_owned(),
            observed_at_unix_ms: NOW + 50,
            truncated: false,
            instances: vec![ManagedServiceInstance {
                instance_id: instance_id.to_owned(),
                pid,
                name: "worker".to_owned(),
                executable: "/usr/bin/worker".to_owned(),
                cgroup: "/system.slice/worker.service".to_owned(),
                uid: 1_000,
                state: "sleeping".to_owned(),
                threads: 4,
                rss_kib: 1_024,
                fd_count: 3,
                uptime_ms: 5_000,
                cpu_percent: Some(1.5),
                vsz_kib: 8_192,
                io_read_bytes: 0,
                io_write_bytes: 0,
                listening_ports: vec![8080],
                pressure: None,
                container_id: String::new(),
            }],
        }
    }

    #[test]
    fn service_inventory_is_tenant_scoped_and_replaced() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            store
                .record_service_inventory(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    NOW + 50,
                    false,
                    vec![
                        managed_service("unit:worker", "inst-1", 10),
                        managed_service("unit:redis", "inst-2", 20),
                    ],
                )
                .expect("record");
            assert_eq!(store.service_count(), 2);
            assert_eq!(store.services("tenant-b"), Vec::new());
            let worker = store.service("tenant-a", "unit:worker").expect("worker");
            assert_eq!(worker.instance_count(), 1);
            assert_eq!(worker.total_rss_kib(), 1_024);
            assert_eq!(worker.total_fds(), 3);

            // A later snapshot replaces this agent's inventory entirely.
            let mut replacement = managed_service("unit:worker", "inst-3", 30);
            replacement.observed_at_unix_ms = NOW + 60;
            replacement.truncated = true;
            store
                .record_service_inventory(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    NOW + 60,
                    true,
                    vec![replacement],
                )
                .expect("replace");
            assert_eq!(store.service_count(), 1);
            assert!(store.service("tenant-a", "unit:redis").is_none());
            assert_eq!(
                store
                    .service("tenant-a", "unit:worker")
                    .expect("worker")
                    .instances[0]
                    .instance_id,
                "inst-3"
            );
            assert!(
                store
                    .service("tenant-a", "unit:worker")
                    .expect("worker")
                    .truncated
            );
        }

        let store = ControlStore::open(&path).expect("reopen");
        assert_eq!(store.service_count(), 1);
        assert_eq!(store.services("tenant-a").len(), 1);
    }

    #[test]
    fn malformed_service_inventory_is_rejected_before_append() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);

        let mut wrong_agent = managed_service("unit:worker", "inst-1", 10);
        wrong_agent.agent_id = "agent-9".to_owned();
        let error = store
            .record_service_inventory(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW + 50,
                false,
                vec![wrong_agent],
            )
            .expect_err("binding");
        assert!(matches!(
            error,
            ControlError::InvalidField("service_binding")
        ));

        let mut duplicate = managed_service("unit:worker", "inst-1", 10);
        duplicate.instances.push(duplicate.instances[0].clone());
        let error = store
            .record_service_inventory(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW + 50,
                false,
                vec![duplicate],
            )
            .expect_err("duplicate instance");
        assert!(matches!(error, ControlError::InvalidField("instance_id")));

        let mut bad_cpu = managed_service("unit:worker", "inst-1", 10);
        bad_cpu.instances[0].cpu_percent = Some(f64::NAN);
        let error = store
            .record_service_inventory(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW + 50,
                false,
                vec![bad_cpu],
            )
            .expect_err("nan cpu");
        assert!(matches!(error, ControlError::InvalidField("instance")));

        let error = store
            .record_service_inventory("tenant-a", "host-1", "agent-9", NOW + 50, false, Vec::new())
            .expect_err("unknown agent");
        assert!(matches!(error, ControlError::NotFound { .. }));
        assert_eq!(store.service_count(), 0);
    }
    fn metric_sample(service_id: &str, instance_id: &str, at: u64) -> ManagedMetricSample {
        ManagedMetricSample {
            service_id: service_id.to_owned(),
            instance_id: instance_id.to_owned(),
            pid: 10,
            sampled_at_unix_ms: at,
            cpu_percent: Some(1.25),
            rss_kib: Some(2_048),
            threads: Some(4),
            fd_count: Some(7),
            uptime_ms: Some(60_000),
            vsz_kib: Some(4_096),
            io_read_bytes: Some(100),
            io_write_bytes: Some(200),
            pressure: Some(ManagedPressure {
                cpu_some_avg10: Some(0.5),
                memory_some_avg10: None,
                io_some_avg10: Some(1.0),
            }),
        }
    }

    fn health_check(check_id: &str, status: &str) -> ManagedHealthCheck {
        ManagedHealthCheck {
            observed_at_unix_ms: NOW,
            check_id: check_id.to_owned(),
            service_id: "unit:worker".to_owned(),
            status: status.to_owned(),
            consecutive_failures: 0,
            consecutive_successes: 1,
            last_success: status == "up",
            latency_ms: 3,
            status_code: Some(200),
            error_code: String::new(),
        }
    }

    #[test]
    fn inventory_metadata_is_stored_and_replaced() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            store
                .record_service_inventory_with_metadata(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    NOW + 50,
                    false,
                    vec![managed_service("unit:worker", "inst-1", 10)],
                    vec![ManagedSystemdUnit {
                        unit: "worker.service".to_owned(),
                        description: "Worker".to_owned(),
                        state: "active".to_owned(),
                        instances: 1,
                    }],
                    vec![ManagedContainer {
                        container_id: "0123456789ab".to_owned(),
                        service_id: "container:0123456789ab".to_owned(),
                        name: "payments".to_owned(),
                        image: "example/payments:1".to_owned(),
                        state: "running".to_owned(),
                    }],
                    vec![ManagedRegisteredService {
                        service_id: "logical:payments".to_owned(),
                        display_name: "Payments".to_owned(),
                        description: String::new(),
                    }],
                )
                .expect("record");
            let metadata = store.inventory_metadata("tenant-a");
            assert_eq!(metadata.len(), 1);
            assert_eq!(metadata[0].systemd_units[0].unit, "worker.service");
            assert_eq!(metadata[0].containers[0].container_id, "0123456789ab");
            assert_eq!(
                metadata[0].registered_services[0].service_id,
                "logical:payments"
            );
            assert!(store.inventory_metadata("tenant-b").is_empty());

            store
                .record_service_inventory_with_metadata(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    NOW + 60,
                    false,
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                )
                .expect("replace");
            let metadata = store.inventory_metadata("tenant-a");
            assert_eq!(metadata.len(), 1);
            assert!(metadata[0].systemd_units.is_empty());
        }
        let store = ControlStore::open(&path).expect("reopen");
        assert_eq!(store.inventory_metadata("tenant-a").len(), 1);
    }

    #[test]
    fn service_metrics_keep_a_bounded_ordered_history() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            let samples: Vec<_> = (0..MAX_METRIC_HISTORY as u64 + 4)
                .map(|index| metric_sample("unit:worker", "inst-1", NOW + 100 + index))
                .collect();
            store
                .record_service_metrics("tenant-a", "host-1", "agent-1", NOW + 200, samples)
                .expect("metrics");
            let history = store.service_metrics("tenant-a", "unit:worker");
            assert_eq!(history.len(), MAX_METRIC_HISTORY);
            assert!(
                history
                    .windows(2)
                    .all(|pair| pair[0].sampled_at_unix_ms <= pair[1].sampled_at_unix_ms)
            );
            assert_eq!(
                history.last().expect("last").sampled_at_unix_ms,
                NOW + 100 + MAX_METRIC_HISTORY as u64 + 3
            );
            assert!(store.service_metrics("tenant-b", "unit:worker").is_empty());
            assert_eq!(store.metric_sample_count(), MAX_METRIC_HISTORY);
        }
        let store = ControlStore::open(&path).expect("reopen");
        assert_eq!(
            store.service_metrics("tenant-a", "unit:worker").len(),
            MAX_METRIC_HISTORY
        );
    }

    #[test]
    fn durable_metric_query_reads_beyond_the_in_memory_history() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let total = MAX_METRIC_HISTORY + 8;
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            for index in 0..total {
                let at = NOW + 100 + index as u64;
                store
                    .record_service_metrics(
                        "tenant-a",
                        "host-1",
                        "agent-1",
                        at,
                        vec![metric_sample("unit:worker", "inst-1", at)],
                    )
                    .expect("metrics");
            }
            // The in-memory projection is bounded; durable history is not.
            assert_eq!(
                store.service_metrics("tenant-a", "unit:worker").len(),
                MAX_METRIC_HISTORY
            );
            let all = store
                .query_service_metrics(
                    "tenant-a",
                    "unit:worker",
                    NOW + 100,
                    None,
                    MAX_METRIC_QUERY_RESULTS,
                )
                .expect("query");
            assert_eq!(all.samples.len(), total);
            assert!(!all.truncated);
            assert!(
                all.samples
                    .windows(2)
                    .all(|pair| pair[0].sampled_at_unix_ms <= pair[1].sampled_at_unix_ms)
            );

            let ranged = store
                .query_service_metrics(
                    "tenant-a",
                    "unit:worker",
                    NOW + 105,
                    Some(NOW + 110),
                    MAX_METRIC_QUERY_RESULTS,
                )
                .expect("range");
            assert_eq!(ranged.samples.len(), 6);
            assert_eq!(ranged.samples[0].sampled_at_unix_ms, NOW + 105);
            assert_eq!(ranged.samples[5].sampled_at_unix_ms, NOW + 110);

            let limited = store
                .query_service_metrics("tenant-a", "unit:worker", NOW + 100, None, 3)
                .expect("limit");
            assert_eq!(limited.samples.len(), 3);
            assert!(limited.truncated);

            assert!(
                store
                    .query_service_metrics("tenant-b", "unit:worker", NOW + 100, None, 10)
                    .expect("tenant")
                    .samples
                    .is_empty()
            );
            assert!(
                store
                    .query_service_metrics("tenant-a", "unit:worker", 10, Some(5), 10)
                    .is_err()
            );
        }
        let store = ControlStore::open(&path).expect("reopen");
        let reopened = store
            .query_service_metrics(
                "tenant-a",
                "unit:worker",
                NOW + 100,
                None,
                MAX_METRIC_QUERY_RESULTS,
            )
            .expect("reopened query");
        assert_eq!(reopened.samples.len(), total);
    }

    #[test]
    fn prometheus_rendering_is_tenant_scoped_and_has_no_secrets() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        let mut second = metric_sample("unit:worker", "inst-2", NOW + 110);
        second.cpu_percent = Some(9.5);
        store
            .record_service_metrics(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW + 120,
                vec![metric_sample("unit:worker", "inst-1", NOW + 100), second],
            )
            .expect("metrics");

        let text = store.render_prometheus("tenant-a");
        assert!(text.contains("# TYPE service_cpu_percent gauge"));
        assert!(text.contains(
            "service_cpu_percent{instance_id=\"inst-1\",service_id=\"unit:worker\"} 1.25"
        ));
        // The pid is a high-cardinality identifier, never a label.
        assert!(!text.contains("pid="));
        assert!(text.contains("service_pressure_cpu_some_avg10"));
        assert!(text.contains("instance_id=\"inst-2\""));
        assert!(text.contains("} 9.5"));
        assert!(!text.contains("tenant-b"));
        assert!(store.render_prometheus("tenant-b").is_empty());
    }

    #[test]
    fn service_health_upserts_latest_state_and_is_bounded() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        store
            .record_service_health(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW + 50,
                vec![health_check("tcp", "down")],
            )
            .expect("health");
        let checks = store.service_health("tenant-a", "unit:worker");
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].status, "down");
        store
            .record_service_health(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW + 60,
                vec![health_check("tcp", "up")],
            )
            .expect("health");
        let checks = store.service_health("tenant-a", "unit:worker");
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].status, "up");
        assert!(store.service_health("tenant-b", "unit:worker").is_empty());
        assert_eq!(store.health_check_count(), 1);
    }

    #[test]
    fn service_logs_keep_a_bounded_newest_window_and_are_tenant_scoped() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        for batch in 0..3u64 {
            let lines: Vec<ManagedLogLine> = (0..100)
                .map(|index| ManagedLogLine {
                    service_id: "unit:worker".to_owned(),
                    source: "worker.log".to_owned(),
                    observed_at_unix_ms: NOW + 100 + batch,
                    line: format!("line-{batch}-{index}"),
                })
                .collect();
            store
                .record_service_logs("tenant-a", "host-1", "agent-1", NOW + 100 + batch, lines)
                .expect("logs");
        }
        let retained = store.service_logs("tenant-a", "unit:worker", MAX_LOG_HISTORY);
        assert_eq!(retained.len(), MAX_LOG_HISTORY);
        assert_eq!(retained.last().unwrap().line, "line-2-99");
        let newest = store.service_logs("tenant-a", "unit:worker", 2);
        assert_eq!(newest.len(), 2);
        assert_eq!(newest[0].line, "line-2-98");
        assert!(store.log_line_count() >= MAX_LOG_HISTORY);
        assert!(store.service_logs("tenant-b", "unit:worker", 10).is_empty());

        let mut bad = retained[0].clone();
        bad.line = "x".repeat(MAX_LOG_LINE_CHARS + 1);
        let error = store
            .record_service_logs("tenant-a", "host-1", "agent-1", NOW + 200, vec![bad])
            .expect_err("long line");
        assert!(matches!(error, ControlError::InvalidField("line")));

        let mut path = retained[0].clone();
        path.source = "/var/log/worker.log".to_owned();
        let error = store
            .record_service_logs("tenant-a", "host-1", "agent-1", NOW + 200, vec![path])
            .expect_err("path source");
        assert!(matches!(error, ControlError::InvalidField("source")));

        drop(store);
        let reopened = ControlStore::open(dir.store_path()).expect("reopen");
        assert_eq!(
            reopened
                .service_logs("tenant-a", "unit:worker", MAX_LOG_HISTORY)
                .len(),
            MAX_LOG_HISTORY
        );
        assert!(
            reopened
                .service_logs("tenant-b", "unit:worker", 10)
                .is_empty()
        );
    }

    #[test]
    fn malformed_service_metrics_and_health_are_rejected() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);

        let mut bad = metric_sample("unit:worker", "inst-1", NOW + 100);
        bad.cpu_percent = Some(f64::NAN);
        let error = store
            .record_service_metrics("tenant-a", "host-1", "agent-1", NOW + 100, vec![bad])
            .expect_err("nan cpu");
        assert!(matches!(error, ControlError::InvalidField("cpu_percent")));

        let too_many: Vec<_> = (0..MAX_METRICS_PER_REPORT + 1)
            .map(|index| metric_sample("unit:worker", "inst-1", NOW + index as u64))
            .collect();
        let error = store
            .record_service_metrics("tenant-a", "host-1", "agent-1", NOW + 100, too_many)
            .expect_err("too many");
        assert!(matches!(
            error,
            ControlError::InvalidField("service_metrics")
        ));

        let error = store
            .record_service_metrics(
                "tenant-a",
                "host-1",
                "agent-9",
                NOW + 100,
                vec![metric_sample("unit:worker", "inst-1", NOW + 100)],
            )
            .expect_err("unknown agent");
        assert!(matches!(error, ControlError::NotFound { .. }));

        let mut bad_status = health_check("tcp", "up");
        bad_status.status = "maybe".to_owned();
        let error = store
            .record_service_health("tenant-a", "host-1", "agent-1", NOW + 100, vec![bad_status])
            .expect_err("bad status");
        assert!(matches!(error, ControlError::InvalidField("status")));

        assert_eq!(store.metric_sample_count(), 0);
        assert_eq!(store.health_check_count(), 0);
    }

    #[test]
    fn the_store_hash_chain_detects_edits_and_deletions() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            store
                .register_host("tenant-a", "host-1", "prod", NOW)
                .expect("host");
            store
                .register_agent("tenant-a", "host-1", "agent-1", "ab".repeat(32), NOW)
                .expect("agent");
        }
        let original = std::fs::read_to_string(&path).expect("read");
        let lines: Vec<&str> = original.lines().collect();
        assert_eq!(lines.len(), 2);
        for line in &lines {
            let entry: serde_json::Value = serde_json::from_str(line).expect("json");
            assert_eq!(entry["chain_hash"].as_str().map(str::len), Some(64));
        }
        let store = ControlStore::open(&path).expect("clean reopen");
        assert_eq!(store.last_sequence(), 2);
        drop(store);

        // Editing a stored value breaks the chain at the next record.
        let mut edited: serde_json::Value = serde_json::from_str(lines[0]).expect("json");
        edited["event"]["data"]["environment"] = serde_json::json!("staging");
        std::fs::write(&path, format!("{edited}\n{}\n", lines[1])).expect("write");
        assert!(matches!(
            ControlStore::open(&path).expect_err("edited"),
            ControlError::Corrupt(_)
        ));

        // Removing a middle record breaks both the sequence and the chain.
        std::fs::write(&path, format!("{}\n{}\n", lines[1], lines[1])).expect("write");
        assert!(matches!(
            ControlStore::open(&path).expect_err("reordered"),
            ControlError::Corrupt(_)
        ));

        std::fs::write(&path, original).expect("restore");
        assert!(ControlStore::open(&path).is_ok());
    }

    #[test]
    fn job_leases_are_fenced_bounded_and_durable() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            create_job(&mut store, "tenant-a", "job-1");

            let first = store
                .acquire_lease("tenant-a", "job-1", "controller-1", NOW, 10_000)
                .expect("lease");
            assert_eq!(first.epoch, 1);
            assert_eq!(
                store
                    .lease("tenant-a", "job-1", NOW)
                    .map(|l| l.holder_id.as_str()),
                Some("controller-1")
            );

            // Same holder renews and advances the epoch; a different holder is
            // fenced out for the whole active window.
            let renewed = store
                .acquire_lease("tenant-a", "job-1", "controller-1", NOW + 1_000, 10_000)
                .expect("renew");
            assert_eq!(renewed.epoch, 2);
            assert!(matches!(
                store.acquire_lease("tenant-a", "job-1", "controller-2", NOW + 1_000, 10_000),
                Err(ControlError::LeaseConflict(_))
            ));

            let bad = store.acquire_lease(
                "tenant-a",
                "job-1",
                "controller-1",
                NOW + 2_000,
                JobLease::MAX_TTL_MS + 1,
            );
            assert!(matches!(bad, Err(ControlError::InvalidField("ttl_ms"))));

            store
                .release_lease("tenant-a", "job-1", "controller-1", NOW + 2_000)
                .expect("release");
            assert!(store.lease("tenant-a", "job-1", NOW + 2_000).is_none());
            assert!(matches!(
                store.release_lease("tenant-a", "job-1", "controller-2", NOW + 2_000),
                Err(ControlError::LeaseUnknown(_)) | Err(ControlError::LeaseConflict(_))
            ));
        }

        // Replay restores the released (empty) lease state without a corrupt
        // record, then a new owner can acquire it.
        let mut reopened = ControlStore::open(&path).expect("reopen");
        let taken = reopened
            .acquire_lease("tenant-a", "job-1", "controller-3", NOW + 3_000, 10_000)
            .expect("acquire after reopen");
        assert_eq!(taken.holder_id, "controller-3");
        drop(reopened);

        // An expired lease no longer blocks another owner.
        let mut store = ControlStore::open(&path).expect("reopen again");
        let expired = store
            .lease("tenant-a", "job-1", NOW + 20_000)
            .map(|lease| lease.holder_id.clone());
        assert_eq!(expired, None);
        let next = store
            .acquire_lease("tenant-a", "job-1", "controller-4", NOW + 20_000, 10_000)
            .expect("after expiry");
        assert_eq!(next.holder_id, "controller-4");
    }

    #[test]
    fn job_arguments_are_bounded_persisted_and_part_of_idempotency() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let arguments = r#"{"unit":"worker.service"}"#;
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            let job = store
                .create_job_with_arguments(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    "job-args",
                    "service.restart",
                    1,
                    PARAM_HASH,
                    arguments,
                    NOW + 2,
                )
                .expect("create");
            assert_eq!(job.arguments_json, arguments);

            // Same intent is idempotent; different arguments conflict.
            let again = store
                .create_job_with_arguments(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    "job-args",
                    "service.restart",
                    1,
                    PARAM_HASH,
                    arguments,
                    NOW + 3,
                )
                .expect("idempotent");
            assert_eq!(again, job);
            let error = store
                .create_job_with_arguments(
                    "tenant-a",
                    "host-1",
                    "agent-1",
                    "job-args",
                    "service.restart",
                    1,
                    PARAM_HASH,
                    r#"{"unit":"other.service"}"#,
                    NOW + 4,
                )
                .expect_err("conflict");
            assert!(matches!(error, ControlError::JobConflict(_)));

            let oversized = format!("{{\"unit\":\"{}\"}}", "a".repeat(MAX_ARGUMENTS_BYTES));
            for (index, bad) in ["[]", "not json", "{}x", oversized.as_str()]
                .into_iter()
                .enumerate()
            {
                let job_id = format!("job-bad-{index}");
                let error = store
                    .create_job_with_arguments(
                        "tenant-a",
                        "host-1",
                        "agent-1",
                        &job_id,
                        "service.restart",
                        1,
                        PARAM_HASH,
                        bad,
                        NOW + 2,
                    )
                    .expect_err("invalid arguments");
                assert!(
                    matches!(error, ControlError::InvalidField("arguments_json")),
                    "{bad}: {error:?}"
                );
            }
        }

        let store = ControlStore::open(&path).expect("reopen");
        assert_eq!(
            store
                .job("tenant-a", "job-args")
                .expect("job")
                .arguments_json,
            arguments
        );
    }

    #[test]
    fn a_record_without_arguments_replays_as_an_empty_object() {
        let dir = TempDir::new();
        let mut store = ControlStore::open(dir.store_path()).expect("open");
        seed(&mut store);
        let job = create_job(&mut store, "tenant-a", "job-1");
        let mut value = serde_json::to_value(&job).expect("value");
        value
            .as_object_mut()
            .expect("object")
            .remove("arguments_json");
        let decoded: ControlJob = serde_json::from_value(value).expect("decode");
        assert_eq!(decoded.arguments_json, "{}");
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

    fn legal_job_transition(from: ControlJobState, to: ControlJobState) -> bool {
        match from {
            ControlJobState::Created => {
                matches!(to, ControlJobState::Dispatched | ControlJobState::Cancelled)
            }
            ControlJobState::Dispatched => matches!(
                to,
                ControlJobState::Verifying
                    | ControlJobState::Succeeded
                    | ControlJobState::Failed
                    | ControlJobState::Cancelled
                    | ControlJobState::UnknownOutcome
            ),
            ControlJobState::Verifying => matches!(
                to,
                ControlJobState::Succeeded
                    | ControlJobState::Failed
                    | ControlJobState::Cancelled
                    | ControlJobState::UnknownOutcome
            ),
            ControlJobState::Succeeded
            | ControlJobState::Failed
            | ControlJobState::Cancelled
            | ControlJobState::UnknownOutcome => to == from,
        }
    }

    #[test]
    fn random_job_operations_never_escape_the_transition_rules_and_survive_reopen() {
        let dir = TempDir::new();
        let path = dir.store_path();
        let final_state;
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            create_job(&mut store, "tenant-a", "job-1");
            authorize(&mut store, "tenant-a", "job-1", NOW + 20);
            let mut rng = Rng(0xdead_beef_cafe_f00d);
            let mut now = NOW + 21;
            let mut state = ControlJobState::Created;
            let mut accepted = 0usize;
            let mut rejected = 0usize;
            for _ in 0..4_000 {
                now += 1 + rng.below(5);
                let previous = state;
                let outcome = match rng.below(7) {
                    0 => store
                        .mark_dispatched("tenant-a", "job-1", "ses_1", now)
                        .map(|job| job.state),
                    1 => store
                        .record_result("tenant-a", "job-1", ResultStatus::Ok, None, now)
                        .map(|job| job.state),
                    2 => store
                        .record_result(
                            "tenant-a",
                            "job-1",
                            ResultStatus::Failed,
                            Some("agent_error"),
                            now,
                        )
                        .map(|job| job.state),
                    3 => store
                        .record_result("tenant-a", "job-1", ResultStatus::Timeout, None, now)
                        .map(|job| job.state),
                    4 => store
                        .cancel_job("tenant-a", "job-1", Some("operator_cancelled"), now)
                        .map(|job| job.state),
                    5 => store
                        .record_verification(
                            "tenant-a",
                            "job-1",
                            ControlJobState::Succeeded,
                            "evidence-1",
                            None,
                            now,
                        )
                        .map(|job| job.state),
                    _ => store
                        .record_verification(
                            "tenant-a",
                            "job-1",
                            ControlJobState::Failed,
                            "evidence-2",
                            Some("verification_failed"),
                            now,
                        )
                        .map(|job| job.state),
                };
                match outcome {
                    Ok(next) => {
                        assert!(
                            legal_job_transition(previous, next),
                            "illegal transition {previous} -> {next}"
                        );
                        state = next;
                        accepted += 1;
                    }
                    Err(_) => {
                        assert_eq!(
                            store.job("tenant-a", "job-1").expect("job").state,
                            previous,
                            "a rejected operation changed the state"
                        );
                        rejected += 1;
                    }
                }
                assert_eq!(store.job("tenant-a", "job-1").expect("job").state, state);
            }
            assert!(accepted > 0 && rejected > 0, "{accepted}/{rejected}");
            final_state = state;
        }
        let store = ControlStore::open(&path).expect("reopen");
        assert_eq!(
            store.job("tenant-a", "job-1").expect("job").state,
            final_state
        );
    }

    #[test]
    fn random_lease_operations_keep_one_fenced_owner() {
        let dir = TempDir::new();
        let path = dir.store_path();
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            create_job(&mut store, "tenant-a", "job-1");
            let mut rng = Rng(0x0123_4567_89ab_cdef);
            let mut now = NOW + 21;
            let mut last_epoch = 0u64;
            let mut entry_exists = false;
            let mut active: Option<JobLease> = None;
            let mut acquired = 0usize;
            let mut released = 0usize;
            for _ in 0..2_000 {
                now += 1 + rng.below(200);
                if active
                    .as_ref()
                    .is_some_and(|lease| now >= lease.expires_at_unix_ms)
                {
                    active = None;
                }
                let holder = format!("controller-{}", rng.below(3));
                if rng.below(3) == 0 {
                    match store.release_lease("tenant-a", "job-1", &holder, now) {
                        Ok(()) => {
                            assert!(
                                active
                                    .as_ref()
                                    .is_some_and(|lease| lease.holder_id == holder),
                                "only the active owner may release"
                            );
                            active = None;
                            entry_exists = false;
                            released += 1;
                        }
                        Err(_) => {
                            assert!(
                                active
                                    .as_ref()
                                    .map(|lease| lease.holder_id != holder)
                                    .unwrap_or(true),
                                "a non-owner released an active lease"
                            );
                        }
                    }
                } else {
                    let ttl = JobLease::MIN_TTL_MS
                        + rng.below(JobLease::MAX_TTL_MS - JobLease::MIN_TTL_MS);
                    match store.acquire_lease("tenant-a", "job-1", &holder, now, ttl) {
                        Ok(lease) => {
                            if let Some(current) = &active {
                                assert!(
                                    current.holder_id == holder,
                                    "two holders were active at once"
                                );
                            }
                            if entry_exists {
                                assert_eq!(
                                    lease.epoch,
                                    last_epoch + 1,
                                    "epoch must advance on every acquisition"
                                );
                            } else {
                                assert_eq!(lease.epoch, 1);
                            }
                            assert_eq!(lease.holder_id, holder);
                            last_epoch = lease.epoch;
                            entry_exists = true;
                            active = Some(lease);
                            acquired += 1;
                        }
                        Err(ControlError::LeaseConflict(_)) => {
                            assert!(
                                active.as_ref().is_some_and(|current| {
                                    current.holder_id != holder && now < current.expires_at_unix_ms
                                }),
                                "a conflict was reported without an active other owner"
                            );
                        }
                        Err(error) => panic!("unexpected lease error: {error}"),
                    }
                }
                assert_eq!(
                    store
                        .lease("tenant-a", "job-1", now)
                        .map(|lease| (lease.holder_id.clone(), lease.epoch)),
                    active
                        .as_ref()
                        .map(|lease| (lease.holder_id.clone(), lease.epoch))
                );
            }
            assert!(acquired > 0 && released > 0, "{acquired}/{released}");
        }
        let store = ControlStore::open(&path).expect("reopen");
        assert!(store.job("tenant-a", "job-1").is_some());
    }

    #[test]
    fn result_status_mapping_never_reports_clean_success_for_timeout() {
        for (status, code, expected) in [
            (ResultStatus::Ok, None, ControlJobState::Verifying),
            (
                ResultStatus::Failed,
                Some("agent_error"),
                ControlJobState::Failed,
            ),
            (ResultStatus::Denied, None, ControlJobState::Failed),
            (ResultStatus::Timeout, None, ControlJobState::UnknownOutcome),
            (
                ResultStatus::UnknownOutcome,
                None,
                ControlJobState::UnknownOutcome,
            ),
        ] {
            let (state, _) = result_transition(status, code).expect("mapping");
            assert_eq!(state, expected);
        }
        assert!(result_transition(ResultStatus::Unspecified, None).is_err());
        assert!(result_transition(ResultStatus::Ok, Some("agent_error")).is_err());
        assert!(result_transition(ResultStatus::Failed, None).is_err());
    }
}

#[cfg(test)]
mod attempt_tests {
    use super::tests::{NOW, TempDir, create_job, seed};
    use super::*;

    const HASH: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

    #[test]
    fn attempts_and_acknowledgements_are_durable_and_bounded() {
        let dir = TempDir::new();
        let path = dir.path.join("control.jsonl");
        {
            let mut store = ControlStore::open(&path).expect("open");
            seed(&mut store);
            create_job(&mut store, "tenant-a", "job-1");
            let first = store
                .record_attempt("tenant-a", "job-1", "Ok", HASH, None, NOW + 2)
                .expect("first attempt");
            assert_eq!(first.attempt, 1);
            assert_eq!(first.result_hash, HASH);
            store
                .acknowledge_attempt("tenant-a", "job-1", 1, "ack-1", NOW + 3)
                .expect("ack");
            // Same ack id is idempotent; a different one advances the record.
            store
                .acknowledge_attempt("tenant-a", "job-1", 1, "ack-1", NOW + 4)
                .expect("idempotent ack");
            assert_eq!(store.attempts("tenant-a", "job-1").len(), 1);
            assert_eq!(
                store.attempts("tenant-a", "job-1")[0].ack_id.as_deref(),
                Some("ack-1")
            );
            let second = store
                .record_attempt("tenant-a", "job-1", "Ok", &"a".repeat(64), None, NOW + 5)
                .expect("second attempt");
            assert_eq!(second.attempt, 2);
        }
        let store = ControlStore::open(&path).expect("reopen");
        let attempts = store.attempts("tenant-a", "job-1");
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0].attempt, 1);
        assert_eq!(attempts[0].ack_id.as_deref(), Some("ack-1"));
        assert_eq!(attempts[1].attempt, 2);

        drop(store);
        let mut store = ControlStore::open(&path).expect("reopen again");
        let error = store
            .record_attempt("tenant-a", "job-1", "Ok", "not-a-hash", None, NOW + 6)
            .expect_err("invalid hash");
        assert!(matches!(error, ControlError::InvalidField("attempt")));
        let error = store
            .acknowledge_attempt("tenant-a", "job-1", 99, "ack-x", NOW + 6)
            .expect_err("unknown attempt");
        assert!(matches!(error, ControlError::NotFound { .. }));
    }
}
