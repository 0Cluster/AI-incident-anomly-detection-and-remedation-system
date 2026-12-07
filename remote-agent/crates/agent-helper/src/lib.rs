//! Typed local helper protocol over a Unix-domain socket.
//!
//! This crate is the unprivileged boundary between the agent process and a
//! future privileged helper. It deliberately does not ship a root helper, a
//! setuid binary, or any privileged operation. What it does provide:
//!
//! - a bounded, versioned JSON frame format;
//! - peer-UID checks on the accepting socket;
//! - Ed25519 grant verification and canonical-parameter binding *before* the
//!   backend is invoked;
//! - a typed post-execution verification hook;
//! - an audit record that contains no grant secret or raw output.
//!
//! The backend in this slice is an in-process trait, so the real privilege
//! separation and the installed helper binary remain unimplemented. The tests
//! run over a real Unix socket with a mock backend.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::time::Duration;

use agent_authorization::{
    Approval, AuthorizationError, AuthorizationRequest, ExecutionGrant, GrantVerifier,
};
use agent_gate::canonical_parameter_hash;
use agent_protocol::{OperationId, OperationResult};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub mod host_backend;
pub mod sandbox;
pub mod service_control;

pub const HELPER_SCHEMA_VERSION: u32 = 1;
pub const MAX_HELPER_FRAME_BYTES: usize = 256 * 1024;
pub const DEFAULT_HELPER_TIMEOUT_MS: u64 = 5_000;
pub const MAX_HELPER_ID_CHARS: usize = 128;

/// One local execution request. The grant is the only authority; the helper
/// never trusts the caller's claim that the grant was already checked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelperRequest {
    pub schema_version: u32,
    pub request_id: String,
    pub authorization: AuthorizationRequest,
    pub grant: ExecutionGrant,
    pub approval: Option<Approval>,
    pub arguments: Value,
    pub requested_at_unix_ms: u64,
}

impl HelperRequest {
    pub fn validate(&self) -> Result<(), HelperError> {
        if self.schema_version != HELPER_SCHEMA_VERSION {
            return Err(HelperError::SchemaUnsupported(self.schema_version));
        }
        validate_id(&self.request_id)?;
        self.authorization
            .validate()
            .map_err(HelperError::Authorization)?;
        self.grant
            .validate_shape()
            .map_err(HelperError::Authorization)?;
        if self.requested_at_unix_ms == 0 {
            return Err(HelperError::InvalidField("requested_at_unix_ms"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HelperStatus {
    Completed,
    Denied,
    Error,
}

/// The result of the optional post-execution check. `NotRequested` means the
/// backend has no verification for the operation; it is not a success claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationOutcome {
    NotRequested,
    Verified,
    Unverified,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HelperResponse {
    pub schema_version: u32,
    pub request_id: String,
    pub status: HelperStatus,
    pub result: Option<OperationResult>,
    pub verification: VerificationOutcome,
    pub error_code: Option<String>,
}

impl HelperResponse {
    pub fn validate(&self) -> Result<(), HelperError> {
        if self.schema_version != HELPER_SCHEMA_VERSION {
            return Err(HelperError::SchemaUnsupported(self.schema_version));
        }
        validate_id(&self.request_id)?;
        if let Some(code) = &self.error_code {
            validate_code(code)?;
        }
        match (self.status, self.result.is_some()) {
            (HelperStatus::Completed, true) => {}
            (HelperStatus::Completed, false) => return Err(HelperError::InvalidField("result")),
            (_, true) => return Err(HelperError::InvalidField("result")),
            (_, false) => {}
        }
        Ok(())
    }
}

/// Audit summary emitted for every accepted connection. It intentionally omits
/// arguments, output, grants, and approval material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelperAudit {
    pub request_id: String,
    pub operation_id: String,
    pub status: HelperStatus,
    pub verification: VerificationOutcome,
    pub error_code: Option<String>,
}

/// Durable audit boundary. A helper must not silently drop an audit record.
pub trait HelperAuditSink: Send {
    fn record(&mut self, audit: &HelperAudit, now_ms: u64) -> Result<(), HelperError>;
}

const AUDIT_SCHEMA_VERSION: u32 = 2;
const MAX_AUDIT_RECORDS: u64 = 1_000_000;
const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// One audit record with a SHA-256 hash chain. `hash` covers the schema, seq,
/// timestamp, previous hash, and the audit summary, so removing, reordering,
/// or editing any record is detectable on reopen.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuditEntry {
    schema_version: u32,
    seq: u64,
    recorded_at_unix_ms: u64,
    audit: HelperAudit,
    prev_hash: String,
    hash: String,
}

impl AuditEntry {
    fn compute_hash(
        schema_version: u32,
        seq: u64,
        recorded_at_unix_ms: u64,
        prev_hash: &str,
        audit: &HelperAudit,
    ) -> String {
        // A fixed field order, independent of map/serializer ordering.
        let canonical = serde_json::json!([
            schema_version,
            seq,
            recorded_at_unix_ms,
            prev_hash,
            audit.request_id,
            audit.operation_id,
            audit.status,
            audit.verification,
            audit.error_code,
        ]);
        let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
        use sha2::Digest as _;
        let digest = sha2::Sha256::digest(&bytes);
        let mut output = String::with_capacity(64);
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut output, "{byte:02x}");
        }
        output
    }

    fn verify(&self, expected_prev: &str) -> bool {
        self.schema_version == AUDIT_SCHEMA_VERSION
            && self.prev_hash == expected_prev
            && self.hash
                == Self::compute_hash(
                    self.schema_version,
                    self.seq,
                    self.recorded_at_unix_ms,
                    &self.prev_hash,
                    &self.audit,
                )
    }
}

/// Append-only, fsynced audit log. It stores the secret-free [`HelperAudit`]
/// summary only: no arguments, output, grant, approval, or prompt.
pub struct FileAuditSink {
    file: File,
    path: PathBuf,
    next_seq: u64,
    prev_hash: String,
}

impl std::fmt::Debug for FileAuditSink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FileAuditSink")
            .field("path", &self.path)
            .field("next_seq", &self.next_seq)
            .finish()
    }
}

impl FileAuditSink {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, HelperError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        let mut next_seq = 0u64;
        let mut prev_hash = GENESIS_HASH.to_owned();
        let mut reader = BufReader::new(file.try_clone()?);
        loop {
            let mut line = String::new();
            let read = reader.read_line(&mut line)?;
            if read == 0 {
                break;
            }
            if !line.ends_with('\n') {
                let position = reader.stream_position()?;
                file.set_len(position.saturating_sub(read as u64))?;
                break;
            }
            let entry: AuditEntry = serde_json::from_str(&line)
                .map_err(|_| HelperError::InvalidField("audit_record"))?;
            if entry.seq != next_seq || !entry.verify(&prev_hash) {
                return Err(HelperError::InvalidField("audit_record"));
            }
            prev_hash = entry.hash;
            next_seq += 1;
        }
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            file,
            path,
            next_seq,
            prev_hash,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn record_count(&self) -> u64 {
        self.next_seq
    }
}

impl HelperAuditSink for FileAuditSink {
    fn record(&mut self, audit: &HelperAudit, now_ms: u64) -> Result<(), HelperError> {
        if now_ms == 0 {
            return Err(HelperError::InvalidField("now_ms"));
        }
        if self.next_seq >= MAX_AUDIT_RECORDS {
            return Err(HelperError::InvalidField("audit_full"));
        }
        let hash = AuditEntry::compute_hash(
            AUDIT_SCHEMA_VERSION,
            self.next_seq,
            now_ms,
            &self.prev_hash,
            audit,
        );
        let entry = AuditEntry {
            schema_version: AUDIT_SCHEMA_VERSION,
            seq: self.next_seq,
            recorded_at_unix_ms: now_ms,
            audit: audit.clone(),
            prev_hash: self.prev_hash.clone(),
            hash: hash.clone(),
        };
        let mut line = serde_json::to_vec(&entry)?;
        line.push(b'\n');
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&line)?;
        self.file.flush()?;
        self.file.sync_data()?;
        self.next_seq += 1;
        self.prev_hash = hash;
        Ok(())
    }
}

/// Backend invoked only after the grant has been verified.
pub trait HelperBackend {
    fn execute(
        &mut self,
        request_id: &str,
        operation: OperationId,
        arguments: &Value,
        now_ms: u64,
    ) -> Result<OperationResult, HelperError>;

    fn verify(
        &mut self,
        _request: &HelperRequest,
        _result: &OperationResult,
    ) -> VerificationOutcome {
        VerificationOutcome::NotRequested
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HelperError {
    #[error("helper I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("helper frame could not be serialized: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("helper schema version {0} is unsupported")]
    SchemaUnsupported(u32),
    #[error("invalid helper field: {0}")]
    InvalidField(&'static str),
    #[error("helper frame is {0} bytes, above the {MAX_HELPER_FRAME_BYTES}-byte bound")]
    FrameTooLarge(usize),
    #[error("helper connection peer is not authorized")]
    PeerRejected,
    #[error(transparent)]
    Authorization(#[from] AuthorizationError),
    #[error("parameter hash does not match the supplied arguments")]
    ParameterHashMismatch,
    #[error("helper backend failed: {0}")]
    Backend(&'static str),
    #[error("helper response failed validation")]
    ResponseInvalid,
    #[error("helper socket is not available: {0}")]
    Unavailable(String),
    #[error("helper sandbox failed: {0}")]
    Sandbox(#[from] sandbox::SandboxError),
    #[error(transparent)]
    ServiceControl(#[from] service_control::ServiceControlError),
}

impl HelperError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Io(_) => "helper_io_error",
            Self::Serialization(_) => "helper_serialization_error",
            Self::SchemaUnsupported(_) => "helper_schema_unsupported",
            Self::InvalidField(_) => "helper_invalid_field",
            Self::FrameTooLarge(_) => "helper_frame_too_large",
            Self::PeerRejected => "helper_peer_rejected",
            Self::Authorization(error) => error.code(),
            Self::ParameterHashMismatch => "helper_parameter_hash_mismatch",
            Self::Backend(_) => "helper_backend_failed",
            Self::ResponseInvalid => "helper_response_invalid",
            Self::Unavailable(_) => "helper_socket_unavailable",
            Self::Sandbox(_) => "helper_sandbox_failed",
            Self::ServiceControl(error) => error.code(),
        }
    }
}

/// Per-connection sandbox preparation hook. It receives the requested
/// operation so the helper can select the read-only or service-control
/// profile.
type PrepareHook =
    Box<dyn FnMut(OperationId) -> Result<sandbox::SandboxReport, HelperError> + Send>;

/// One-shot local helper server. It binds a Unix socket and serves a bounded
/// number of connections synchronously; it is a testable boundary, not a
/// long-running daemon supervisor.
pub struct HelperServer {
    listener: UnixListener,
    socket_path: Option<PathBuf>,
    allowed_uid: u32,
    verifier: GrantVerifier,
    timeout: Duration,
    audit_sink: Option<Box<dyn HelperAuditSink>>,
    prepare: Option<PrepareHook>,
}

impl HelperServer {
    pub fn bind(
        socket_path: impl AsRef<Path>,
        allowed_uid: u32,
        verifier: GrantVerifier,
    ) -> Result<Self, HelperError> {
        let socket_path = socket_path.as_ref().to_path_buf();
        if socket_path.exists() {
            std::fs::remove_file(&socket_path)?;
        }
        let listener = UnixListener::bind(&socket_path)?;
        Ok(Self::from_listener(
            listener,
            Some(socket_path),
            allowed_uid,
            verifier,
        ))
    }

    /// Adopt an already-bound listener (systemd socket activation). The
    /// caller owns the socket path, so it is not removed on drop.
    pub fn from_listener(
        listener: UnixListener,
        socket_path: Option<PathBuf>,
        allowed_uid: u32,
        verifier: GrantVerifier,
    ) -> Self {
        Self {
            listener,
            socket_path,
            allowed_uid,
            verifier,
            timeout: Duration::from_millis(DEFAULT_HELPER_TIMEOUT_MS),
            audit_sink: None,
            prepare: None,
        }
    }

    /// Path of the socket when this server created it.
    pub fn socket_path(&self) -> Option<&Path> {
        self.socket_path.as_deref()
    }

    /// Persist every handled request's audit summary. A sink error is returned
    /// to the caller instead of being dropped.
    pub fn with_audit_sink(mut self, sink: Box<dyn HelperAuditSink>) -> Self {
        self.audit_sink = Some(sink);
        self
    }

    /// Run `prepare` once per connection after the request is validated and
    /// before grant verification or backend execution. The helper binary uses
    /// it to install the process sandbox, so even authorization runs confined.
    /// The operation is passed so the caller can select the read-only profile
    /// or the narrow service-control profile.
    pub fn with_prepare_hook(mut self, prepare: PrepareHook) -> Self {
        self.prepare = Some(prepare);
        self
    }

    /// Serve exactly one connection from the expected peer and return its audit.
    pub fn accept_and_serve(
        &mut self,
        backend: &mut dyn HelperBackend,
        now_ms: u64,
    ) -> Result<HelperAudit, HelperError> {
        let (stream, _) = self.listener.accept()?;
        stream.set_read_timeout(Some(self.timeout))?;
        stream.set_write_timeout(Some(self.timeout))?;
        if peer_uid(&stream)? != self.allowed_uid {
            return Err(HelperError::PeerRejected);
        }
        self.handle_stream(stream, backend, now_ms)
    }

    fn handle_stream(
        &mut self,
        mut stream: UnixStream,
        backend: &mut dyn HelperBackend,
        now_ms: u64,
    ) -> Result<HelperAudit, HelperError> {
        let frame = read_frame(&mut stream)?;
        let request: HelperRequest = serde_json::from_slice(&frame)?;
        request.validate()?;
        let operation = OperationId::parse(&request.authorization.operation_id)
            .ok_or(HelperError::InvalidField("operation_id"))?;
        if let Some(prepare) = self.prepare.as_mut() {
            prepare(operation)?;
        }

        let response = match self.authorize_and_execute(&request, backend, now_ms) {
            Ok((result, verification)) => HelperResponse {
                schema_version: HELPER_SCHEMA_VERSION,
                request_id: request.request_id.clone(),
                status: HelperStatus::Completed,
                result: Some(result),
                verification,
                error_code: None,
            },
            Err(error) => HelperResponse {
                schema_version: HELPER_SCHEMA_VERSION,
                request_id: request.request_id.clone(),
                status: HelperStatus::Denied,
                result: None,
                verification: VerificationOutcome::NotRequested,
                error_code: Some(error.code().to_owned()),
            },
        };
        write_frame(&mut stream, &response)?;
        let audit = HelperAudit {
            request_id: response.request_id.clone(),
            operation_id: request.authorization.operation_id.clone(),
            status: response.status,
            verification: response.verification,
            error_code: response.error_code.clone(),
        };
        if let Some(sink) = self.audit_sink.as_mut() {
            sink.record(&audit, now_ms)?;
        }
        Ok(audit)
    }

    fn authorize_and_execute(
        &mut self,
        request: &HelperRequest,
        backend: &mut dyn HelperBackend,
        now_ms: u64,
    ) -> Result<(OperationResult, VerificationOutcome), HelperError> {
        self.verifier.verify(
            &request.grant,
            &request.authorization,
            request.approval.as_ref(),
            now_ms,
        )?;
        let actual = canonical_parameter_hash(&request.arguments)
            .map_err(|_| HelperError::ParameterHashMismatch)?;
        if actual != request.authorization.parameter_hash {
            return Err(HelperError::ParameterHashMismatch);
        }
        let operation = OperationId::parse(&request.authorization.operation_id)
            .ok_or(HelperError::InvalidField("operation_id"))?;
        let result = backend.execute(&request.request_id, operation, &request.arguments, now_ms)?;
        let verification = backend.verify(request, &result);
        Ok((result, verification))
    }
}

impl Drop for HelperServer {
    fn drop(&mut self) {
        if let Some(path) = &self.socket_path {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Send one request to a helper socket and read one response.
pub fn call_helper(
    socket_path: impl AsRef<Path>,
    request: &HelperRequest,
    timeout: Duration,
) -> Result<HelperResponse, HelperError> {
    request.validate()?;
    let mut stream = UnixStream::connect(socket_path.as_ref())
        .map_err(|error| HelperError::Unavailable(error.to_string()))?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    write_frame(&mut stream, request)?;
    let frame = read_frame(&mut stream)?;
    let response: HelperResponse = serde_json::from_slice(&frame)?;
    response.validate()?;
    Ok(response)
}

fn write_frame<T: Serialize>(stream: &mut UnixStream, value: &T) -> Result<(), HelperError> {
    let frame = serde_json::to_vec(value)?;
    if frame.len() > MAX_HELPER_FRAME_BYTES {
        return Err(HelperError::FrameTooLarge(frame.len()));
    }
    let length = u32::try_from(frame.len()).map_err(|_| HelperError::FrameTooLarge(frame.len()))?;
    stream.write_all(&length.to_be_bytes())?;
    stream.write_all(&frame)?;
    stream.flush()?;
    Ok(())
}

fn read_frame(stream: &mut UnixStream) -> Result<Vec<u8>, HelperError> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header)?;
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 || length > MAX_HELPER_FRAME_BYTES {
        return Err(HelperError::FrameTooLarge(length));
    }
    let mut frame = vec![0u8; length];
    stream.read_exact(&mut frame)?;
    Ok(frame)
}

fn peer_uid(stream: &UnixStream) -> Result<u32, HelperError> {
    use std::os::unix::io::AsRawFd;

    let mut credentials = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut length = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: `credentials` and `length` are valid writable pointers of the
    // expected size, and the stream fd remains open for the call.
    let result = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut credentials as *mut libc::ucred).cast(),
            &mut length,
        )
    };
    if result != 0 {
        return Err(HelperError::Io(std::io::Error::last_os_error()));
    }
    Ok(credentials.uid)
}

fn validate_id(value: &str) -> Result<(), HelperError> {
    if value.trim().is_empty()
        || value.chars().count() > MAX_HELPER_ID_CHARS
        || value.chars().any(char::is_control)
    {
        return Err(HelperError::InvalidField("request_id"));
    }
    Ok(())
}

fn validate_code(value: &str) -> Result<(), HelperError> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(HelperError::InvalidField("error_code"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{
        Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet, TrustedKey,
    };
    use agent_protocol::{OperationStatus, PolicyDecision, PolicyDecisionKind, RiskClass};
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    const NOW: u64 = 1_700_000_000_000;
    const HASH: &str = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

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
                "agent-helper-test-{}-{}-{}",
                std::process::id(),
                nanos,
                unique
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self { path }
        }

        fn socket(&self) -> PathBuf {
            self.path.join("helper.sock")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    struct FakeBackend {
        calls: usize,
        verification: VerificationOutcome,
        fail: bool,
    }

    impl FakeBackend {
        fn new(verification: VerificationOutcome) -> Self {
            Self {
                calls: 0,
                verification,
                fail: false,
            }
        }
    }

    impl HelperBackend for FakeBackend {
        fn execute(
            &mut self,
            request_id: &str,
            operation: OperationId,
            _arguments: &Value,
            now_ms: u64,
        ) -> Result<OperationResult, HelperError> {
            self.calls += 1;
            if self.fail {
                return Err(HelperError::Backend("synthetic"));
            }
            Ok(OperationResult {
                request_id: request_id.to_owned(),
                operation_id: operation.as_str().to_owned(),
                operation_version: operation.spec().version,
                status: OperationStatus::Ok,
                policy: PolicyDecision {
                    decision: PolicyDecisionKind::Allow,
                    policy_version: "helper-test-v1".to_owned(),
                    reason: "helper_test".to_owned(),
                    risk_class: Some(RiskClass::R0),
                },
                observed_at_unix_ms: now_ms,
                duration_ms: 1,
                data: Some(json!({"verified": true})),
                truncated: false,
                error: None,
            })
        }

        fn verify(
            &mut self,
            _request: &HelperRequest,
            _result: &OperationResult,
        ) -> VerificationOutcome {
            self.verification
        }
    }

    fn material() -> (HelperRequest, TrustedKey) {
        let authorization = AuthorizationRequest::new(
            "tenant-a",
            "host-1",
            "prod",
            "agent-1",
            "job-1",
            "host.cpu.inspect",
            1,
            HASH,
            1,
        )
        .expect("authorization");
        let policy = PolicySet::new(
            1,
            vec![
                PolicyRule::new(
                    "tenant-a",
                    "prod",
                    "host.cpu.inspect",
                    1,
                    PolicyEffect::Allow,
                )
                .expect("rule"),
            ],
        )
        .expect("policy");
        let issuer = GrantIssuer::from_seed("key-1", [4u8; 32]).expect("issuer");
        let trusted = TrustedKey::new(issuer.key_id(), issuer.public_key_hex()).expect("trusted");
        let authorizer = Authorizer::new(policy, issuer);
        let grant = authorizer
            .authorize(&authorization, None, NOW, 60_000)
            .expect("grant");
        (
            HelperRequest {
                schema_version: HELPER_SCHEMA_VERSION,
                request_id: "req-1".to_owned(),
                authorization,
                grant,
                approval: None,
                arguments: json!({}),
                requested_at_unix_ms: NOW,
            },
            trusted,
        )
    }

    fn current_uid() -> u32 {
        // SAFETY: `getuid` has no preconditions and cannot fail.
        unsafe { libc::getuid() }
    }

    #[test]
    fn a_valid_grant_executes_and_verifies_once() {
        let dir = TempDir::new();
        let (request, trusted) = material();
        let mut server =
            HelperServer::bind(dir.socket(), current_uid(), GrantVerifier::new(trusted))
                .expect("bind");
        let mut backend = FakeBackend::new(VerificationOutcome::Verified);

        let socket = server.socket_path().expect("bound socket").to_path_buf();
        let client_request = request.clone();
        let client = std::thread::spawn(move || {
            call_helper(&socket, &client_request, Duration::from_secs(2))
        });
        let audit = server
            .accept_and_serve(&mut backend, NOW + 1)
            .expect("serve");
        let response = client.join().expect("join").expect("call");

        assert_eq!(audit.status, HelperStatus::Completed);
        assert_eq!(audit.verification, VerificationOutcome::Verified);
        assert_eq!(audit.operation_id, "host.cpu.inspect");
        assert_eq!(backend.calls, 1);
        assert_eq!(response.status, HelperStatus::Completed);
        assert_eq!(response.verification, VerificationOutcome::Verified);
        assert_eq!(response.request_id, "req-1");
        assert!(response.result.is_some());
        assert_eq!(response.error_code, None);
    }

    #[test]
    fn a_peer_with_a_different_uid_is_rejected_before_any_request_is_read() {
        let dir = TempDir::new();
        let (request, trusted) = material();
        // The helper runs as root in production and accepts only the agent UID.
        // Here the client is this test process, so requiring a different UID
        // proves the SO_PEERCRED check rejects it.
        let other_uid = current_uid().wrapping_add(1);
        let mut server =
            HelperServer::bind(dir.socket(), other_uid, GrantVerifier::new(trusted))
                .expect("bind");
        let mut backend = FakeBackend::new(VerificationOutcome::Verified);

        let socket = server.socket_path().expect("bound socket").to_path_buf();
        let client =
            std::thread::spawn(move || call_helper(&socket, &request, Duration::from_secs(2)));
        let error = server
            .accept_and_serve(&mut backend, NOW + 1)
            .expect_err("peer rejected");
        assert!(matches!(error, HelperError::PeerRejected));
        assert_eq!(error.code(), "helper_peer_rejected");
        // The server closes the connection without reading a request, so the
        // client sees an I/O failure and the backend never runs.
        assert!(client.join().expect("join").is_err());
        assert_eq!(backend.calls, 0);
    }

    #[test]
    fn a_parameter_mismatch_is_denied_before_the_backend_runs() {
        let dir = TempDir::new();
        let (mut request, trusted) = material();
        request.arguments = json!({"unexpected": true});
        let mut server =
            HelperServer::bind(dir.socket(), current_uid(), GrantVerifier::new(trusted))
                .expect("bind");
        let mut backend = FakeBackend::new(VerificationOutcome::Verified);

        let socket = server.socket_path().expect("bound socket").to_path_buf();
        let client_request = request.clone();
        let client = std::thread::spawn(move || {
            call_helper(&socket, &client_request, Duration::from_secs(2))
        });
        let audit = server
            .accept_and_serve(&mut backend, NOW + 1)
            .expect("serve");
        let response = client.join().expect("join").expect("call");
        assert_eq!(audit.status, HelperStatus::Denied);
        assert_eq!(
            response.error_code.as_deref(),
            Some("helper_parameter_hash_mismatch")
        );
        assert_eq!(backend.calls, 0);
    }

    #[test]
    fn a_replayed_grant_is_denied_on_the_second_use() {
        let dir = TempDir::new();
        let (request, trusted) = material();
        let socket_path = dir.socket();
        let mut server =
            HelperServer::bind(&socket_path, current_uid(), GrantVerifier::new(trusted))
                .expect("bind");
        let mut backend = FakeBackend::new(VerificationOutcome::Verified);

        let mut responses = Vec::new();
        for _ in 0..2 {
            let socket = server.socket_path().expect("bound socket").to_path_buf();
            let client_request = request.clone();
            let client = std::thread::spawn(move || {
                call_helper(&socket, &client_request, Duration::from_secs(2))
            });
            server
                .accept_and_serve(&mut backend, NOW + 2)
                .expect("serve");
            responses.push(client.join().expect("join").expect("call"));
        }
        assert_eq!(responses[0].status, HelperStatus::Completed);
        assert_eq!(responses[1].status, HelperStatus::Denied);
        assert_eq!(
            responses[1].error_code.as_deref(),
            Some("authorization_replayed_grant")
        );
        assert_eq!(backend.calls, 1);
    }

    #[test]
    fn a_wrong_peer_uid_is_rejected() {
        let dir = TempDir::new();
        let (request, trusted) = material();
        let mut server = HelperServer::bind(
            dir.socket(),
            current_uid().wrapping_add(1),
            GrantVerifier::new(trusted),
        )
        .expect("bind");
        let mut backend = FakeBackend::new(VerificationOutcome::Verified);

        let socket = server.socket_path().expect("bound socket").to_path_buf();
        let client =
            std::thread::spawn(move || call_helper(&socket, &request, Duration::from_secs(2)));
        let error = server
            .accept_and_serve(&mut backend, NOW + 1)
            .expect_err("peer rejected");
        assert!(matches!(error, HelperError::PeerRejected));
        assert!(client.join().expect("join").is_err());
        assert_eq!(backend.calls, 0);
    }

    #[test]
    fn an_oversized_frame_is_rejected_without_dispatch() {
        let dir = TempDir::new();
        let (_request, trusted) = material();
        let mut server =
            HelperServer::bind(dir.socket(), current_uid(), GrantVerifier::new(trusted))
                .expect("bind");
        let mut backend = FakeBackend::new(VerificationOutcome::Verified);
        let socket = server.socket_path().expect("bound socket").to_path_buf();
        let writer = std::thread::spawn(move || {
            let mut stream = UnixStream::connect(socket).expect("connect");
            stream
                .write_all(
                    &(u32::try_from(MAX_HELPER_FRAME_BYTES + 1).expect("length")).to_be_bytes(),
                )
                .expect("write length");
        });
        let error = server
            .accept_and_serve(&mut backend, NOW + 1)
            .expect_err("too large");
        assert!(matches!(error, HelperError::FrameTooLarge(_)));
        writer.join().expect("join");
        assert_eq!(backend.calls, 0);
    }

    #[test]
    fn response_validation_requires_a_result_for_completed() {
        let response = HelperResponse {
            schema_version: HELPER_SCHEMA_VERSION,
            request_id: "req-1".to_owned(),
            status: HelperStatus::Completed,
            result: None,
            verification: VerificationOutcome::Verified,
            error_code: None,
        };
        assert!(matches!(
            response.validate(),
            Err(HelperError::InvalidField("result"))
        ));
    }

    #[test]
    fn backend_errors_are_reported_as_denied() {
        let dir = TempDir::new();
        let (request, trusted) = material();
        let mut server =
            HelperServer::bind(dir.socket(), current_uid(), GrantVerifier::new(trusted))
                .expect("bind");
        let mut backend = FakeBackend::new(VerificationOutcome::NotRequested);
        backend.fail = true;
        let socket = server.socket_path().expect("bound socket").to_path_buf();
        let client =
            std::thread::spawn(move || call_helper(&socket, &request, Duration::from_secs(2)));
        let audit = server
            .accept_and_serve(&mut backend, NOW + 1)
            .expect("serve");
        let response = client.join().expect("join").expect("call");
        assert_eq!(audit.status, HelperStatus::Denied);
        assert_eq!(
            response.error_code.as_deref(),
            Some("helper_backend_failed")
        );
        assert!(response.result.is_none());
    }

    #[test]
    fn audit_records_are_durable_and_secret_free() {
        let dir = TempDir::new();
        let audit_path = dir.path.join("helper-audit.jsonl");
        let (request, trusted) = material();
        let sink = FileAuditSink::open(&audit_path).expect("sink");
        let mut server =
            HelperServer::bind(dir.socket(), current_uid(), GrantVerifier::new(trusted))
                .expect("bind")
                .with_audit_sink(Box::new(sink));
        let mut backend = FakeBackend::new(VerificationOutcome::Verified);

        let mut responses = Vec::new();
        for _ in 0..2 {
            let socket = server.socket_path().expect("bound socket").to_path_buf();
            let client_request = request.clone();
            let client = std::thread::spawn(move || {
                call_helper(&socket, &client_request, Duration::from_secs(2))
            });
            server
                .accept_and_serve(&mut backend, NOW + 3)
                .expect("serve");
            responses.push(client.join().expect("join").expect("call"));
        }
        assert_eq!(responses[0].status, HelperStatus::Completed);
        assert_eq!(responses[1].status, HelperStatus::Denied);

        let written = std::fs::read_to_string(&audit_path).expect("audit file");
        let lines: Vec<&str> = written.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(written.contains("\"operation_id\":\"host.cpu.inspect\""));
        assert!(written.contains("authorization_replayed_grant"));
        // No grant, argument, approval, or output material is persisted.
        assert!(!written.contains("grant-"));
        assert!(!written.contains("arguments"));
        assert!(!written.contains("\"data\""));
        assert!(!written.contains(&request.grant.binding.nonce));

        let reopened = FileAuditSink::open(&audit_path).expect("reopen");
        assert_eq!(reopened.record_count(), 2);
    }

    #[test]
    fn audit_hash_chain_detects_edits_and_deletions() {
        let dir = TempDir::new();
        let audit_path = dir.path.join("chain.jsonl");
        {
            let mut sink = FileAuditSink::open(&audit_path).expect("sink");
            for index in 0..3 {
                sink.record(
                    &HelperAudit {
                        request_id: format!("req-{index}"),
                        operation_id: "host.cpu.inspect".to_owned(),
                        status: HelperStatus::Completed,
                        verification: VerificationOutcome::Verified,
                        error_code: None,
                    },
                    1_000 + index,
                )
                .expect("record");
            }
        }
        let original = std::fs::read_to_string(&audit_path).expect("audit");
        let lines: Vec<&str> = original.lines().collect();
        assert_eq!(lines.len(), 3);
        for line in &lines {
            let entry: serde_json::Value = serde_json::from_str(line).expect("json");
            assert_eq!(entry["schema_version"], 2);
            assert_eq!(entry["hash"].as_str().map(str::len), Some(64));
        }
        assert!(FileAuditSink::open(&audit_path).is_ok());

        // Editing a stored field breaks the chain.
        let mut edited: serde_json::Value = serde_json::from_str(lines[1]).expect("json");
        edited["audit"]["status"] = serde_json::json!("denied");
        let tampered = format!("{}\n{}\n{}\n", lines[0], edited, lines[2]);
        std::fs::write(&audit_path, tampered).expect("write");
        assert_eq!(
            FileAuditSink::open(&audit_path)
                .expect_err("tampered")
                .code(),
            "helper_invalid_field"
        );

        // Removing a middle record breaks the sequence and the previous hash.
        std::fs::write(&audit_path, format!("{}\n{}\n", lines[0], lines[2])).expect("write");
        assert_eq!(
            FileAuditSink::open(&audit_path)
                .expect_err("reordered")
                .code(),
            "helper_invalid_field"
        );
        std::fs::write(&audit_path, original).expect("restore");
        assert_eq!(
            FileAuditSink::open(&audit_path)
                .expect("restored")
                .record_count(),
            3
        );
    }

    #[test]
    fn a_torn_audit_tail_is_truncated_and_a_corrupt_record_fails_closed() {
        let dir = TempDir::new();
        let audit_path = dir.path.join("audit.jsonl");
        std::fs::write(&audit_path, b"{\"schema_version\":1,").expect("partial");
        let sink = FileAuditSink::open(&audit_path).expect("truncates torn tail");
        assert_eq!(sink.record_count(), 0);
        drop(sink);

        std::fs::write(&audit_path, b"not json\n").expect("corrupt");
        let error = FileAuditSink::open(&audit_path).expect_err("fails closed");
        assert_eq!(error.code(), "helper_invalid_field");
    }

    struct FailingSink;

    impl HelperAuditSink for FailingSink {
        fn record(&mut self, _audit: &HelperAudit, _now_ms: u64) -> Result<(), HelperError> {
            Err(HelperError::InvalidField("audit_sink"))
        }
    }

    #[test]
    fn a_sink_failure_is_returned_instead_of_dropped() {
        let dir = TempDir::new();
        let (request, trusted) = material();
        let mut server =
            HelperServer::bind(dir.socket(), current_uid(), GrantVerifier::new(trusted))
                .expect("bind")
                .with_audit_sink(Box::new(FailingSink));
        let mut backend = FakeBackend::new(VerificationOutcome::Verified);
        let socket = server.socket_path().expect("bound socket").to_path_buf();
        let client =
            std::thread::spawn(move || call_helper(&socket, &request, Duration::from_secs(2)));
        let error = server
            .accept_and_serve(&mut backend, NOW + 4)
            .expect_err("sink failure");
        assert_eq!(error.code(), "helper_invalid_field");
        let _ = client.join().expect("join");
    }
}
