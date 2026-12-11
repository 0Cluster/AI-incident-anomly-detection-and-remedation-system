//! MCP-style gateway for remote control-plane operations.
//!
//! The gateway speaks versioned JSON-RPC 2.0 over line-delimited JSON. It is a
//! thin, allowlisted adapter over `agent_control_api`: the model can ask for
//! policy decisions, job submission, dispatch planning, status, and explicit
//! reconciliation, but it cannot set the tenant or the API token, and there is
//! no tool for arbitrary shell, SQL, paths, or approval minting.
//!
//! This is not the Day 12 Java Platform MCP server and does not execute local
//! host diagnostics. It exposes control-plane operations over the authenticated
//! gRPC API. Approvals must be supplied as externally signed JSON; the gateway
//! never issues one itself.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use agent_observability::{EventCategory, EventOutcome, Recorder, now_unix_ms};

use agent_control_api::v1::{self, control_api_client::ControlApiClient};
use agent_redaction::Redactor;
use serde_json::{Map, Value, json};
use tonic::transport::Channel;
use tonic::{Request, Status};

pub mod resources;

pub const MCP_PROTOCOL_VERSION: &str = "2025-06-18";
pub const SERVER_NAME: &str = "agent-control-mcp";
pub const SERVER_VERSION: &str = "1.0.0";

pub const TOOLS: &[&str] = &[
    "control.evaluate",
    "control.submit",
    "control.prepare_dispatch",
    "control.dispatch",
    "control.get_job",
    "control.reconcile",
    "control.record_result",
    "control.cancel",
    "services.list",
    "services.get",
    "services.inspect",
    "services.metrics",
    "services.logs",
    "services.health",
    "services.check_health",
    "services.anomalies",
    "hosts.list",
    "hosts.get",
];

#[derive(Debug, thiserror::Error)]
pub enum McpError {
    #[error("invalid JSON-RPC request: {0}")]
    InvalidRequest(&'static str),
    #[error("unknown method: {0}")]
    UnknownMethod(String),
    #[error("unknown tool: {0}")]
    UnknownTool(String),
    #[error("invalid arguments: {0}")]
    InvalidArguments(&'static str),
    #[error("control API failed: {0}")]
    Control(String),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("tool audit failed: {0}")]
    Audit(String),
}

impl McpError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "mcp_invalid_request",
            Self::UnknownMethod(_) => "mcp_unknown_method",
            Self::UnknownTool(_) => "mcp_unknown_tool",
            Self::InvalidArguments(field) => field,
            Self::Control(_) => "mcp_control_error",
            Self::Json(_) => "mcp_json_error",
            Self::Audit(_) => "mcp_audit_failed",
        }
    }

    fn jsonrpc_code(&self) -> i64 {
        match self {
            Self::UnknownMethod(_) => -32601,
            Self::UnknownTool(_) | Self::InvalidArguments(_) | Self::InvalidRequest(_) => -32602,
            _ => -32000,
        }
    }
}

/// One secret-free tool-invocation audit record. Arguments, results, and
/// credentials are deliberately absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolAudit {
    pub tool: String,
    pub tenant: String,
    pub duration_ms: u64,
    pub outcome: &'static str,
    pub result_code: String,
    pub recorded_at_unix_ms: u64,
}

impl ToolAudit {
    fn validate(&self) -> Result<(), String> {
        if self.tool.is_empty()
            || self.tool.chars().count() > 128
            || self.tenant.is_empty()
            || self.tenant.chars().count() > 128
            || self.result_code.chars().count() > 128
            || !matches!(self.outcome, "ok" | "error")
        {
            return Err("audit_field_invalid".to_owned());
        }
        Ok(())
    }
}

/// Durable audit boundary. A sink failure fails the tool call instead of
/// silently dropping the record.
pub trait ToolAuditSink: Send + Sync {
    fn record(&self, audit: &ToolAudit) -> Result<(), String>;
}

const AUDIT_SCHEMA_VERSION: u32 = 1;
const MAX_AUDIT_RECORDS: u64 = 1_000_000;
const GENESIS_AUDIT_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

struct AuditState {
    file: File,
    seq: u64,
    prev_hash: String,
}

/// Append-only hash-chained JSONL audit sink. Opening replays and verifies the
/// chain, truncates a torn tail, and fails closed on any invalid record.
pub struct FileToolAuditSink {
    path: PathBuf,
    state: Mutex<AuditState>,
}

impl std::fmt::Debug for FileToolAuditSink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FileToolAuditSink")
            .field("path", &self.path)
            .finish()
    }
}

impl FileToolAuditSink {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .map_err(|error| error.to_string())?;
        let mut seq = 0u64;
        let mut prev_hash = GENESIS_AUDIT_HASH.to_owned();
        let mut reader = BufReader::new(file.try_clone().map_err(|error| error.to_string())?);
        loop {
            let mut line = String::new();
            let read = reader
                .read_line(&mut line)
                .map_err(|error| error.to_string())?;
            if read == 0 {
                break;
            }
            if !line.ends_with('\n') {
                let position = reader
                    .stream_position()
                    .map_err(|error| error.to_string())?;
                file.set_len(position.saturating_sub(read as u64))
                    .map_err(|error| error.to_string())?;
                break;
            }
            let entry: Value =
                serde_json::from_str(&line).map_err(|_| "audit_record".to_owned())?;
            if entry.get("schema_version").and_then(Value::as_u64)
                != Some(AUDIT_SCHEMA_VERSION as u64)
                || entry.get("seq").and_then(Value::as_u64) != Some(seq)
                || entry.get("prev_hash").and_then(Value::as_str) != Some(prev_hash.as_str())
            {
                return Err("audit_record".to_owned());
            }
            let expected = compute_audit_hash(seq, &prev_hash, &entry);
            if entry.get("hash").and_then(Value::as_str) != Some(expected.as_str()) {
                return Err("audit_record".to_owned());
            }
            prev_hash = expected;
            seq += 1;
        }
        file.seek(SeekFrom::End(0))
            .map_err(|error| error.to_string())?;
        Ok(Self {
            path,
            state: Mutex::new(AuditState {
                file,
                seq,
                prev_hash,
            }),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn record_count(&self) -> u64 {
        self.state.lock().map(|state| state.seq).unwrap_or(0)
    }
}

impl ToolAuditSink for FileToolAuditSink {
    fn record(&self, audit: &ToolAudit) -> Result<(), String> {
        audit.validate()?;
        let mut state = self.state.lock().map_err(|_| "audit_locked".to_owned())?;
        if state.seq >= MAX_AUDIT_RECORDS {
            return Err("audit_full".to_owned());
        }
        let mut entry = serde_json::json!({
            "schema_version": AUDIT_SCHEMA_VERSION,
            "seq": state.seq,
            "recorded_at_unix_ms": audit.recorded_at_unix_ms,
            "tool": audit.tool,
            "tenant": audit.tenant,
            "duration_ms": audit.duration_ms,
            "outcome": audit.outcome,
            "result_code": audit.result_code,
            "prev_hash": state.prev_hash,
        });
        let hash = compute_audit_hash(state.seq, &state.prev_hash, &entry);
        entry["hash"] = serde_json::json!(hash);
        let mut line = serde_json::to_vec(&entry).map_err(|error| error.to_string())?;
        if line.len() > 4_096 {
            return Err("audit_record_too_large".to_owned());
        }
        line.push(b'\n');
        state
            .file
            .seek(SeekFrom::End(0))
            .map_err(|error| error.to_string())?;
        state
            .file
            .write_all(&line)
            .map_err(|error| error.to_string())?;
        state.file.flush().map_err(|error| error.to_string())?;
        state.file.sync_data().map_err(|error| error.to_string())?;
        state.seq += 1;
        state.prev_hash = hash;
        Ok(())
    }
}

fn compute_audit_hash(seq: u64, prev_hash: &str, entry: &Value) -> String {
    let canonical = serde_json::json!([
        AUDIT_SCHEMA_VERSION,
        seq,
        entry.get("recorded_at_unix_ms").and_then(Value::as_u64),
        prev_hash,
        entry.get("tool").and_then(Value::as_str),
        entry.get("tenant").and_then(Value::as_str),
        entry.get("duration_ms").and_then(Value::as_u64),
        entry.get("outcome").and_then(Value::as_str),
        entry.get("result_code").and_then(Value::as_str),
    ]);
    use sha2::Digest as _;
    let digest = sha2::Sha256::digest(
        serde_json::to_vec(&canonical)
            .unwrap_or_default()
            .as_slice(),
    );
    let mut output = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

pub struct McpGateway {
    client: tokio::sync::Mutex<ControlApiClient<Channel>>,
    token: String,
    tenant: String,
    redactor: Redactor,
    recorder: Option<Arc<Recorder>>,
    audit_sink: Option<Arc<dyn ToolAuditSink>>,
}

impl McpGateway {
    /// The bearer token and tenant are fixed at construction. A tool caller
    /// cannot override either; the API server also checks the body tenant.
    pub fn new(
        client: ControlApiClient<Channel>,
        token: impl Into<String>,
        tenant: impl Into<String>,
    ) -> Self {
        Self {
            client: tokio::sync::Mutex::new(client),
            token: token.into(),
            tenant: tenant.into(),
            redactor: Redactor::new(),
            recorder: None,
            audit_sink: None,
        }
    }

    /// Attach a bounded, redacting recorder for tool-call telemetry.
    pub fn with_recorder(mut self, recorder: Arc<Recorder>) -> Self {
        self.recorder = Some(recorder);
        self
    }

    /// Attach a durable tool-invocation audit sink.
    pub fn with_audit_sink(mut self, sink: Arc<dyn ToolAuditSink>) -> Self {
        self.audit_sink = Some(sink);
        self
    }

    /// Handle one line of JSON-RPC and return one line of JSON-RPC.
    pub async fn handle_line(&self, line: &str) -> String {
        let started = now_unix_ms();
        let parsed: Result<Value, _> = serde_json::from_str(line);
        let id = parsed
            .as_ref()
            .ok()
            .and_then(|value| value.get("id"))
            .cloned()
            .unwrap_or(Value::Null);
        let tool_name = parsed
            .as_ref()
            .ok()
            .and_then(|value| value.get("method").and_then(Value::as_str))
            .filter(|method| *method == "tools/call")
            .and_then(|_| {
                parsed
                    .as_ref()
                    .ok()
                    .and_then(|value| value.get("params"))
                    .and_then(|params| params.get("name"))
                    .and_then(Value::as_str)
            })
            .map(str::to_owned);
        let response = match parsed {
            Err(error) => error_response(&id, &McpError::Json(error)),
            Ok(request) => match self.handle_request(&request).await {
                Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
                Err(error) => error_response(&id, &error),
            },
        };
        if let Some(tool) = tool_name {
            self.record_tool(&tool, &response, started);
            if let Some(sink) = &self.audit_sink {
                let audit = ToolAudit {
                    tool: tool.clone(),
                    tenant: self.tenant.clone(),
                    duration_ms: now_unix_ms().saturating_sub(started),
                    outcome: if response.get("error").is_some() {
                        "error"
                    } else {
                        "ok"
                    },
                    result_code: response
                        .get("error")
                        .and_then(|error| error.get("message"))
                        .and_then(Value::as_str)
                        .unwrap_or("tool_ok")
                        .chars()
                        .take(128)
                        .collect(),
                    recorded_at_unix_ms: now_unix_ms(),
                };
                if let Err(error) = sink.record(&audit) {
                    return error_response(&id, &McpError::Audit(error)).to_string();
                }
            }
        }
        response.to_string()
    }

    fn record_tool(&self, tool: &str, response: &Value, started: u64) {
        if let Some(recorder) = &self.recorder {
            let denied = response.get("error").is_some();
            let outcome = if denied {
                EventOutcome::Denied
            } else {
                EventOutcome::Accepted
            };
            let code = response
                .get("error")
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("tool_ok")
                .to_owned();
            let _ = recorder.record(
                EventCategory::Gateway,
                outcome,
                tool.to_owned(),
                Map::from_iter([
                    ("tool".to_owned(), json!(tool)),
                    (
                        "duration_ms".to_owned(),
                        json!(now_unix_ms().saturating_sub(started)),
                    ),
                    ("result_code".to_owned(), json!(code)),
                ]),
            );
        }
    }

    async fn handle_request(&self, request: &Value) -> Result<Value, McpError> {
        if request.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            return Err(McpError::InvalidRequest("jsonrpc_version"));
        }
        let method = request
            .get("method")
            .and_then(Value::as_str)
            .ok_or(McpError::InvalidRequest("method"))?;
        let params = request.get("params").cloned().unwrap_or_else(|| json!({}));
        match method {
            "initialize" => Ok(json!({
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {"tools": {}, "resources": {}, "prompts": {}},
                "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION}
            })),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({"tools": tool_definitions()})),
            "tools/call" => self.call_tool(params).await,
            "resources/list" => Ok(json!({"resources": resources::resource_definitions()})),
            "resources/read" => {
                let uri = params
                    .get("uri")
                    .and_then(Value::as_str)
                    .ok_or(McpError::InvalidRequest("uri"))?;
                resources::read_resource(uri).map_err(McpError::InvalidArguments)
            }
            "prompts/list" => Ok(json!({"prompts": resources::prompt_definitions()})),
            "prompts/get" => {
                let name = params
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or(McpError::InvalidRequest("name"))?;
                let arguments = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                resources::get_prompt(name, &arguments).map_err(McpError::InvalidArguments)
            }
            other => Err(McpError::UnknownMethod(other.to_owned())),
        }
    }

    async fn call_tool(&self, params: Value) -> Result<Value, McpError> {
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .ok_or(McpError::InvalidRequest("tool_name"))?;
        if !TOOLS.contains(&name) {
            return Err(McpError::UnknownTool(name.to_owned()));
        }
        let arguments = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if !arguments.is_object() {
            return Err(McpError::InvalidArguments("arguments"));
        }
        let tool_result = self.invoke(name, &arguments).await?;
        // Diagnostic and result payloads are untrusted. Redact before they can
        // reach a model, a trace, or a log.
        let redacted = self.redactor.redact_json(&tool_result);
        Ok(json!({
            "content": [{"type": "text", "text": redacted.to_string()}],
            "isError": false
        }))
    }

    fn authed<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", self.token)
                .parse()
                .expect("valid metadata value"),
        );
        request
    }

    fn identity(&self, arguments: &Map<String, Value>) -> Result<v1::JobIdentity, McpError> {
        if let Some(tenant) = arguments.get("tenant_id").and_then(Value::as_str)
            && tenant != self.tenant
        {
            return Err(McpError::InvalidArguments("tenant_id"));
        }
        let required = |field: &str| -> Result<String, McpError> {
            arguments
                .get(field)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or(McpError::InvalidArguments("missing_field"))
        };
        let number = |field: &str| -> Result<u32, McpError> {
            arguments
                .get(field)
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())
                .ok_or(McpError::InvalidArguments("missing_field"))
        };
        Ok(v1::JobIdentity {
            api_version: 1,
            tenant_id: self.tenant.clone(),
            host_id: required("host_id")?,
            agent_id: required("agent_id")?,
            job_id: required("job_id")?,
            operation_id: required("operation_id")?,
            operation_version: number("operation_version")?,
            parameter_hash: required("parameter_hash")?,
            playbook_version: number("playbook_version")?,
        })
    }

    fn now_ms(arguments: &Map<String, Value>) -> u64 {
        arguments
            .get("now_ms")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_millis() as u64)
                    .unwrap_or(0)
            })
    }

    fn text(arguments: &Map<String, Value>, field: &str) -> Option<String> {
        arguments
            .get(field)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    }

    /// Optional non-negative integer argument; absent/null is `None`.
    fn uint(arguments: &Map<String, Value>, field: &'static str) -> Result<Option<u64>, McpError> {
        match arguments.get(field) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => value
                .as_u64()
                .map(Some)
                .ok_or(McpError::InvalidArguments(field)),
        }
    }

    async fn invoke(&self, name: &str, arguments: &Value) -> Result<Value, McpError> {
        let args = arguments
            .as_object()
            .ok_or(McpError::InvalidArguments("arguments"))?;
        let mut client = self.client.lock().await;
        match name {
            "control.evaluate" => {
                let job = self.identity(args)?;
                let response = client
                    .evaluate(self.authed(v1::EvaluateRequest {
                        api_version: 1,
                        job: Some(job),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                Ok(json!({
                    "effect": response.effect,
                    "policy_version": response.policy_version,
                    "reason_code": response.reason_code
                }))
            }
            "control.submit" => {
                let job = self.identity(args)?;
                let approval_json = match args.get("approval") {
                    None | Some(Value::Null) => Vec::new(),
                    Some(value) => serde_json::to_vec(value)?,
                };
                let response = client
                    .submit(
                        self.authed(v1::SubmitRequest {
                            api_version: 1,
                            job: Some(job),
                            ttl_ms: args
                                .get("ttl_ms")
                                .and_then(Value::as_u64)
                                .ok_or(McpError::InvalidArguments("ttl_ms"))?,
                            now_ms: Self::now_ms(args),
                            approval_json,
                        }),
                    )
                    .await
                    .map_err(status_error)?
                    .into_inner();
                Ok(json!({
                    "job": response.job.map(|job| job_view_json(&job)),
                    "grant_nonce": response.grant_nonce,
                    "authorization_hex": hex_encode(&response.authorization_json)
                }))
            }
            "control.prepare_dispatch" => {
                let response = client
                    .prepare_dispatch(self.authed(v1::PrepareDispatchRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let plans: Vec<Value> = response
                    .plans
                    .iter()
                    .map(|plan| {
                        json!({
                            "job_id": plan.job_id,
                            "operation_id": plan.operation_id,
                            "operation_version": plan.operation_version,
                            "playbook_version": plan.playbook_version,
                            "expires_at_unix_ms": plan.expires_at_unix_ms,
                            "authorization_hex": hex_encode(&plan.authorization_json)
                        })
                    })
                    .collect();
                Ok(json!({"plans": plans}))
            }
            "control.dispatch" => {
                let session_id = Self::text(args, "session_id")
                    .ok_or(McpError::InvalidArguments("session_id"))?;
                let response = client
                    .dispatch(self.authed(v1::DispatchRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        session_id,
                        now_ms: Self::now_ms(args),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let outcomes: Vec<Value> = response
                    .outcomes
                    .iter()
                    .map(|outcome| {
                        json!({
                            "job_id": outcome.job_id,
                            "status": outcome.status,
                            "uncertain": outcome.uncertain
                        })
                    })
                    .collect();
                Ok(json!({"outcomes": outcomes}))
            }
            "hosts.list" => {
                let response = client
                    .list_hosts(self.authed(v1::ListHostsRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let hosts: Vec<Value> = response.hosts.iter().map(host_view_json).collect();
                Ok(json!({"hosts": hosts}))
            }
            "hosts.get" => {
                let host_id =
                    Self::text(args, "host_id").ok_or(McpError::InvalidArguments("host_id"))?;
                let response = client
                    .get_host(self.authed(v1::GetHostRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        host_id,
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let host = response
                    .host
                    .ok_or(McpError::Control("host missing".to_owned()))?;
                Ok(host_view_json(&host))
            }
            "services.list" => {
                let response = client
                    .list_services(self.authed(v1::ListServicesRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let services: Vec<Value> =
                    response.services.iter().map(service_view_json).collect();
                Ok(json!({"services": services}))
            }
            "services.metrics" => {
                let service_id = Self::text(args, "service_id")
                    .ok_or(McpError::InvalidArguments("service_id"))?;
                // A time range or limit selects the durable journal query;
                // otherwise return the bounded newest samples from the view.
                let ranged = args.contains_key("from_unix_ms")
                    || args.contains_key("to_unix_ms")
                    || args.contains_key("limit");
                if ranged {
                    let from = Self::uint(args, "from_unix_ms")?.unwrap_or(0);
                    let to = Self::uint(args, "to_unix_ms")?.unwrap_or(0);
                    let limit = Self::uint(args, "limit")?.unwrap_or(0);
                    let response = client
                        .query_service_metrics(self.authed(v1::QueryServiceMetricsRequest {
                            api_version: 1,
                            tenant_id: self.tenant.clone(),
                            service_id: service_id.clone(),
                            from_unix_ms: from,
                            to_unix_ms: to,
                            limit: limit.min(u32::MAX as u64) as u32,
                        }))
                        .await
                        .map_err(status_error)?
                        .into_inner();
                    Ok(json!({
                        "service_id": service_id,
                        "metrics": response.metrics.iter().map(metric_view_json).collect::<Vec<_>>(),
                        "truncated": response.truncated,
                        "scanned_records": response.scanned_records
                    }))
                } else {
                    let response = client
                        .get_service(self.authed(v1::GetServiceRequest {
                            api_version: 1,
                            tenant_id: self.tenant.clone(),
                            service_id,
                        }))
                        .await
                        .map_err(status_error)?
                        .into_inner();
                    let Some(view) = response.service.as_ref() else {
                        return Err(McpError::InvalidArguments("service_id"));
                    };
                    Ok(json!({
                        "service_id": view.service_id,
                        "metrics": view.metrics.iter().map(metric_view_json).collect::<Vec<_>>()
                    }))
                }
            }
            "services.logs" => {
                let service_id = Self::text(args, "service_id")
                    .ok_or(McpError::InvalidArguments("service_id"))?;
                let limit = Self::uint(args, "limit")?.unwrap_or(0);
                let response = client
                    .query_service_logs(self.authed(v1::QueryServiceLogsRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        service_id: service_id.clone(),
                        limit: limit.min(u32::MAX as u64) as u32,
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                Ok(json!({
                    "service_id": service_id,
                    "lines": response.lines.iter().map(|line| json!({
                        "source": line.source,
                        "observed_at_unix_ms": line.observed_at_unix_ms,
                        "line": line.line,
                    })).collect::<Vec<_>>(),
                    "note": "operator-configured, redacted, bounded; untrusted evidence"
                }))
            }
            "services.health" => {
                let service_id = Self::text(args, "service_id")
                    .ok_or(McpError::InvalidArguments("service_id"))?;
                let response = client
                    .get_service(self.authed(v1::GetServiceRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        service_id,
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let Some(view) = response.service.as_ref() else {
                    return Err(McpError::InvalidArguments("service_id"));
                };
                Ok(json!({
                    "service_id": view.service_id,
                    "health": view.health.iter().map(health_view_json).collect::<Vec<_>>()
                }))
            }
            "services.anomalies" => {
                let service_id = Self::text(args, "service_id")
                    .ok_or(McpError::InvalidArguments("service_id"))?;
                let response = client
                    .get_service(self.authed(v1::GetServiceRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        service_id,
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let Some(view) = response.service.as_ref() else {
                    return Err(McpError::InvalidArguments("service_id"));
                };
                let anomalies = anomaly_scan(&view.metrics);
                Ok(json!({
                    "service_id": view.service_id,
                    "metrics_examined": view.metrics.len(),
                    "anomalies": anomalies,
                    "method": "median/absolute-deviation, bounded output"
                }))
            }
            "services.check_health" => {
                let service_id = Self::text(args, "service_id")
                    .ok_or(McpError::InvalidArguments("service_id"))?;
                let max_age_ms: u64 = args
                    .get("max_age_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(60_000)
                    .min(24 * 60 * 60 * 1_000);
                let now = Self::now_ms(args);
                let response = client
                    .get_service(self.authed(v1::GetServiceRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        service_id: service_id.clone(),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let view = response
                    .service
                    .as_ref()
                    .ok_or_else(|| McpError::Control("service_not_found".to_owned()))?;
                let checks: Vec<Value> = view
                    .health
                    .iter()
                    .map(|check| {
                        let age_ms = now.saturating_sub(check.observed_at_unix_ms);
                        let fresh = check.observed_at_unix_ms > 0 && age_ms <= max_age_ms;
                        json!({
                            "check_id": check.check_id,
                            "status": if fresh { check.status.as_str() } else { "unknown" },
                            "fresh": fresh,
                            "age_ms": age_ms,
                            "consecutive_failures": check.consecutive_failures,
                            "consecutive_successes": check.consecutive_successes,
                            "error_code": check.error_code,
                        })
                    })
                    .collect();
                let current = checks.iter().any(|check| {
                    check["fresh"].as_bool() == Some(true)
                        && check["status"].as_str() == Some("down")
                });
                Ok(json!({
                    "service_id": service_id,
                    "checked_at_unix_ms": now,
                    "max_age_ms": max_age_ms,
                    "health": checks,
                    "current": current,
                    "note": "reads stored health evidence; performs no network probe"
                }))
            }
            "services.get" | "services.inspect" => {
                let service_id = Self::text(args, "service_id")
                    .ok_or(McpError::InvalidArguments("service_id"))?;
                let response = client
                    .get_service(self.authed(v1::GetServiceRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        service_id,
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                let view = response.service.as_ref().map(service_view_json);
                if name == "services.inspect" {
                    Ok(json!({
                        "service": view,
                        "observation": "inventory and point-in-time metrics; no log content"
                    }))
                } else {
                    Ok(json!({"service": view}))
                }
            }
            "control.get_job" => {
                let response = Self::get_job(&mut client, &self.tenant, &self.token, args).await?;
                Ok(json!({"job": response.job.map(|job| job_view_json(&job))}))
            }
            "control.reconcile" => {
                let job_id =
                    Self::text(args, "job_id").ok_or(McpError::InvalidArguments("job_id"))?;
                let resolution = Self::text(args, "resolution")
                    .ok_or(McpError::InvalidArguments("resolution"))?;
                if !matches!(
                    resolution.as_str(),
                    "confirmed_delivered" | "unknown_outcome" | "cancelled"
                ) {
                    return Err(McpError::InvalidArguments("resolution"));
                }
                let response = client
                    .reconcile(self.authed(v1::ReconcileRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        job_id,
                        resolution,
                        reason_code: Self::text(args, "reason_code").unwrap_or_default(),
                        now_ms: Self::now_ms(args),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                Ok(json!({
                    "job": response.job.map(|job| job_view_json(&job)),
                    "resolution": response.resolution
                }))
            }
            "control.record_result" => {
                let job_id =
                    Self::text(args, "job_id").ok_or(McpError::InvalidArguments("job_id"))?;
                let status =
                    Self::text(args, "status").ok_or(McpError::InvalidArguments("status"))?;
                if !matches!(
                    status.as_str(),
                    "ok" | "failed" | "denied" | "timeout" | "unknown_outcome"
                ) {
                    return Err(McpError::InvalidArguments("status"));
                }
                let response = client
                    .record_result(self.authed(v1::RecordResultRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        job_id,
                        status,
                        error_code: Self::text(args, "error_code").unwrap_or_default(),
                        now_ms: Self::now_ms(args),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                Ok(json!({"job": response.job.map(|job| job_view_json(&job))}))
            }
            "control.cancel" => {
                let job_id =
                    Self::text(args, "job_id").ok_or(McpError::InvalidArguments("job_id"))?;
                let response = client
                    .cancel(self.authed(v1::CancelRequest {
                        api_version: 1,
                        tenant_id: self.tenant.clone(),
                        job_id,
                        reason_code: Self::text(args, "reason_code").unwrap_or_default(),
                        now_ms: Self::now_ms(args),
                    }))
                    .await
                    .map_err(status_error)?
                    .into_inner();
                Ok(json!({"job": response.job.map(|job| job_view_json(&job))}))
            }
            _ => Err(McpError::UnknownTool(name.to_owned())),
        }
    }

    async fn get_job(
        client: &mut ControlApiClient<Channel>,
        tenant: &str,
        token: &str,
        args: &Map<String, Value>,
    ) -> Result<v1::JobResponse, McpError> {
        let job_id = Self::text(args, "job_id").ok_or(McpError::InvalidArguments("job_id"))?;
        let mut request = Request::new(v1::GetJobRequest {
            api_version: 1,
            tenant_id: tenant.to_owned(),
            job_id,
        });
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {token}")
                .parse()
                .expect("valid metadata value"),
        );
        Ok(client
            .get_job(request)
            .await
            .map_err(status_error)?
            .into_inner())
    }
}

fn status_error(error: Status) -> McpError {
    McpError::Control(format!("{}: {}", error.code(), error.message()))
}

fn error_response(id: &Value, error: &McpError) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": error.jsonrpc_code(), "message": error.code(), "data": error.to_string()}
    })
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn pressure_view_json(pressure: &v1::ServicePressureView) -> Value {
    json!({
        "cpu_some_avg10": if pressure.cpu_present { Some(pressure.cpu_some_avg10) } else { None },
        "memory_some_avg10": if pressure.memory_present { Some(pressure.memory_some_avg10) } else { None },
        "io_some_avg10": if pressure.io_present { Some(pressure.io_some_avg10) } else { None }
    })
}

fn metric_view_json(sample: &v1::ServiceMetricView) -> Value {
    json!({
        "instance_id": sample.instance_id,
        "pid": sample.pid,
        "sampled_at_unix_ms": sample.sampled_at_unix_ms,
        "cpu_percent": sample.cpu_percent,
        "cpu_measured": sample.cpu_measured,
        "rss_kib": sample.rss_kib,
        "threads": sample.threads,
        "fd_count": sample.fd_count,
        "uptime_ms": sample.uptime_ms,
        "vsz_kib": sample.vsz_kib,
        "io_read_bytes": sample.io_read_bytes,
        "io_write_bytes": sample.io_write_bytes,
        "pressure": sample.pressure.as_ref().map(pressure_view_json)
    })
}

fn health_view_json(check: &v1::ServiceHealthView) -> Value {
    json!({
        "check_id": check.check_id,
        "service_id": check.service_id,
        "status": check.status,
        "consecutive_failures": check.consecutive_failures,
        "consecutive_successes": check.consecutive_successes,
        "last_success": check.last_success,
        "latency_ms": check.latency_ms,
        "status_code": if check.status_code == 0 { None } else { Some(check.status_code) },
        "error_code": check.error_code
    })
}

fn host_view_json(host: &v1::HostView) -> Value {
    json!({
        "tenant_id": host.tenant_id,
        "host_id": host.host_id,
        "environment": host.environment,
        "registered_at_unix_ms": host.registered_at_unix_ms,
        "agents": host.agents.iter().map(|agent| json!({
            "agent_id": agent.agent_id,
            "host_id": agent.host_id,
            "environment": agent.environment,
            "registered_at_unix_ms": agent.registered_at_unix_ms
        })).collect::<Vec<Value>>()
    })
}

fn service_view_json(service: &v1::ServiceView) -> Value {
    json!({
        "service_id": service.service_id,
        "tenant_id": service.tenant_id,
        "host_id": service.host_id,
        "agent_id": service.agent_id,
        "observed_at_unix_ms": service.observed_at_unix_ms,
        "truncated": service.truncated,
        "instance_count": service.instance_count,
        "total_rss_kib": service.total_rss_kib,
        "total_fds": service.total_fds,
        "instances": service.instances.iter().map(|instance| json!({
            "instance_id": instance.instance_id,
            "pid": instance.pid,
            "name": instance.name,
            "executable": instance.executable,
            "cgroup": instance.cgroup,
            "uid": instance.uid,
            "state": instance.state,
            "threads": instance.threads,
            "rss_kib": instance.rss_kib,
            "fd_count": instance.fd_count,
            "uptime_ms": instance.uptime_ms,
            "cpu_percent": instance.cpu_percent,
            "cpu_measured": instance.cpu_measured,
            "vsz_kib": instance.vsz_kib,
            "io_read_bytes": instance.io_read_bytes,
            "io_write_bytes": instance.io_write_bytes,
            "listening_ports": instance.listening_ports,
            "pressure": instance.pressure.as_ref().map(pressure_view_json),
            "container_id": instance.container_id
        })).collect::<Vec<Value>>(),
        "systemd_units": service.systemd_units.iter().map(|unit| json!({
            "unit": unit.unit,
            "description": unit.description,
            "state": unit.state,
            "instances": unit.instances
        })).collect::<Vec<Value>>(),
        "containers": service.containers.iter().map(|container| json!({
            "container_id": container.container_id,
            "service_id": container.service_id,
            "name": container.name,
            "image": container.image,
            "state": container.state
        })).collect::<Vec<Value>>(),
        "registered_services": service.registered_services.iter().map(|service| json!({
            "service_id": service.service_id,
            "display_name": service.display_name,
            "description": service.description
        })).collect::<Vec<Value>>(),
        "metrics": service.metrics.iter().map(metric_view_json).collect::<Vec<Value>>(),
        "health": service.health.iter().map(health_view_json).collect::<Vec<Value>>()
    })
}

fn median(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(|left, right| left.total_cmp(right));
    let mid = values.len() / 2;
    if values.len().is_multiple_of(2) {
        Some((values[mid - 1] + values[mid]) / 2.0)
    } else {
        Some(values[mid])
    }
}

/// Flag points that deviate from the metric's median by more than three robust
/// standard deviations (MAD scaled by 1.4826). A zero MAD means the series is
/// constant, so only an exact change is considered; output is capped.
fn anomaly_scan(metrics: &[v1::ServiceMetricView]) -> Vec<Value> {
    const MAX_ANOMALIES: usize = 32;
    const MIN_RELATIVE_DELTA: f64 = 0.05;
    let mut output = Vec::new();
    if metrics.len() < 4 {
        return output;
    }
    type MetricExtractor = fn(&v1::ServiceMetricView) -> Option<f64>;
    let dimensions: [(&str, MetricExtractor); 5] = [
        ("cpu_percent", |sample| {
            sample.cpu_measured.then_some(sample.cpu_percent)
        }),
        ("rss_kib", |sample| Some(sample.rss_kib as f64)),
        ("threads", |sample| Some(sample.threads as f64)),
        ("fd_count", |sample| Some(sample.fd_count as f64)),
        ("io_write_bytes", |sample| {
            Some(sample.io_write_bytes as f64)
        }),
    ];
    for (name, extract) in dimensions {
        let values: Vec<f64> = metrics.iter().filter_map(extract).collect();
        if values.len() < 4 {
            continue;
        }
        let mut sorted = values.clone();
        let Some(center) = median(&mut sorted) else {
            continue;
        };
        let mut deviations: Vec<f64> = values.iter().map(|value| (value - center).abs()).collect();
        let mad = median(&mut deviations).unwrap_or(0.0);
        let sigma = mad * 1.4826;
        for sample in metrics {
            let Some(value) = extract(sample) else {
                continue;
            };
            let delta = (value - center).abs();
            let flagged = if sigma > 0.0 {
                delta > 3.0 * sigma
            } else {
                center != 0.0 && delta / center.abs() > 0.5
            };
            if flagged && delta / center.abs().max(1.0) >= MIN_RELATIVE_DELTA {
                output.push(json!({
                    "metric": name,
                    "instance_id": sample.instance_id,
                    "pid": sample.pid,
                    "sampled_at_unix_ms": sample.sampled_at_unix_ms,
                    "value": value,
                    "baseline": center,
                    "deviation": delta
                }));
                if output.len() >= MAX_ANOMALIES {
                    return output;
                }
            }
        }
    }
    output
}

fn job_view_json(job: &v1::JobView) -> Value {
    json!({
        "tenant_id": job.tenant_id,
        "host_id": job.host_id,
        "agent_id": job.agent_id,
        "job_id": job.job_id,
        "operation_id": job.operation_id,
        "operation_version": job.operation_version,
        "parameter_hash": job.parameter_hash,
        "state": job.state,
        "created_at_unix_ms": job.created_at_unix_ms,
        "dispatched_at_unix_ms": job.dispatched_at_unix_ms,
        "session_id": job.session_id,
        "error_code": job.error_code
    })
}

fn tool_definitions() -> Vec<Value> {
    TOOLS
        .iter()
        .map(|name| {
            let description = match *name {
                "control.evaluate" => "Evaluate the tenant's central policy for one job intent.",
                "control.submit" => {
                    "Submit a job with an externally signed approval when required."
                }
                "control.prepare_dispatch" => "List authorized jobs with signed grant envelopes.",
                "control.dispatch" => "Dispatch prepared jobs to a connected agent session.",
                "control.get_job" => "Read one job's durable state.",
                "control.reconcile" => "Explicitly resolve a dispatched job; never requeues.",
                "control.record_result" => "Record a terminal result for a dispatched job.",
                "services.list" => "List bounded service inventory for the tenant.",
                "services.get" => "Read one service inventory snapshot.",
                "services.inspect" => "Read one service with inventory, metrics, and health.",
                "services.metrics" => {
                    "Read metric history; optional from_unix_ms/to_unix_ms/limit select the durable bounded journal query."
                }
                "services.logs" => {
                    "Read the newest bounded, redacted log lines from operator-configured sources for one service."
                }
                "services.health" => "Read the latest thresholded health checks for one service.",
                "services.check_health" => {
                    "Read stored health for one service with a freshness bound; never probes."
                }
                "services.anomalies" => "Flag robust metric outliers for one service.",
                "hosts.list" => "List registered hosts and their agents for the tenant.",
                "hosts.get" => "Read one registered host and its agents.",
                _ => "Cancel a job before it reaches a terminal state.",
            };
            json!({
                "name": name,
                "description": description,
                "inputSchema": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": true
                }
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_authorization::{Authorizer, GrantIssuer, PolicyEffect, PolicyRule, PolicySet};
    use agent_control::ControlStore;
    use agent_control_api::{ApiAuth, ControlApi, server};
    use agent_control_plane::ControlPlane;
    use agent_enrollment::EnrollmentAuthority;
    use agent_journal::Journal;
    use agent_transport::TransportService;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
    const TOKEN_A: &str = "ctl_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const TOKEN_B: &str = "ctl_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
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
                "agent-mcp-test-{}-{nanos}-{unique}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self(path)
        }

        fn store(&self) -> PathBuf {
            self.0.join("control.jsonl")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn seeded(path: &std::path::Path) -> ControlStore {
        let mut store = ControlStore::open(path).expect("store");
        store
            .register_host("tenant-a", "host-1", "prod", NOW)
            .expect("host");
        store
            .register_agent("tenant-a", "host-1", "agent-1", "ab".repeat(32), NOW)
            .expect("agent");
        store
            .record_service_inventory(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW,
                false,
                vec![agent_control::ManagedService {
                    tenant_id: "tenant-a".to_owned(),
                    host_id: "host-1".to_owned(),
                    agent_id: "agent-1".to_owned(),
                    service_id: "unit:worker".to_owned(),
                    observed_at_unix_ms: NOW,
                    truncated: false,
                    instances: vec![agent_control::ManagedServiceInstance {
                        instance_id: "inst-1".to_owned(),
                        pid: 4242,
                        name: "worker".to_owned(),
                        executable: "/usr/bin/worker".to_owned(),
                        cgroup: "/system.slice/worker.service".to_owned(),
                        uid: 1000,
                        state: "sleeping".to_owned(),
                        threads: 4,
                        rss_kib: 1024,
                        fd_count: 5,
                        uptime_ms: 1000,
                        cpu_percent: Some(1.25),
                        vsz_kib: 4_096,
                        io_read_bytes: 0,
                        io_write_bytes: 0,
                        listening_ports: Vec::new(),
                        pressure: None,
                        container_id: String::new(),
                    }],
                }],
            )
            .expect("services");
        let samples: Vec<_> = (0..10)
            .map(|index| agent_control::ManagedMetricSample {
                service_id: "unit:worker".to_owned(),
                instance_id: "inst-1".to_owned(),
                pid: 4242,
                sampled_at_unix_ms: NOW + index,
                cpu_percent: Some(if index == 9 { 60.0 } else { 2.0 }),
                rss_kib: Some(1_024),
                threads: Some(4),
                fd_count: Some(5),
                uptime_ms: Some(1_000 + index),
                vsz_kib: Some(4_096),
                io_read_bytes: Some(0),
                io_write_bytes: Some(100),
                pressure: None,
            })
            .collect();
        store
            .record_service_metrics("tenant-a", "host-1", "agent-1", NOW + 20, samples)
            .expect("metrics");
        store
            .record_service_health(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW + 20,
                vec![agent_control::ManagedHealthCheck {
                    observed_at_unix_ms: NOW + 20,
                    check_id: "tcp".to_owned(),
                    service_id: "unit:worker".to_owned(),
                    status: "up".to_owned(),
                    consecutive_failures: 0,
                    consecutive_successes: 3,
                    last_success: true,
                    latency_ms: 2,
                    status_code: None,
                    error_code: String::new(),
                }],
            )
            .expect("health");
        store
            .record_service_logs(
                "tenant-a",
                "host-1",
                "agent-1",
                NOW + 20,
                vec![
                    agent_control::ManagedLogLine {
                        service_id: "unit:worker".to_owned(),
                        source: "worker.log".to_owned(),
                        observed_at_unix_ms: NOW + 10,
                        line: "started worker".to_owned(),
                    },
                    agent_control::ManagedLogLine {
                        service_id: "unit:worker".to_owned(),
                        source: "worker.log".to_owned(),
                        observed_at_unix_ms: NOW + 11,
                        line: "connection refused to db".to_owned(),
                    },
                ],
            )
            .expect("logs");
        store
    }

    fn authorizer() -> Authorizer {
        let issuer = GrantIssuer::from_seed("key-1", [2u8; 32]).expect("issuer");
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
        Authorizer::new(policy, issuer)
    }

    async fn start_gateway(dir: &TempDir, with_transport: bool) -> McpGateway {
        start_gateway_with_recorder(dir, with_transport, None).await
    }

    async fn start_gateway_with_recorder(
        dir: &TempDir,
        with_transport: bool,
        recorder: Option<Arc<Recorder>>,
    ) -> McpGateway {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let mut api = ControlApi::new(ControlPlane::from_store(seeded(&dir.store()), authorizer()));
        if with_transport {
            let journal_path = dir.0.join("journal.jsonl");
            let journal = Journal::open(journal_path).expect("journal");
            let transport = TransportService::new(EnrollmentAuthority::new(), journal);
            api = api.with_transport(transport);
        }
        let auth = ApiAuth::new([("tenant-a", TOKEN_A), ("tenant-b", TOKEN_B)]).expect("auth");
        let router = tonic::transport::Server::builder().add_service(server(api, auth));
        tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        let channel =
            tonic::transport::Channel::from_shared(format!("http://127.0.0.1:{}", address.port()))
                .expect("endpoint")
                .connect()
                .await
                .expect("connect");
        let gateway = McpGateway::new(
            v1::control_api_client::ControlApiClient::new(channel),
            TOKEN_A,
            "tenant-a",
        );
        match recorder {
            Some(recorder) => gateway.with_recorder(recorder),
            None => gateway,
        }
    }

    fn tool_call(name: &str, arguments: Value) -> String {
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments}
        })
        .to_string()
    }

    fn submission_arguments(job_id: &str) -> Value {
        json!({
            "host_id": "host-1",
            "agent_id": "agent-1",
            "job_id": job_id,
            "operation_id": "host.uptime.inspect",
            "operation_version": 1,
            "parameter_hash": HASH,
            "playbook_version": 3,
            "ttl_ms": 60_000,
            "now_ms": NOW + 1
        })
    }

    #[tokio::test]
    async fn initialize_and_tools_list_are_allowlisted() {
        let dir = TempDir::new();
        let gateway = start_gateway(&dir, false).await;
        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
                .await,
        )
        .expect("initialize");
        assert_eq!(response["result"]["protocolVersion"], MCP_PROTOCOL_VERSION);

        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#)
                .await,
        )
        .expect("tools/list");
        let names: Vec<&str> = response["result"]["tools"]
            .as_array()
            .expect("tools")
            .iter()
            .map(|tool| tool["name"].as_str().expect("name"))
            .collect();
        for expected in TOOLS {
            assert!(names.contains(expected), "missing tool {expected}");
        }
        assert!(!names.iter().any(|name| name.contains("shell")));
        assert!(!names.iter().any(|name| name.contains("sql")));

        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("host.execute_shell", json!({})))
                .await,
        )
        .expect("unknown tool");
        assert!(response.get("error").is_some());
    }

    #[tokio::test]
    async fn the_model_cannot_change_the_tenant_or_mint_an_approval() {
        let dir = TempDir::new();
        let gateway = start_gateway(&dir, false).await;

        let mut args = submission_arguments("job-1");
        args["tenant_id"] = json!("tenant-b");
        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("control.submit", args))
                .await,
        )
        .expect("tenant override");
        assert_eq!(response["error"]["code"], -32602);

        let mut args = submission_arguments("job-1");
        args["approval"] = json!({"approval_id": "forged"});
        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("control.submit", args))
                .await,
        )
        .expect("forged approval");
        assert!(response.get("error").is_some());
    }

    #[tokio::test]
    async fn a_full_submission_dispatch_and_reconciliation_flow_is_reachable() {
        let dir = TempDir::new();
        let gateway = start_gateway(&dir, true).await;

        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("control.submit", submission_arguments("job-1")))
                .await,
        )
        .expect("submit");
        let text = response["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("created"), "unexpected submit result: {text}");

        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "control.dispatch",
                    json!({
                        "session_id": "ses_missing",
                        "now_ms": NOW + 2
                    }),
                ))
                .await,
        )
        .expect("dispatch");
        let text = response["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(
            text.contains("send_failed"),
            "unexpected dispatch result: {text}"
        );

        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("control.get_job", json!({"job_id": "job-1"})))
                .await,
        )
        .expect("get job");
        let text = response["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("dispatched"), "unexpected job state: {text}");

        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "control.reconcile",
                    json!({
                        "job_id": "job-1",
                        "resolution": "unknown_outcome",
                        "reason_code": "operator_unconfirmed",
                        "now_ms": NOW + 3
                    }),
                ))
                .await,
        )
        .expect("reconcile");
        let text = response["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(
            text.contains("unknown_outcome"),
            "unexpected reconcile result: {text}"
        );
    }

    #[tokio::test]
    async fn tool_calls_emit_bounded_redacted_telemetry() {
        use agent_observability::Recorder;

        let dir = TempDir::new();
        let recorder = Arc::new(Recorder::new(8));
        let gateway = start_gateway_with_recorder(&dir, false, Some(Arc::clone(&recorder))).await;
        gateway
            .handle_line(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
            .await;
        assert_eq!(recorder.event_count(), 0);

        let mut args = submission_arguments("job-1");
        args["note"] = json!("token=secret password=hunter2");
        gateway
            .handle_line(&tool_call("control.submit", args))
            .await;
        gateway
            .handle_line(&tool_call("shell.exec", json!({})))
            .await;

        assert_eq!(recorder.event_count(), 2);
        let counters = recorder.counters();
        assert_eq!(counters["gateway:accepted"], 1);
        assert_eq!(counters["gateway:denied"], 1);
        let export = recorder.export_jsonl();
        assert!(export.contains("control.submit"));
        assert!(!export.contains("secret"));
        assert!(!export.contains("hunter2"));
    }

    #[tokio::test]
    async fn service_tools_are_bounded_and_tenant_scoped() {
        let dir = TempDir::new();
        let gateway = start_gateway(&dir, false).await;

        let listed: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("services.list", json!({})))
                .await,
        )
        .expect("list");
        let text = listed["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("unit:worker"));
        assert!(text.contains("inst-1"));

        // check_health reports freshness instead of treating stale evidence
        // as a current observation.
        let checked: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.check_health",
                    json!({
                        "service_id": "unit:worker",
                        "now_ms": 1_700_000_000_050u64,
                    }),
                ))
                .await,
        )
        .expect("check_health");
        let text = checked["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        let report: Value = serde_json::from_str(text).expect("json");
        assert_eq!(report["service_id"], "unit:worker");
        assert_eq!(report["current"], false);
        assert_eq!(report["health"][0]["fresh"], true);
        assert_eq!(report["health"][0]["status"], "up");
        assert_eq!(report["health"][0]["age_ms"], 30);

        let stale: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.check_health",
                    json!({
                        "service_id": "unit:worker",
                        "now_ms": 1_700_000_100_000u64,
                        "max_age_ms": 1_000,
                    }),
                ))
                .await,
        )
        .expect("stale check");
        let text = stale["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        let report: Value = serde_json::from_str(text).expect("json");
        assert_eq!(report["health"][0]["fresh"], false);
        assert_eq!(report["health"][0]["status"], "unknown");

        let listed_hosts: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("hosts.list", json!({})))
                .await,
        )
        .expect("hosts");
        let text = listed_hosts["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("host-1"));
        assert!(text.contains("agent-1"));

        let host: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("hosts.get", json!({"host_id": "host-1"})))
                .await,
        )
        .expect("host");
        let text = host["result"]["content"][0]["text"].as_str().expect("text");
        assert!(text.contains("\"environment\":\"prod\""));

        let missing_host: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("hosts.get", json!({"host_id": "missing"})))
                .await,
        )
        .expect("missing host");
        assert!(
            missing_host["error"]["data"]
                .as_str()
                .unwrap_or("")
                .contains("host_not_found"),
            "unexpected error: {missing_host}"
        );

        let inspected: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.inspect",
                    json!({"service_id": "unit:worker"}),
                ))
                .await,
        )
        .expect("inspect");
        let text = inspected["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("\"cpu_measured\":true"));
        assert!(text.contains("no log content"));

        let metrics: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.metrics",
                    json!({"service_id": "unit:worker"}),
                ))
                .await,
        )
        .expect("metrics");
        let text = metrics["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("\"cpu_percent\""));

        let ranged: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.metrics",
                    json!({"service_id": "unit:worker", "from_unix_ms": NOW + 5, "limit": 3}),
                ))
                .await,
        )
        .expect("ranged metrics");
        let text = ranged["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("\"truncated\":true"), "{text}");
        assert_eq!(text.matches("\"sampled_at_unix_ms\"").count(), 3, "{text}");

        let invalid_range: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.metrics",
                    json!({"service_id": "unit:worker", "from_unix_ms": "bad"}),
                ))
                .await,
        )
        .expect("invalid range");
        assert!(invalid_range.get("error").is_some());

        let health: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.health",
                    json!({"service_id": "unit:worker"}),
                ))
                .await,
        )
        .expect("health");
        let text = health["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("\"status\":\"up\""));

        let logs: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.logs",
                    json!({"service_id": "unit:worker", "limit": 1}),
                ))
                .await,
        )
        .expect("logs");
        let text = logs["result"]["content"][0]["text"].as_str().expect("text");
        assert!(text.contains("connection refused to db"), "{text}");
        assert!(text.contains("untrusted evidence"), "{text}");
        assert!(!text.contains("started worker"), "{text}");

        let anomalies: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.anomalies",
                    json!({"service_id": "unit:worker"}),
                ))
                .await,
        )
        .expect("anomalies");
        let text = anomalies["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(text.contains("cpu_percent"));
        assert!(text.contains("\"value\":60.0"));

        let missing: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call(
                    "services.get",
                    json!({"service_id": "unit:missing"}),
                ))
                .await,
        )
        .expect("missing");
        assert!(missing.get("error").is_some());
    }

    #[derive(Default)]
    struct RecordingSink {
        records: Mutex<Vec<ToolAudit>>,
        fail: bool,
    }

    impl ToolAuditSink for RecordingSink {
        fn record(&self, audit: &ToolAudit) -> Result<(), String> {
            if self.fail {
                return Err("audit_down".to_owned());
            }
            self.records.lock().expect("records").push(audit.clone());
            Ok(())
        }
    }

    #[tokio::test]
    async fn tool_invocations_are_audited_without_arguments_or_results() {
        let dir = TempDir::new();
        let sink = Arc::new(RecordingSink::default());
        let gateway = start_gateway(&dir, false)
            .await
            .with_audit_sink(sink.clone());
        gateway
            .handle_line(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
            .await;

        gateway
            .handle_line(&tool_call(
                "services.list",
                json!({"tenant_id": "tenant-a"}),
            ))
            .await;
        gateway
            .handle_line(&tool_call("services.not-a-tool", json!({})))
            .await;

        let records = sink.records.lock().expect("records");
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].tool, "services.list");
        assert_eq!(records[0].tenant, "tenant-a");
        assert_eq!(records[0].outcome, "ok");
        assert_eq!(records[0].result_code, "tool_ok");
        assert_eq!(records[1].tool, "services.not-a-tool");
        assert_eq!(records[1].outcome, "error");
        assert!(records[1].result_code.starts_with("mcp_unknown_tool"));
        // The audit type has no argument or result fields at all.
        let debug = format!("{:?}", records[0]);
        assert!(!debug.contains("tenant_id"));
        assert!(!debug.contains("unit:worker"));
    }

    #[tokio::test]
    async fn an_audit_failure_fails_the_tool_call_instead_of_dropping_it() {
        let dir = TempDir::new();
        let sink = Arc::new(RecordingSink {
            records: Mutex::new(Vec::new()),
            fail: true,
        });
        let gateway = start_gateway(&dir, false).await.with_audit_sink(sink);
        let response: Value = serde_json::from_str(
            &gateway
                .handle_line(&tool_call("services.list", json!({})))
                .await,
        )
        .expect("json");
        assert_eq!(response["error"]["message"], "mcp_audit_failed");
        assert!(response.get("result").is_none());
    }

    #[test]
    fn the_file_audit_sink_chains_and_detects_tampering() {
        let path = std::env::temp_dir().join(format!(
            "agent-mcp-audit-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let entry = |tool: &str, at: u64| ToolAudit {
            tool: tool.to_owned(),
            tenant: "tenant-a".to_owned(),
            duration_ms: 3,
            outcome: "ok",
            result_code: "tool_ok".to_owned(),
            recorded_at_unix_ms: at,
        };
        {
            let sink = FileToolAuditSink::open(&path).expect("sink");
            for index in 0..3 {
                sink.record(&entry(&format!("services.list-{index}"), 1_000 + index))
                    .expect("record");
            }
            assert_eq!(sink.record_count(), 3);
        }
        assert_eq!(
            FileToolAuditSink::open(&path)
                .expect("reopen")
                .record_count(),
            3
        );
        let original = std::fs::read_to_string(&path).expect("audit");
        let lines: Vec<&str> = original.lines().collect();

        let mut edited: Value = serde_json::from_str(lines[1]).expect("json");
        edited["outcome"] = json!("error");
        std::fs::write(&path, format!("{}\n{}\n{}\n", lines[0], edited, lines[2])).expect("write");
        assert!(FileToolAuditSink::open(&path).is_err());

        std::fs::write(&path, format!("{}\n{}\n", lines[0], lines[2])).expect("write");
        assert!(FileToolAuditSink::open(&path).is_err());

        std::fs::write(&path, original).expect("restore");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn audit_records_are_bounded() {
        let path = std::env::temp_dir().join(format!(
            "agent-mcp-audit-bounded-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let sink = FileToolAuditSink::open(&path).expect("sink");
        let oversized = ToolAudit {
            tool: "x".repeat(129),
            tenant: "tenant-a".to_owned(),
            duration_ms: 1,
            outcome: "ok",
            result_code: "tool_ok".to_owned(),
            recorded_at_unix_ms: 1,
        };
        assert!(sink.record(&oversized).is_err());
        assert_eq!(sink.record_count(), 0);
        let _ = std::fs::remove_file(&path);
    }
}

#[cfg(test)]
mod resource_tests {
    use super::*;

    fn server() -> McpGateway {
        // No connection is made: resources and prompts are local static data.
        let channel = tonic::transport::Channel::from_static("http://127.0.0.1:1").connect_lazy();
        McpGateway::new(
            agent_control_api::v1::control_api_client::ControlApiClient::new(channel),
            "ctl_test",
            "tenant-a",
        )
    }

    #[tokio::test]
    async fn lists_and_reads_bounded_resources() {
        let server = server();
        let listed: Value = serde_json::from_str(
            &server
                .handle_line(r#"{"jsonrpc":"2.0","id":1,"method":"resources/list"}"#)
                .await,
        )
        .expect("json");
        assert_eq!(
            listed["result"]["resources"]
                .as_array()
                .expect("array")
                .len(),
            2
        );

        let read: Value = serde_json::from_str(
            &server
                .handle_line(
                    r#"{"jsonrpc":"2.0","id":2,"method":"resources/read","params":{"uri":"ops://resources/security-boundary"}}"#,
                )
                .await,
        )
        .expect("json");
        assert!(
            read["result"]["text"]
                .as_str()
                .expect("text")
                .contains("never authority")
        );
    }

    #[tokio::test]
    async fn prompts_are_fixed_and_arguments_are_bounded() {
        let server = server();
        let listed: Value = serde_json::from_str(
            &server
                .handle_line(r#"{"jsonrpc":"2.0","id":1,"method":"prompts/list"}"#)
                .await,
        )
        .expect("json");
        assert_eq!(
            listed["result"]["prompts"].as_array().expect("array").len(),
            2
        );

        let got: Value = serde_json::from_str(
            &server
                .handle_line(
                    r#"{"jsonrpc":"2.0","id":2,"method":"prompts/get","params":{"name":"explain_anomaly","arguments":{"incident_id":"inc-1"}}}"#,
                )
                .await,
        )
        .expect("json");
        assert!(
            got["result"]["messages"][0]["content"]["text"]
                .as_str()
                .expect("text")
                .contains("inc-1")
        );

        let rejected: Value = serde_json::from_str(
            &server
                .handle_line(
                    r#"{"jsonrpc":"2.0","id":3,"method":"prompts/get","params":{"name":"explain_anomaly","arguments":{"incident_id":"a\nb"}}}"#,
                )
                .await,
        )
        .expect("json");
        assert!(rejected.get("error").is_some());
    }
}
