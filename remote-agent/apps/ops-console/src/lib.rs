//! Operator console for the versioned control API.
//!
//! This is a thin, local CLI over `agent_control_api`. It never embeds a
//! credential: the bearer token comes from `CONTROL_API_TOKEN` (or is passed
//! explicitly by a test), and every response is redacted before display.
//! It supports no arbitrary shell/SQL and no approval minting.

use std::collections::BTreeMap;

use agent_control_api::v1::{self, control_api_client::ControlApiClient};
use agent_redaction::Redactor;
use serde_json::{Value, json};
use tonic::Request;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

#[derive(Debug, thiserror::Error)]
pub enum OpsError {
    #[error("invalid argument: {0}")]
    InvalidArgument(&'static str),
    #[error("control API failed: {0}")]
    Control(String),
    #[error("transport failed: {0}")]
    Transport(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    pub command: String,
    pub options: BTreeMap<String, String>,
}

const COMMANDS: &[&str] = &["pending", "job", "plan", "reconcile"];
const RESOLUTIONS: &[&str] = &["confirmed_delivered", "unknown_outcome", "cancelled"];

pub fn parse_args(args: Vec<String>) -> Result<Args, OpsError> {
    let mut args = args.into_iter();
    let _program = args.next();
    let command = args.next().ok_or(OpsError::InvalidArgument("command"))?;
    if !COMMANDS.contains(&command.as_str()) {
        return Err(OpsError::InvalidArgument("unknown_command"));
    }
    let mut options = BTreeMap::new();
    while let Some(key) = args.next() {
        let key = key
            .strip_prefix("--")
            .ok_or(OpsError::InvalidArgument("flag_prefix"))?;
        let value = args.next().ok_or(OpsError::InvalidArgument("flag_value"))?;
        if options.insert(key.to_owned(), value).is_some() {
            return Err(OpsError::InvalidArgument("duplicate_flag"));
        }
    }
    Ok(Args { command, options })
}

pub struct OpsConsole {
    client: ControlApiClient<Channel>,
    token: String,
    redactor: Redactor,
}

impl OpsConsole {
    pub fn new(client: ControlApiClient<Channel>, token: impl Into<String>) -> Self {
        Self {
            client,
            token: token.into(),
            redactor: Redactor::new(),
        }
    }

    /// Connect to the control API. TLS is used only when all three PEM paths
    /// are supplied; production deployments should always supply them.
    pub async fn connect(
        endpoint: &str,
        token: impl Into<String>,
        ca_pem: Option<&str>,
        cert_pem: Option<&str>,
        key_pem: Option<&str>,
    ) -> Result<Self, OpsError> {
        let tls = match (ca_pem, cert_pem, key_pem) {
            (Some(ca), Some(cert), Some(key)) => {
                let ca =
                    std::fs::read(ca).map_err(|error| OpsError::Transport(error.to_string()))?;
                let cert =
                    std::fs::read(cert).map_err(|error| OpsError::Transport(error.to_string()))?;
                let key =
                    std::fs::read(key).map_err(|error| OpsError::Transport(error.to_string()))?;
                Some(
                    ClientTlsConfig::new()
                        .ca_certificate(Certificate::from_pem(ca))
                        .identity(Identity::from_pem(cert, key))
                        .domain_name("localhost"),
                )
            }
            (None, None, None) => None,
            _ => return Err(OpsError::InvalidArgument("tls_material_incomplete")),
        };
        let mut endpoint = Channel::from_shared(endpoint.to_owned())
            .map_err(|error| OpsError::Transport(error.to_string()))?;
        if let Some(tls) = tls {
            endpoint = endpoint
                .tls_config(tls)
                .map_err(|error| OpsError::Transport(error.to_string()))?;
        }
        let channel = endpoint
            .connect()
            .await
            .map_err(|error| OpsError::Transport(error.to_string()))?;
        Ok(Self::new(ControlApiClient::new(channel), token))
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

    fn render(&self, value: Value) -> String {
        self.redactor.redact_json(&value).to_string()
    }

    fn option<'a>(args: &'a Args, name: &str) -> Result<&'a str, OpsError> {
        args.options
            .get(name)
            .map(String::as_str)
            .ok_or(OpsError::InvalidArgument("missing_option"))
    }

    pub async fn run(&mut self, args: &Args) -> Result<String, OpsError> {
        match args.command.as_str() {
            "pending" => self.pending(Self::option(args, "tenant")?).await,
            "job" => {
                self.job(Self::option(args, "tenant")?, Self::option(args, "job")?)
                    .await
            }
            "plan" => self.plan(Self::option(args, "tenant")?).await,
            "reconcile" => {
                let resolution = Self::option(args, "resolution")?;
                if !RESOLUTIONS.contains(&resolution) {
                    return Err(OpsError::InvalidArgument("resolution"));
                }
                let now = Self::option(args, "now")?
                    .parse::<u64>()
                    .map_err(|_| OpsError::InvalidArgument("now"))?;
                self.reconcile(
                    Self::option(args, "tenant")?,
                    Self::option(args, "job")?,
                    resolution,
                    args.options.get("reason").map(String::as_str).unwrap_or(""),
                    now,
                )
                .await
            }
            _ => Err(OpsError::InvalidArgument("unknown_command")),
        }
    }

    async fn pending(&mut self, tenant: &str) -> Result<String, OpsError> {
        let response = self
            .client
            .pending_jobs(self.authed(v1::PendingJobsRequest {
                api_version: 1,
                tenant_id: tenant.to_owned(),
            }))
            .await
            .map_err(|error| OpsError::Control(error.to_string()))?
            .into_inner();
        let jobs: Vec<Value> = response.jobs.iter().map(job_view).collect();
        Ok(self.render(json!({"jobs": jobs})))
    }

    async fn job(&mut self, tenant: &str, job_id: &str) -> Result<String, OpsError> {
        let response = self
            .client
            .get_job(self.authed(v1::GetJobRequest {
                api_version: 1,
                tenant_id: tenant.to_owned(),
                job_id: job_id.to_owned(),
            }))
            .await
            .map_err(|error| OpsError::Control(error.to_string()))?
            .into_inner();
        Ok(self.render(json!({"job": response.job.as_ref().map(job_view)})))
    }

    async fn plan(&mut self, tenant: &str) -> Result<String, OpsError> {
        let response = self
            .client
            .prepare_dispatch(self.authed(v1::PrepareDispatchRequest {
                api_version: 1,
                tenant_id: tenant.to_owned(),
            }))
            .await
            .map_err(|error| OpsError::Control(error.to_string()))?
            .into_inner();
        let plans: Vec<Value> = response
            .plans
            .iter()
            .map(|plan| {
                json!({
                    "job_id": plan.job_id,
                    "operation_id": plan.operation_id,
                    "playbook_version": plan.playbook_version,
                    "expires_at_unix_ms": plan.expires_at_unix_ms,
                    "authorization_hex": hex_encode(&plan.authorization_json)
                })
            })
            .collect();
        Ok(self.render(json!({"plans": plans})))
    }

    async fn reconcile(
        &mut self,
        tenant: &str,
        job_id: &str,
        resolution: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<String, OpsError> {
        let response = self
            .client
            .reconcile(self.authed(v1::ReconcileRequest {
                api_version: 1,
                tenant_id: tenant.to_owned(),
                job_id: job_id.to_owned(),
                resolution: resolution.to_owned(),
                reason_code: reason.to_owned(),
                now_ms,
            }))
            .await
            .map_err(|error| OpsError::Control(error.to_string()))?
            .into_inner();
        Ok(self.render(json!({
            "job": response.job.as_ref().map(job_view),
            "resolution": response.resolution
        })))
    }
}

fn job_view(job: &v1::JobView) -> Value {
    json!({
        "tenant_id": job.tenant_id,
        "job_id": job.job_id,
        "host_id": job.host_id,
        "agent_id": job.agent_id,
        "operation_id": job.operation_id,
        "state": job.state,
        "session_id": job.session_id,
        "error_code": job.error_code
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
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
    const TOKEN: &str = "ctl_cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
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
                "ops-console-test-{}-{nanos}-{unique}",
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
    }

    fn authorizer() -> Authorizer {
        let issuer = GrantIssuer::from_seed("key-1", [8u8; 32]).expect("issuer");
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

    async fn console(dir: &TempDir) -> OpsConsole {
        console_with_transport(dir, false).await
    }

    async fn console_with_transport(dir: &TempDir, with_transport: bool) -> OpsConsole {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let mut api = ControlApi::new(ControlPlane::from_store(seeded(&dir.store()), authorizer()));
        if with_transport {
            let journal = Journal::open(dir.0.join("journal.jsonl")).expect("journal");
            api = api.with_transport(TransportService::new(EnrollmentAuthority::new(), journal));
        }
        let auth = ApiAuth::new([("tenant-a", TOKEN)]).expect("auth");
        let router = tonic::transport::Server::builder().add_service(server(api, auth));
        tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        OpsConsole::connect(
            &format!("http://127.0.0.1:{}", address.port()),
            TOKEN,
            None,
            None,
            None,
        )
        .await
        .expect("connect")
    }

    fn args(command: &str, pairs: &[(&str, &str)]) -> Args {
        let mut options = BTreeMap::new();
        for (key, value) in pairs {
            options.insert((*key).to_owned(), (*value).to_owned());
        }
        Args {
            command: command.to_owned(),
            options,
        }
    }

    #[test]
    fn argument_parsing_is_bounded() {
        let parsed = parse_args(vec![
            "ops-console".to_owned(),
            "pending".to_owned(),
            "--tenant".to_owned(),
            "tenant-a".to_owned(),
        ])
        .expect("parse");
        assert_eq!(parsed.command, "pending");
        assert_eq!(parsed.options["tenant"], "tenant-a");
        assert!(parse_args(vec!["ops-console".to_owned(), "shell".to_owned()]).is_err());
    }

    #[tokio::test]
    async fn an_operator_can_list_plan_and_reconcile_a_job() {
        let dir = TempDir::new();
        let mut console = console(&dir).await;
        let submit = console
            .client
            .submit(console.authed(v1::SubmitRequest {
                api_version: 1,
                job: Some(v1::JobIdentity {
                    api_version: 1,
                    tenant_id: "tenant-a".to_owned(),
                    host_id: "host-1".to_owned(),
                    agent_id: "agent-1".to_owned(),
                    job_id: "job-1".to_owned(),
                    operation_id: "host.uptime.inspect".to_owned(),
                    operation_version: 1,
                    parameter_hash: HASH.to_owned(),
                    playbook_version: 3,
                }),
                ttl_ms: 60_000,
                now_ms: NOW + 1,
                approval_json: Vec::new(),
            }))
            .await
            .expect("submit");
        assert_eq!(submit.into_inner().job.expect("job").state, "created");

        let pending = console
            .run(&args("pending", &[("tenant", "tenant-a")]))
            .await
            .expect("pending");
        assert!(pending.contains("job-1"));

        let plan = console
            .run(&args("plan", &[("tenant", "tenant-a")]))
            .await
            .expect("plan");
        assert!(plan.contains("authorization_hex"));

        // Reconciliation is refused before dispatch: the operator must first
        // have a dispatched job, which the console reports as an API error.
        let error = console
            .run(&args(
                "reconcile",
                &[
                    ("tenant", "tenant-a"),
                    ("job", "job-1"),
                    ("resolution", "unknown_outcome"),
                    ("reason", "operator_unconfirmed"),
                    ("now", "1700000000002"),
                ],
            ))
            .await
            .expect_err("not dispatched");
        assert!(matches!(error, OpsError::Control(_)));

        let job = console
            .run(&args("job", &[("tenant", "tenant-a"), ("job", "job-1")]))
            .await
            .expect("job");
        assert!(job.contains("created"));
    }

    #[tokio::test]
    async fn an_operator_can_resolve_an_uncertain_send() {
        let dir = TempDir::new();
        let mut console = console_with_transport(&dir, true).await;
        console
            .client
            .submit(console.authed(v1::SubmitRequest {
                api_version: 1,
                job: Some(v1::JobIdentity {
                    api_version: 1,
                    tenant_id: "tenant-a".to_owned(),
                    host_id: "host-1".to_owned(),
                    agent_id: "agent-1".to_owned(),
                    job_id: "job-1".to_owned(),
                    operation_id: "host.uptime.inspect".to_owned(),
                    operation_version: 1,
                    parameter_hash: HASH.to_owned(),
                    playbook_version: 3,
                }),
                ttl_ms: 60_000,
                now_ms: NOW + 1,
                approval_json: Vec::new(),
            }))
            .await
            .expect("submit");
        console
            .client
            .dispatch(console.authed(v1::DispatchRequest {
                api_version: 1,
                tenant_id: "tenant-a".to_owned(),
                session_id: "ses_missing".to_owned(),
                now_ms: NOW + 2,
            }))
            .await
            .expect("dispatch");

        let resolved = console
            .run(&args(
                "reconcile",
                &[
                    ("tenant", "tenant-a"),
                    ("job", "job-1"),
                    ("resolution", "unknown_outcome"),
                    ("reason", "operator_unconfirmed"),
                    ("now", "1700000000003"),
                ],
            ))
            .await
            .expect("reconcile");
        assert!(resolved.contains("unknown_outcome"));
        assert!(resolved.contains("operator_unconfirmed"));
    }
}
