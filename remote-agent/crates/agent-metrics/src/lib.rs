//! Bounded service-metric storage and a minimal Prometheus text endpoint.
//!
//! The sink keeps the latest sample per series with bounded cardinality and
//! age. The endpoint is a small HTTP/1.1 `GET /metrics` server intended to run
//! beside the control plane that owns the metrics; it is not a full web server
//! and deliberately supports only fixed, bounded requests.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

/// Maximum series retained by the sink.
pub const MAX_SERIES: usize = 65_536;
/// Maximum labels per point.
pub const MAX_LABELS: usize = 16;
/// Maximum metric-name length.
pub const MAX_NAME_CHARS: usize = 128;
/// Maximum label-name length.
pub const MAX_LABEL_NAME_CHARS: usize = 64;
/// Maximum label-value length.
pub const MAX_LABEL_VALUE_CHARS: usize = 256;
/// Maximum rendered exposition size.
pub const MAX_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
/// Maximum accepted HTTP request bytes.
pub const MAX_REQUEST_BYTES: usize = 8 * 1024;

/// Label names a bounded Prometheus series may use. High-cardinality
/// identifiers (job, grant, incident, trace, request, session) are deliberately
/// absent: they belong in access-controlled logs, traces and audit records.
pub const ALLOWED_LABEL_NAMES: &[&str] = &[
    "tenant_id",
    "host_id",
    "agent_id",
    "service_id",
    "instance_id",
    "metric_name",
    "operation_id",
    "risk_class",
    "state",
    "outcome",
    "status",
    "reason_code",
    "verification",
    "tool",
];

#[derive(Debug, thiserror::Error)]
pub enum MetricsError {
    #[error("metric name is invalid")]
    InvalidName,
    #[error("metric label is invalid")]
    InvalidLabel,
    #[error("metric value is not finite")]
    InvalidValue,
    #[error("metric series limit reached")]
    SeriesLimit,
}

impl MetricsError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidName => "metric_name_invalid",
            Self::InvalidLabel => "metric_label_invalid",
            Self::InvalidValue => "metric_value_invalid",
            Self::SeriesLimit => "metric_series_limit",
        }
    }
}

/// One gauge sample.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricPoint {
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub value: f64,
    pub at_unix_ms: u64,
}

impl MetricPoint {
    pub fn new(
        name: impl Into<String>,
        labels: BTreeMap<String, String>,
        value: f64,
        at_unix_ms: u64,
    ) -> Self {
        Self {
            name: name.into(),
            labels,
            value,
            at_unix_ms,
        }
    }

    fn validate(&self) -> Result<(), MetricsError> {
        validate_name(&self.name)?;
        if self.labels.len() > MAX_LABELS {
            return Err(MetricsError::InvalidLabel);
        }
        for (name, value) in &self.labels {
            if name.is_empty()
                || name.chars().count() > MAX_LABEL_NAME_CHARS
                || !name
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '_')
                || !ALLOWED_LABEL_NAMES.contains(&name.as_str())
            {
                return Err(MetricsError::InvalidLabel);
            }
            if value.chars().count() > MAX_LABEL_VALUE_CHARS
                || value
                    .chars()
                    .any(|character| character.is_control() && !matches!(character, '\t' | '\n'))
            {
                return Err(MetricsError::InvalidLabel);
            }
        }
        if !self.value.is_finite() {
            return Err(MetricsError::InvalidValue);
        }
        Ok(())
    }

    fn series_key(&self) -> String {
        let mut key = self.name.clone();
        for (name, value) in &self.labels {
            key.push('\u{1f}');
            key.push_str(name);
            key.push('=');
            key.push_str(value);
        }
        key
    }
}

/// A source of Prometheus text exposition.
pub trait MetricsSource: Send + Sync {
    fn render_prometheus(&self) -> String;
}

#[derive(Debug, Clone)]
struct StoredSample {
    point: MetricPoint,
}

/// Bounded latest-value sink with age-based pruning.
pub struct BoundedMetricSink {
    max_series: usize,
    max_age_ms: u64,
    series: BTreeMap<String, StoredSample>,
    accepted: u64,
    dropped_limit: u64,
    dropped_invalid: u64,
    pruned: u64,
}

impl BoundedMetricSink {
    /// `max_series` is capped at [`MAX_SERIES`]; `max_age_ms` bounds staleness.
    pub fn new(max_series: usize, max_age_ms: u64) -> Self {
        Self {
            max_series: max_series.clamp(1, MAX_SERIES),
            max_age_ms,
            series: BTreeMap::new(),
            accepted: 0,
            dropped_limit: 0,
            dropped_invalid: 0,
            pruned: 0,
        }
    }

    pub fn record(&mut self, point: MetricPoint) -> Result<(), MetricsError> {
        if let Err(error) = point.validate() {
            self.dropped_invalid = self.dropped_invalid.saturating_add(1);
            return Err(error);
        }
        self.prune(point.at_unix_ms);
        let key = point.series_key();
        if !self.series.contains_key(&key) && self.series.len() >= self.max_series {
            self.dropped_limit = self.dropped_limit.saturating_add(1);
            return Err(MetricsError::SeriesLimit);
        }
        self.series.insert(key, StoredSample { point });
        self.accepted = self.accepted.saturating_add(1);
        Ok(())
    }

    pub fn series_count(&self) -> usize {
        self.series.len()
    }

    pub fn accepted(&self) -> u64 {
        self.accepted
    }

    pub fn dropped_limit(&self) -> u64 {
        self.dropped_limit
    }

    pub fn dropped_invalid(&self) -> u64 {
        self.dropped_invalid
    }

    pub fn pruned(&self) -> u64 {
        self.pruned
    }

    fn prune(&mut self, now_ms: u64) {
        if self.max_age_ms == 0 {
            return;
        }
        let before = self.series.len();
        self.series
            .retain(|_, sample| now_ms.saturating_sub(sample.point.at_unix_ms) <= self.max_age_ms);
        self.pruned = self
            .pruned
            .saturating_add((before - self.series.len()) as u64);
    }

    /// Render the current series as Prometheus text exposition (bounded).
    pub fn render_prometheus(&self) -> String {
        let mut output = String::new();
        let mut current_name = "";
        for sample in self.series.values() {
            if sample.point.name != current_name {
                current_name = &sample.point.name;
                let _ = writeln!(output, "# TYPE {current_name} gauge");
            }
            let _ = write!(output, "{current_name}");
            if !sample.point.labels.is_empty() {
                output.push('{');
                let mut first = true;
                for (name, value) in &sample.point.labels {
                    if !first {
                        output.push(',');
                    }
                    first = false;
                    let _ = write!(output, "{name}=\"{}\"", escape_label(value));
                }
                output.push('}');
            }
            let _ = writeln!(output, " {}", format_value(sample.point.value));
            if output.len() >= MAX_OUTPUT_BYTES {
                output.push_str("# truncated\n");
                break;
            }
        }
        output
    }
}

impl MetricsSource for BoundedMetricSink {
    fn render_prometheus(&self) -> String {
        BoundedMetricSink::render_prometheus(self)
    }
}

fn format_value(value: f64) -> String {
    if value == value.trunc() && value.abs() < 1e15 {
        format!("{value:.0}")
    } else {
        format!("{value}")
    }
}

fn escape_label(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => output.push_str("\\\\"),
            '"' => output.push_str("\\\""),
            '\n' => output.push_str("\\n"),
            other => output.push(other),
        }
    }
    output
}

fn validate_name(name: &str) -> Result<(), MetricsError> {
    if name.is_empty()
        || name.chars().count() > MAX_NAME_CHARS
        || !name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | ':'))
        || !name.chars().next().is_some_and(|character| {
            character.is_ascii_alphabetic() || matches!(character, '_' | ':')
        })
    {
        return Err(MetricsError::InvalidName);
    }
    Ok(())
}

/// Handle to a running metrics endpoint.
pub struct MetricsHttpServer {
    address: SocketAddr,
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl MetricsHttpServer {
    /// Bind and serve on a background thread. Port `0` selects an ephemeral port.
    pub fn start(address: SocketAddr, source: Arc<dyn MetricsSource>) -> std::io::Result<Self> {
        let listener = TcpListener::bind(address)?;
        listener.set_nonblocking(true)?;
        let local = listener.local_addr()?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = shutdown.clone();
        let thread = std::thread::Builder::new()
            .name("metrics-endpoint".to_owned())
            .spawn(move || serve(listener, source, flag))?;
        Ok(Self {
            address: local,
            shutdown,
            thread: Some(thread),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Stop accepting connections and join the worker.
    pub fn stop(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for MetricsHttpServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }
}

fn serve(listener: TcpListener, source: Arc<dyn MetricsSource>, shutdown: Arc<AtomicBool>) {
    while !shutdown.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _peer)) => handle(stream, source.as_ref()),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => break,
        }
    }
}

fn handle(mut stream: TcpStream, source: &dyn MetricsSource) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    let request = match read_request(&mut stream) {
        Ok(request) => request,
        Err(status) => {
            let _ = respond(
                &mut stream,
                status,
                "text/plain; charset=utf-8",
                b"bad request\n",
            );
            return;
        }
    };
    let mut parts = request.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    if method != "GET" {
        let _ = respond(
            &mut stream,
            405,
            "text/plain; charset=utf-8",
            b"method not allowed\n",
        );
        return;
    }
    match path {
        "/metrics" => {
            let body = source.render_prometheus();
            let body = if body.len() > MAX_OUTPUT_BYTES {
                &body[..floor_char_boundary(&body, MAX_OUTPUT_BYTES)]
            } else {
                &body
            };
            let _ = respond(
                &mut stream,
                200,
                "text/plain; version=0.0.4; charset=utf-8",
                body.as_bytes(),
            );
        }
        "/healthz" => {
            let _ = respond(&mut stream, 200, "text/plain; charset=utf-8", b"ok\n");
        }
        _ => {
            let _ = respond(
                &mut stream,
                404,
                "text/plain; charset=utf-8",
                b"not found\n",
            );
        }
    }
}

fn floor_char_boundary(value: &str, mut index: usize) -> usize {
    if index >= value.len() {
        return value.len();
    }
    while index > 0 && !value.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn read_request(stream: &mut TcpStream) -> Result<String, u16> {
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let read = stream.read(&mut chunk).map_err(|_| 400u16)?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.len() > MAX_REQUEST_BYTES {
            return Err(413);
        }
        if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    String::from_utf8(buffer).map_err(|_| 400)
}

fn respond(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        _ => "Error",
    };
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

#[cfg(test)]
mod tests;
