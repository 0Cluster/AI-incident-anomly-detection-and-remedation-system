//! Bounded OTLP/HTTP trace export and W3C trace context.
//!
//! This is a protocol adapter, not an OpenTelemetry SDK integration. Spans are
//! caller-supplied, attributes are redacted, batches and retries are bounded,
//! and every failure is isolated from the caller.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use agent_redaction::Redactor;
use serde_json::{Map, Value, json};

pub const MAX_SPANS_PER_BATCH: usize = 256;
pub const MAX_ATTRIBUTE_CHARS: usize = 2_000;
pub const MAX_ATTRIBUTES: usize = 32;
pub const MAX_ENDPOINT_CHARS: usize = 512;
pub const MAX_NAME_CHARS: usize = 512;

#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    #[error("OTLP endpoint is invalid")]
    InvalidEndpoint,
    #[error("OTLP HTTP client could not be built")]
    Client,
}

/// W3C trace context (version 00).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceContext {
    trace_id: String,
    span_id: String,
    flags: String,
}

impl TraceContext {
    pub fn new_root() -> Self {
        Self {
            trace_id: random_hex(16),
            span_id: random_hex(8),
            flags: "01".to_owned(),
        }
    }

    pub fn child(&self) -> Self {
        Self {
            trace_id: self.trace_id.clone(),
            span_id: random_hex(8),
            flags: self.flags.clone(),
        }
    }

    pub fn parse(traceparent: &str) -> Option<Self> {
        if traceparent.len() > 128 {
            return None;
        }
        let lower = traceparent.trim().to_ascii_lowercase();
        let mut parts = lower.split('-');
        let (Some("00"), Some(trace_id), Some(span_id), Some(flags), None) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            return None;
        };
        if trace_id.len() != 32
            || span_id.len() != 16
            || flags.len() != 2
            || !is_hex(trace_id)
            || !is_hex(span_id)
            || !is_hex(flags)
            || trace_id.bytes().all(|byte| byte == b'0')
            || span_id.bytes().all(|byte| byte == b'0')
        {
            return None;
        }
        Some(Self {
            trace_id: trace_id.to_owned(),
            span_id: span_id.to_owned(),
            flags: flags.to_owned(),
        })
    }

    pub fn traceparent(&self) -> String {
        format!("00-{}-{}-{}", self.trace_id, self.span_id, self.flags)
    }

    pub fn trace_id(&self) -> &str {
        &self.trace_id
    }

    pub fn span_id(&self) -> &str {
        &self.span_id
    }
}

/// One finished span with caller-supplied, already bounded fields.
#[derive(Debug, Clone)]
pub struct SpanRecord {
    pub context: TraceContext,
    pub parent_span_id: Option<String>,
    pub name: String,
    pub start_unix_nano: u64,
    pub end_unix_nano: u64,
    pub status: SpanStatus,
    pub attributes: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanStatus {
    Ok,
    Error,
}

impl SpanRecord {
    pub fn validate(&self) -> bool {
        !self.name.is_empty()
            && self.name.chars().count() <= MAX_NAME_CHARS
            && self.end_unix_nano >= self.start_unix_nano
            && self.attributes.len() <= MAX_ATTRIBUTES
            && self
                .attributes
                .values()
                .all(|value| value.chars().count() <= MAX_ATTRIBUTE_CHARS)
    }
}

/// Cumulative exporter counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExportStats {
    pub exported_spans: u64,
    pub dropped_spans: u64,
    pub failed_requests: u64,
}

/// OTLP/HTTP JSON exporter with bounded batches and retries.
pub struct OtlpHttpExporter {
    uri: String,
    service_name: String,
    headers: BTreeMap<String, String>,
    agent: ureq::Agent,
    max_batch: usize,
    max_retries: u32,
    retry_delay_ms: u64,
    redactor: Redactor,
    stats: Mutex<ExportStats>,
}

impl std::fmt::Debug for OtlpHttpExporter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OtlpHttpExporter")
            .field("uri", &self.uri)
            .field("service_name", &self.service_name)
            .field("max_batch", &self.max_batch)
            .field("max_retries", &self.max_retries)
            .field("stats", &self.stats())
            .finish()
    }
}

impl OtlpHttpExporter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoint: &str,
        service_name: &str,
        headers: BTreeMap<String, String>,
        timeout: Duration,
        max_retries: u32,
        retry_delay_ms: u64,
        max_batch: usize,
    ) -> Result<Self, ExportError> {
        if endpoint.is_empty()
            || endpoint.len() > MAX_ENDPOINT_CHARS
            || !(endpoint.starts_with("https://") || endpoint.starts_with("http://"))
        {
            return Err(ExportError::InvalidEndpoint);
        }
        let base = endpoint.trim_end_matches('/');
        let uri = if base.ends_with("/v1/traces") {
            base.to_owned()
        } else {
            format!("{base}/v1/traces")
        };
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(timeout)
            .timeout_read(timeout)
            .build();
        Ok(Self {
            uri,
            service_name: service_name.chars().take(128).collect(),
            headers,
            agent,
            max_batch: max_batch.clamp(1, MAX_SPANS_PER_BATCH),
            max_retries: max_retries.min(5),
            retry_delay_ms: retry_delay_ms.min(5_000),
            redactor: Redactor::new(),
            stats: Mutex::new(ExportStats::default()),
        })
    }

    pub fn stats(&self) -> ExportStats {
        self.stats.lock().map(|stats| *stats).unwrap_or_default()
    }

    /// Export at most `max_batch` spans; returns the number accepted.
    pub fn export(&self, spans: &[SpanRecord]) -> usize {
        let batch: Vec<&SpanRecord> = spans
            .iter()
            .filter(|span| span.validate())
            .take(self.max_batch)
            .collect();
        if batch.is_empty() {
            return 0;
        }
        let payload = match serde_json::to_vec(&self.document(&batch)) {
            Ok(payload) => payload,
            Err(_) => {
                self.record(|stats| stats.dropped_spans += batch.len() as u64);
                return 0;
            }
        };
        let mut last_status = None;
        for attempt in 0..=self.max_retries {
            let mut request = self
                .agent
                .post(&self.uri)
                .set("Content-Type", "application/json");
            for (key, value) in &self.headers {
                request = request.set(key, value);
            }
            match request.send_bytes(&payload) {
                Ok(_) => {
                    self.record(|stats| stats.exported_spans += batch.len() as u64);
                    return batch.len();
                }
                Err(ureq::Error::Status(status, _)) => {
                    last_status = Some(status);
                    if !retryable(status) || attempt == self.max_retries {
                        break;
                    }
                }
                Err(_) => {
                    if attempt == self.max_retries {
                        break;
                    }
                }
            }
            if self.retry_delay_ms > 0 {
                std::thread::sleep(Duration::from_millis(
                    self.retry_delay_ms.saturating_mul(1 << attempt.min(5)),
                ));
            }
        }
        let _ = last_status;
        self.record(|stats| {
            stats.dropped_spans += batch.len() as u64;
            stats.failed_requests += 1;
        });
        0
    }

    fn record(&self, update: impl FnOnce(&mut ExportStats)) {
        if let Ok(mut stats) = self.stats.lock() {
            update(&mut stats);
        }
    }

    fn document(&self, spans: &[&SpanRecord]) -> Value {
        let mut otlp_spans = Vec::with_capacity(spans.len());
        for span in spans {
            let mut entry = Map::new();
            entry.insert("traceId".to_owned(), json!(span.context.trace_id()));
            entry.insert("spanId".to_owned(), json!(span.context.span_id()));
            if let Some(parent) = &span.parent_span_id
                && !parent.is_empty()
            {
                entry.insert("parentSpanId".to_owned(), json!(parent));
            }
            entry.insert("name".to_owned(), json!(span.name));
            entry.insert("kind".to_owned(), json!(2));
            entry.insert(
                "startTimeUnixNano".to_owned(),
                json!(span.start_unix_nano.to_string()),
            );
            entry.insert(
                "endTimeUnixNano".to_owned(),
                json!(span.end_unix_nano.to_string()),
            );
            entry.insert("attributes".to_owned(), self.attributes(&span.attributes));
            entry.insert(
                "status".to_owned(),
                json!({"code": if span.status == SpanStatus::Error { 2 } else { 1 }}),
            );
            otlp_spans.push(Value::Object(entry));
        }
        json!({
            "resourceSpans": [{
                "resource": {"attributes": self.attributes(&BTreeMap::from([
                    ("service.name".to_owned(), self.service_name.clone()),
                    ("telemetry.sdk.language".to_owned(), "rust".to_owned()),
                ]))},
                "scopeSpans": [{"spans": otlp_spans}],
            }],
        })
    }

    fn attributes(&self, attributes: &BTreeMap<String, String>) -> Value {
        let input: Map<String, Value> = attributes
            .iter()
            .map(|(key, value)| (key.clone(), json!(value)))
            .collect();
        let redacted = self.redactor.redact_json(&Value::Object(input));
        let Value::Object(redacted) = redacted else {
            return json!([]);
        };
        Value::Array(
            redacted
                .into_iter()
                .map(|(key, value)| {
                    let text: String = match value {
                        Value::String(text) => text.chars().take(MAX_ATTRIBUTE_CHARS).collect(),
                        other => other
                            .to_string()
                            .chars()
                            .take(MAX_ATTRIBUTE_CHARS)
                            .collect(),
                    };
                    json!({"key": key.chars().take(128).collect::<String>(),
                           "value": {"stringValue": text}})
                })
                .collect(),
        )
    }
}

fn retryable(status: u16) -> bool {
    matches!(status, 429 | 500 | 502 | 503 | 504)
}

fn is_hex(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn random_hex(bytes: usize) -> String {
    let mut value = vec![0u8; bytes];
    let _ = getrandom::fill(&mut value);
    let mut output = String::with_capacity(bytes * 2);
    for byte in value {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn trace_context_round_trips_and_rejects_invalid_values() {
        let root = TraceContext::new_root();
        let child = root.child();
        assert_eq!(child.trace_id(), root.trace_id());
        assert_ne!(child.span_id(), root.span_id());
        assert_eq!(
            TraceContext::parse(&child.traceparent()),
            Some(child.clone())
        );
        assert_eq!(
            TraceContext::parse("00-00000000000000000000000000000000-00f067aa0ba902b7-01"),
            None
        );
        assert_eq!(
            TraceContext::parse("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
            None
        );
        assert_eq!(TraceContext::parse("not-a-traceparent"), None);
    }

    #[test]
    fn span_validation_is_bounded() {
        let context = TraceContext::new_root();
        let mut span = SpanRecord {
            context,
            parent_span_id: None,
            name: "agent.session.open".to_owned(),
            start_unix_nano: 10,
            end_unix_nano: 20,
            status: SpanStatus::Ok,
            attributes: BTreeMap::new(),
        };
        assert!(span.validate());
        span.end_unix_nano = 5;
        assert!(!span.validate());
        span.end_unix_nano = 20;
        span.name = String::new();
        assert!(!span.validate());
    }

    #[test]
    fn invalid_endpoint_is_rejected() {
        assert!(matches!(
            OtlpHttpExporter::new(
                "collector.local",
                "agent",
                BTreeMap::new(),
                Duration::from_secs(1),
                0,
                0,
                16
            ),
            Err(ExportError::InvalidEndpoint)
        ));
    }

    struct Stub {
        address: std::net::SocketAddr,
        requests: Arc<Mutex<Vec<String>>>,
        shutdown: Arc<std::sync::atomic::AtomicBool>,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl Drop for Stub {
        fn drop(&mut self) {
            self.shutdown
                .store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    fn stub(statuses: Vec<u16>) -> Stub {
        use std::io::{Read, Write};
        use std::sync::atomic::{AtomicBool, Ordering};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.set_nonblocking(true).expect("nonblocking");
        let address = listener.local_addr().expect("address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = shutdown.clone();
        let thread = std::thread::spawn(move || {
            let mut statuses = statuses.into_iter();
            while !flag.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buffer = Vec::new();
                        let mut chunk = [0u8; 4096];
                        loop {
                            match stream.read(&mut chunk) {
                                Ok(0) | Err(_) => break,
                                Ok(read) => {
                                    buffer.extend_from_slice(&chunk[..read]);
                                    if let Some(end) = find_header_end(&buffer) {
                                        let head = String::from_utf8_lossy(&buffer[..end]);
                                        let length = head
                                            .lines()
                                            .find_map(|line| {
                                                line.to_ascii_lowercase()
                                                    .strip_prefix("content-length:")
                                                    .and_then(|value| {
                                                        value.trim().parse::<usize>().ok()
                                                    })
                                            })
                                            .unwrap_or(0);
                                        if buffer.len() >= end + 4 + length {
                                            let body = String::from_utf8_lossy(
                                                &buffer[end + 4..end + 4 + length],
                                            )
                                            .to_string();
                                            recorded.lock().expect("requests").push(body);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        let status = statuses.next().unwrap_or(200);
                        let _ = stream.write_all(
                            format!("HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .as_bytes(),
                        );
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Stub {
            address,
            requests,
            shutdown,
            thread: Some(thread),
        }
    }

    fn find_header_end(buffer: &[u8]) -> Option<usize> {
        buffer.windows(4).position(|window| window == b"\r\n\r\n")
    }

    fn span(name: &str, attributes: BTreeMap<String, String>) -> SpanRecord {
        SpanRecord {
            context: TraceContext::new_root(),
            parent_span_id: None,
            name: name.to_owned(),
            start_unix_nano: 1_700_000_000_000_000_000,
            end_unix_nano: 1_700_000_000_001_000_000,
            status: SpanStatus::Ok,
            attributes,
        }
    }

    #[test]
    fn exports_bounded_redacted_otlp_json() {
        let stub = stub(vec![200, 200]);
        let exporter = OtlpHttpExporter::new(
            &format!("http://{}", stub.address),
            "agent",
            BTreeMap::new(),
            Duration::from_secs(2),
            0,
            0,
            2,
        )
        .expect("exporter");
        let mut attributes = BTreeMap::new();
        attributes.insert("authorization".to_owned(), "Bearer super-secret".to_owned());
        let spans = vec![
            span("one", attributes.clone()),
            span("two", attributes),
            span("three", BTreeMap::new()),
        ];
        assert_eq!(exporter.export(&spans), 2);
        assert_eq!(exporter.stats().exported_spans, 2);
        assert_eq!(exporter.stats().dropped_spans, 0);
        let requests = stub.requests.lock().expect("requests");
        assert_eq!(requests.len(), 1);
        let document: Value = serde_json::from_str(&requests[0]).expect("json");
        let text = document.to_string();
        assert!(text.contains("\"traceId\""));
        assert!(text.contains("service.name"));
        assert!(!text.contains("super-secret"));
        let otlp_span = &document["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(otlp_span["kind"], 2);
        assert_eq!(otlp_span["status"]["code"], 1);
    }

    #[test]
    fn retries_retryable_status_then_succeeds() {
        let stub = stub(vec![503, 200]);
        let exporter = OtlpHttpExporter::new(
            &format!("http://{}", stub.address),
            "agent",
            BTreeMap::new(),
            Duration::from_secs(2),
            1,
            1,
            8,
        )
        .expect("exporter");
        assert_eq!(exporter.export(&[span("one", BTreeMap::new())]), 1);
        assert_eq!(exporter.stats().failed_requests, 0);
        assert_eq!(stub.requests.lock().expect("requests").len(), 2);
    }

    #[test]
    fn non_retryable_failure_is_isolated() {
        let stub = stub(vec![400]);
        let exporter = OtlpHttpExporter::new(
            &format!("http://{}", stub.address),
            "agent",
            BTreeMap::new(),
            Duration::from_secs(2),
            2,
            0,
            8,
        )
        .expect("exporter");
        assert_eq!(exporter.export(&[span("one", BTreeMap::new())]), 0);
        assert_eq!(exporter.stats().dropped_spans, 1);
        assert_eq!(exporter.stats().failed_requests, 1);
        assert_eq!(stub.requests.lock().expect("requests").len(), 1);
    }
}
