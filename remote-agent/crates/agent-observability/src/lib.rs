//! Bounded, redacted operational telemetry for the Rust control plane.
//!
//! This is a local library, not OpenTelemetry or Langfuse. It records a bounded
//! set of structured events and counters in memory and can export redacted
//! JSON Lines. Every field map passes through `agent-redaction` before it is
//! stored, so an accidental secret in a code path cannot reach a log or trace.
//!
//! A bounded OTLP/HTTP JSON trace exporter and W3C trace context live in the
//! `otlp` module. No hosted backend, sampling policy, or OpenTelemetry SDK is
//! integrated.

mod otlp;

pub use otlp::{
    ExportError, ExportStats, MAX_ATTRIBUTE_CHARS, MAX_ATTRIBUTES, MAX_ENDPOINT_CHARS,
    MAX_NAME_CHARS, MAX_SPANS_PER_BATCH, OtlpHttpExporter, SpanRecord, SpanStatus, TraceContext,
};

use std::collections::{BTreeMap, VecDeque};
use std::io::Write;
use std::sync::{Arc, Mutex};

use agent_redaction::Redactor;
use serde::Serialize;
use serde_json::{Map, Value, json};

pub const DEFAULT_EVENT_CAPACITY: usize = 1_000;
pub const MAX_EVENT_BYTES: usize = 64 * 1024;
pub const MAX_LOG_LINE_BYTES: usize = 16 * 1024;
pub const MAX_LOG_EVENT_CHARS: usize = 128;

/// Ordered log severity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

impl LogLevel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }
}

/// Minimal structured JSON logger with redaction and a hard line bound.
///
/// It is not `tracing` or OpenTelemetry: one JSON object per line, written to a
/// caller-supplied sink. Fields are redacted before serialization, and an
/// oversized record is replaced with a bounded marker rather than written
/// partially.
pub struct JsonLogger {
    level: LogLevel,
    sink: Mutex<Box<dyn Write + Send>>,
    redactor: Redactor,
}

impl std::fmt::Debug for JsonLogger {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("JsonLogger")
            .field("level", &self.level)
            .field("sink", &"<dynamic>")
            .finish()
    }
}

impl JsonLogger {
    pub fn new(level: LogLevel, sink: Box<dyn Write + Send>) -> Self {
        Self {
            level,
            sink: Mutex::new(sink),
            redactor: Redactor::new(),
        }
    }

    pub fn stderr(level: LogLevel) -> Self {
        Self::new(level, Box::new(std::io::stderr()))
    }

    pub fn level(&self) -> LogLevel {
        self.level
    }

    pub fn enabled(&self, level: LogLevel) -> bool {
        level >= self.level
    }

    pub fn log(&self, level: LogLevel, event: &str, fields: Map<String, Value>) {
        if !self.enabled(level) {
            return;
        }
        let event: String = event.chars().take(MAX_LOG_EVENT_CHARS).collect();
        let redacted = self.redactor.redact_json(&Value::Object(fields));
        let mut record = json!({
            "ts": now_unix_ms(),
            "level": level.as_str(),
            "event": event,
            "fields": redacted,
        });
        let mut line = serde_json::to_vec(&record).unwrap_or_default();
        if line.len() > MAX_LOG_LINE_BYTES {
            let field_count = record["fields"]
                .as_object()
                .map(Map::len)
                .unwrap_or_default();
            record["fields"] = json!({"truncated": true, "field_count": field_count});
            line = serde_json::to_vec(&record).unwrap_or_default();
        }
        if line.len() > MAX_LOG_LINE_BYTES {
            return;
        }
        line.push(b'\n');
        if let Ok(mut sink) = self.sink.lock() {
            let _ = sink.write_all(&line);
            let _ = sink.flush();
        }
    }

    pub fn debug(&self, event: &str, fields: Map<String, Value>) {
        self.log(LogLevel::Debug, event, fields);
    }

    pub fn info(&self, event: &str, fields: Map<String, Value>) {
        self.log(LogLevel::Info, event, fields);
    }

    pub fn warn(&self, event: &str, fields: Map<String, Value>) {
        self.log(LogLevel::Warn, event, fields);
    }

    pub fn error(&self, event: &str, fields: Map<String, Value>) {
        self.log(LogLevel::Error, event, fields);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventCategory {
    Control,
    Api,
    Gateway,
    Dispatch,
    Pki,
}

impl EventCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Api => "api",
            Self::Gateway => "gateway",
            Self::Dispatch => "dispatch",
            Self::Pki => "pki",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventOutcome {
    Accepted,
    Denied,
    Failed,
    Uncertain,
    Reconciled,
}

impl EventOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Denied => "denied",
            Self::Failed => "failed",
            Self::Uncertain => "uncertain",
            Self::Reconciled => "reconciled",
        }
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum ObservabilityError {
    #[error("event is larger than the {MAX_EVENT_BYTES}-byte bound")]
    EventTooLarge(usize),
    #[error("recorder state is poisoned")]
    Poisoned,
}

#[derive(Debug, Clone, Serialize)]
pub struct Event {
    pub sequence: u64,
    pub timestamp_unix_ms: u64,
    pub category: EventCategory,
    pub outcome: EventOutcome,
    pub code: String,
    pub fields: BTreeMap<String, Value>,
}

struct State {
    next_sequence: u64,
    events: VecDeque<Event>,
    counters: BTreeMap<String, u64>,
    dropped: u64,
}

/// Cloneable handle to a bounded, redacting event recorder.
#[derive(Clone)]
pub struct Recorder {
    state: Arc<Mutex<State>>,
    capacity: usize,
    redactor: Redactor,
}

impl std::fmt::Debug for Recorder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Recorder")
            .field("capacity", &self.capacity)
            .field(
                "events",
                &self
                    .state
                    .lock()
                    .map(|state| state.events.len())
                    .unwrap_or(0),
            )
            .field("fields", &"<redacted>")
            .finish()
    }
}

impl Default for Recorder {
    fn default() -> Self {
        Self::new(DEFAULT_EVENT_CAPACITY)
    }
}

impl Recorder {
    pub fn new(capacity: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                next_sequence: 0,
                events: VecDeque::new(),
                counters: BTreeMap::new(),
                dropped: 0,
            })),
            capacity: capacity.max(1),
            redactor: Redactor::new(),
        }
    }

    /// Record one event. Field values are redacted before they enter memory.
    pub fn record(
        &self,
        category: EventCategory,
        outcome: EventOutcome,
        code: impl Into<String>,
        fields: Map<String, Value>,
    ) -> Result<u64, ObservabilityError> {
        let redacted = self.redactor.redact_json(&Value::Object(fields));
        let bytes = serde_json::to_vec(&redacted)
            .map_err(|_| ObservabilityError::EventTooLarge(usize::MAX))?;
        if bytes.len() > MAX_EVENT_BYTES {
            return Err(ObservabilityError::EventTooLarge(bytes.len()));
        }
        let fields = redacted
            .as_object()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect();
        let mut state = self
            .state
            .lock()
            .map_err(|_| ObservabilityError::Poisoned)?;
        let sequence = state.next_sequence;
        state.next_sequence += 1;
        state.events.push_back(Event {
            sequence,
            timestamp_unix_ms: now_unix_ms(),
            category,
            outcome,
            code: code.into(),
            fields,
        });
        while state.events.len() > self.capacity {
            state.events.pop_front();
            state.dropped += 1;
        }
        *state
            .counters
            .entry(format!("{}:{}", category.as_str(), outcome.as_str()))
            .or_default() += 1;
        Ok(sequence)
    }

    pub fn event_count(&self) -> usize {
        self.state
            .lock()
            .map(|state| state.events.len())
            .unwrap_or(0)
    }

    pub fn dropped_count(&self) -> u64 {
        self.state.lock().map(|state| state.dropped).unwrap_or(0)
    }

    pub fn counters(&self) -> BTreeMap<String, u64> {
        self.state
            .lock()
            .map(|state| state.counters.clone())
            .unwrap_or_default()
    }

    /// Snapshot the retained events. The returned values were redacted at
    /// record time.
    pub fn events(&self) -> Vec<Event> {
        self.state
            .lock()
            .map(|state| state.events.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Export retained events as JSON Lines.
    pub fn export_jsonl(&self) -> String {
        self.events()
            .into_iter()
            .filter_map(|event| serde_json::to_string(&event).ok())
            .collect::<Vec<_>>()
            .join("\n")
    }

    pub fn clear(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.events.clear();
            state.counters.clear();
        }
    }

    /// A structured snapshot for tests and local diagnostics.
    pub fn summary(&self) -> Value {
        let state = self.state.lock();
        json!({
            "events": state.as_ref().map(|s| s.events.len()).unwrap_or(0),
            "dropped": state.as_ref().map(|s| s.dropped).unwrap_or(0),
            "counters": state.as_ref().map(|s| s.counters.clone()).unwrap_or_default()
        })
    }
}

pub fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn secrets_are_redacted_before_an_event_is_stored() {
        let recorder = Recorder::default();
        recorder
            .record(
                EventCategory::Gateway,
                EventOutcome::Accepted,
                "control.submit",
                Map::from_iter([
                    ("job_id".to_owned(), json!("job-1")),
                    ("note".to_owned(), json!("token=abc123 password=hunter2")),
                ]),
            )
            .expect("record");
        let export = recorder.export_jsonl();
        assert!(export.contains("job-1"));
        assert!(!export.contains("abc123"));
        assert!(!export.contains("hunter2"));
        assert!(export.contains("[REDACTED]"));
    }

    #[test]
    fn bounded_load_and_counters_are_deterministic() {
        let recorder = Recorder::new(32);
        for index in 0..200 {
            recorder
                .record(
                    EventCategory::Dispatch,
                    if index % 7 == 0 {
                        EventOutcome::Failed
                    } else {
                        EventOutcome::Accepted
                    },
                    "dispatch",
                    Map::from_iter([("index".to_owned(), json!(index))]),
                )
                .expect("record");
        }
        assert_eq!(recorder.event_count(), 32);
        assert_eq!(recorder.dropped_count(), 168);
        let counters = recorder.counters();
        assert_eq!(counters["dispatch:accepted"], 171);
        assert_eq!(counters["dispatch:failed"], 29);
        let events = recorder.events();
        assert_eq!(events.first().expect("first").sequence, 168);
        assert_eq!(events.last().expect("last").sequence, 199);
    }

    #[test]
    fn an_oversized_event_is_refused_whole() {
        let recorder = Recorder::default();
        let wide: Map<String, Value> = (0..8_000)
            .map(|index| (format!("k{index}"), json!(index)))
            .collect();
        let error = recorder
            .record(EventCategory::Api, EventOutcome::Denied, "oversized", wide)
            .expect_err("too large");
        assert!(matches!(error, ObservabilityError::EventTooLarge(_)));
        assert_eq!(recorder.event_count(), 0);

        // The redactor's oversized marker keeps ordinary large input bounded
        // instead of storing a partial secret.
        let large = "y".repeat(MAX_EVENT_BYTES + 1);
        recorder
            .record(
                EventCategory::Api,
                EventOutcome::Accepted,
                "large",
                Map::from_iter([("blob".to_owned(), json!(large))]),
            )
            .expect("bounded record");
        assert!(recorder.export_jsonl().contains("REDACTED_OVERSIZED_INPUT"));
    }

    #[derive(Clone)]
    struct SharedSink(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedSink {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("sink").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn logger(level: LogLevel) -> (JsonLogger, SharedSink) {
        let sink = SharedSink(Arc::new(Mutex::new(Vec::new())));
        (JsonLogger::new(level, Box::new(sink.clone())), sink)
    }

    fn output(sink: &SharedSink) -> String {
        String::from_utf8(sink.0.lock().expect("sink").clone()).expect("utf8")
    }

    #[test]
    fn levels_filter_and_records_are_structured_json() {
        let (logger, sink) = logger(LogLevel::Info);
        logger.debug("hidden", Map::new());
        logger.info(
            "started",
            Map::from_iter([("service".to_owned(), json!("agent"))]),
        );
        logger.error("failed", Map::from_iter([("code".to_owned(), json!("x"))]));
        let lines: Vec<&str> = output(&sink)
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>()
            .leak()
            .iter()
            .map(|s| s.as_str())
            .collect();
        assert_eq!(lines.len(), 2);
        let first: Value = serde_json::from_str(lines[0]).expect("json");
        assert_eq!(first["level"], json!("info"));
        assert_eq!(first["event"], json!("started"));
        assert_eq!(first["fields"]["service"], json!("agent"));
    }

    #[test]
    fn fields_are_redacted_before_writing() {
        let (logger, sink) = logger(LogLevel::Debug);
        logger.info(
            "enrollment",
            Map::from_iter([
                ("agent_id".to_owned(), json!("agent-1")),
                ("token".to_owned(), json!("enr_secret")),
                ("nested".to_owned(), json!({"password": "hunter2", "ok": 1})),
            ]),
        );
        let written = output(&sink);
        assert!(written.contains("agent-1"));
        assert!(!written.contains("enr_secret"));
        assert!(!written.contains("hunter2"));
        assert!(written.contains("[REDACTED]"));
    }

    #[test]
    fn an_oversized_record_is_replaced_with_a_bounded_marker() {
        let (logger, sink) = logger(LogLevel::Info);
        let mut fields = Map::new();
        for index in 0..4_000 {
            fields.insert(format!("key{index}"), json!(index));
        }
        logger.info("wide", fields);
        let written = output(&sink);
        assert!(written.len() <= MAX_LOG_LINE_BYTES);
        let record: Value = serde_json::from_str(written.trim()).expect("json");
        assert_eq!(record["fields"]["truncated"], json!(true));
        assert_eq!(record["fields"]["field_count"], json!(4_000));
    }

    #[test]
    fn concurrent_writers_produce_whole_lines() {
        let (logger, sink) = logger(LogLevel::Info);
        let logger = Arc::new(logger);
        let mut handles = Vec::new();
        for worker in 0..4 {
            let logger = Arc::clone(&logger);
            handles.push(std::thread::spawn(move || {
                for index in 0..50 {
                    logger.info(
                        "tick",
                        Map::from_iter([
                            ("worker".to_owned(), json!(worker)),
                            ("index".to_owned(), json!(index)),
                        ]),
                    );
                }
            }));
        }
        for handle in handles {
            handle.join().expect("join");
        }
        let written = output(&sink);
        let lines: Vec<&str> = written.lines().collect();
        assert_eq!(lines.len(), 200);
        for line in lines {
            let record: Value = serde_json::from_str(line).expect("whole line");
            assert_eq!(record["event"], json!("tick"));
        }
    }
}
