//! Bounded, redacted operational telemetry for the Rust control plane.
//!
//! This is a local library, not OpenTelemetry or Langfuse. It records a bounded
//! set of structured events and counters in memory and can export redacted
//! JSON Lines. Every field map passes through `agent-redaction` before it is
//! stored, so an accidental secret in a code path cannot reach a log or trace.
//!
//! No external exporter, hosted backend, sampling policy, or distributed trace
//! context is implemented.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use agent_redaction::Redactor;
use serde::Serialize;
use serde_json::{Map, Value, json};

pub const DEFAULT_EVENT_CAPACITY: usize = 1_000;
pub const MAX_EVENT_BYTES: usize = 64 * 1024;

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
}
