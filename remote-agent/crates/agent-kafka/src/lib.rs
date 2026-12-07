//! Bounded publication of service metrics to Kafka.
//!
//! The control plane is authoritative for received telemetry. Publishing is a
//! downstream projection: a broker failure is reported but never rewrites the
//! durable control store, and never causes an agent result to be rejected.

use agent_control::ManagedMetricSample;
use async_trait::async_trait;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;

pub const SERVICES_METRICS_TOPIC: &str = "services.metrics.v1";
/// Maximum bytes for one flat sample message.
pub const MAX_SAMPLE_BYTES: usize = 16 * 1024;
/// Maximum samples published for one received report.
pub const MAX_SAMPLES_PER_REPORT: usize = 1_024;

#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    #[error("metric payload is invalid: {0}")]
    InvalidPayload(&'static str),
    #[error("broker rejected the record: {0}")]
    Broker(String),
}

/// Client-side seam. Tests use a recording publisher; production uses Kafka.
#[async_trait]
pub trait MetricPublisher: Send + Sync {
    async fn publish(&self, topic: &str, key: &str, payload: &[u8]) -> Result<(), PublishError>;
}

pub struct KafkaMetricProducer {
    producer: FutureProducer,
    timeout: Duration,
}

impl KafkaMetricProducer {
    pub fn new(bootstrap_servers: &str, client_id: &str) -> Result<Self, PublishError> {
        if bootstrap_servers.is_empty() || bootstrap_servers.len() > 512 {
            return Err(PublishError::InvalidPayload("bootstrap_servers"));
        }
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("client.id", client_id)
            .set("message.timeout.ms", "5000")
            .create()
            .map_err(|error| PublishError::Broker(error.to_string()))?;
        Ok(Self {
            producer,
            timeout: Duration::from_secs(5),
        })
    }
}

#[async_trait]
impl MetricPublisher for KafkaMetricProducer {
    async fn publish(&self, topic: &str, key: &str, payload: &[u8]) -> Result<(), PublishError> {
        if topic.is_empty()
            || key.is_empty()
            || payload.is_empty()
            || payload.len() > MAX_SAMPLE_BYTES
        {
            return Err(PublishError::InvalidPayload("record"));
        }
        self.producer
            .send(
                FutureRecord::to(topic).key(key).payload(payload),
                self.timeout,
            )
            .await
            .map(|_| ())
            .map_err(|(error, _)| PublishError::Broker(error.to_string()))
    }
}

/// One flat sample in the shape consumed by Flink's
/// `ServiceMetricDeserializationSchema`. Values are finite by construction in
/// the control store; unknown or negative values are skipped.
pub fn service_metric_payload(
    tenant_id: &str,
    host_id: &str,
    sample: &ManagedMetricSample,
) -> Vec<(String, Vec<u8>)> {
    let mut values = Vec::with_capacity(8);
    fn add(values: &mut Vec<(&'static str, f64)>, metric: &'static str, value: f64) {
        if value.is_finite() && value >= 0.0 {
            values.push((metric, value));
        }
    }
    if let Some(value) = sample.cpu_percent {
        add(&mut values, "cpu.percent", value);
    }
    if let Some(value) = sample.rss_kib {
        add(&mut values, "memory.rss_kib", value as f64);
    }
    if let Some(value) = sample.threads {
        add(&mut values, "threads", value as f64);
    }
    if let Some(value) = sample.fd_count {
        add(&mut values, "fds", value as f64);
    }
    if let Some(value) = sample.uptime_ms {
        add(&mut values, "uptime_ms", value as f64);
    }
    if let Some(value) = sample.vsz_kib {
        add(&mut values, "memory.vsz_kib", value as f64);
    }
    if let Some(value) = sample.io_read_bytes {
        add(&mut values, "io.read_bytes", value as f64);
    }
    if let Some(value) = sample.io_write_bytes {
        add(&mut values, "io.write_bytes", value as f64);
    }

    let observed = sample.sampled_at_unix_ms;
    let series = format!(
        "{}|{}|{}|{}",
        tenant_id, host_id, sample.service_id, sample.instance_id
    );
    values
        .into_iter()
        .filter_map(|(metric, value)| {
            let payload = serde_json::json!({
                "tenant_id": tenant_id,
                "host_id": host_id,
                "service_id": sample.service_id,
                "instance_id": sample.instance_id,
                "metric_name": metric,
                "value": value,
                "observed_at_unix_ms": observed,
            });
            serde_json::to_vec(&payload).ok().and_then(|bytes| {
                if bytes.len() <= MAX_SAMPLE_BYTES {
                    Some((format!("{series}|{metric}"), bytes))
                } else {
                    None
                }
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Recording {
        records: Mutex<Vec<(String, String, Vec<u8>)>>,
    }

    #[async_trait]
    impl MetricPublisher for Recording {
        async fn publish(
            &self,
            topic: &str,
            key: &str,
            payload: &[u8],
        ) -> Result<(), PublishError> {
            self.records.lock().expect("lock").push((
                topic.to_owned(),
                key.to_owned(),
                payload.to_vec(),
            ));
            Ok(())
        }
    }

    fn sample() -> ManagedMetricSample {
        ManagedMetricSample {
            service_id: "unit:worker".to_owned(),
            instance_id: "worker-1".to_owned(),
            pid: 42,
            sampled_at_unix_ms: 1_700_000_000_000,
            cpu_percent: Some(12.5),
            rss_kib: Some(8_192),
            threads: Some(4),
            fd_count: Some(32),
            uptime_ms: Some(9_000),
            vsz_kib: Some(65_536),
            io_read_bytes: Some(1_024),
            io_write_bytes: Some(2_048),
            pressure: None,
        }
    }

    #[tokio::test]
    async fn publishes_one_flat_sample_per_allowed_metric() {
        let records = service_metric_payload("tenant-a", "host-1", &sample());
        assert_eq!(records.len(), 8);
        for (key, bytes) in &records {
            assert!(key.starts_with("tenant-a|host-1|unit:worker|worker-1|"));
            let value: serde_json::Value = serde_json::from_slice(bytes).expect("json");
            assert_eq!(value["tenant_id"], "tenant-a");
            assert_eq!(value["host_id"], "host-1");
            assert_eq!(value["service_id"], "unit:worker");
            assert_eq!(value["instance_id"], "worker-1");
            assert_eq!(value["observed_at_unix_ms"], 1_700_000_000_000u64);
            assert!(value["value"].as_f64().is_some_and(|number| number >= 0.0));
            assert!(value["metric_name"].as_str().is_some());
        }
        let publisher = Recording::default();
        for (key, bytes) in records {
            publisher
                .publish(SERVICES_METRICS_TOPIC, &key, &bytes)
                .await
                .expect("publish");
        }
        assert_eq!(publisher.records.lock().expect("lock").len(), 8);
    }

    #[test]
    fn missing_and_non_finite_values_are_skipped() {
        let mut sample = sample();
        sample.cpu_percent = Some(f64::NAN);
        sample.rss_kib = None;
        let records = service_metric_payload("tenant-a", "host-1", &sample);
        assert_eq!(records.len(), 6);
        assert!(
            records
                .iter()
                .all(|(key, _)| !key.contains("cpu.percent") && !key.contains("memory.rss_kib"))
        );
    }

    #[test]
    fn payloads_never_exceed_the_bound() {
        let mut sample = sample();
        sample.service_id = "s".repeat(128);
        sample.instance_id = "i".repeat(128);
        let records = service_metric_payload("tenant-a", "host-1", &sample);
        assert!(
            records
                .iter()
                .all(|(_, bytes)| bytes.len() <= MAX_SAMPLE_BYTES)
        );
    }
}

/// Versioned `jobs.completed.v1` contract. It carries the terminal decision
/// and an evidence reference, never raw command output, grants, or secrets.
pub const JOBS_COMPLETED_TOPIC: &str = "jobs.completed.v1";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct JobCompletionEvent {
    pub schema_version: u32,
    pub tenant_id: String,
    pub job_id: String,
    pub operation_id: String,
    pub state: String,
    pub evidence_ref: String,
    pub error_code: Option<String>,
    pub finished_at_unix_ms: u64,
}

impl JobCompletionEvent {
    pub fn new(
        tenant_id: impl Into<String>,
        job_id: impl Into<String>,
        operation_id: impl Into<String>,
        state: impl Into<String>,
        evidence_ref: impl Into<String>,
        error_code: Option<String>,
        finished_at_unix_ms: u64,
    ) -> Result<Self, PublishError> {
        let event = Self {
            schema_version: 1,
            tenant_id: tenant_id.into(),
            job_id: job_id.into(),
            operation_id: operation_id.into(),
            state: state.into(),
            evidence_ref: evidence_ref.into(),
            error_code,
            finished_at_unix_ms,
        };
        event.validate()?;
        Ok(event)
    }

    fn validate(&self) -> Result<(), PublishError> {
        let bounded = |value: &str, field: &'static str| {
            if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
                Err(PublishError::InvalidPayload(field))
            } else {
                Ok(())
            }
        };
        bounded(&self.tenant_id, "tenant_id")?;
        bounded(&self.job_id, "job_id")?;
        bounded(&self.operation_id, "operation_id")?;
        bounded(&self.evidence_ref, "evidence_ref")?;
        if !matches!(
            self.state.as_str(),
            "succeeded" | "failed" | "cancelled" | "unknown_outcome"
        ) {
            return Err(PublishError::InvalidPayload("state"));
        }
        if self.finished_at_unix_ms == 0 {
            return Err(PublishError::InvalidPayload("finished_at_unix_ms"));
        }
        if let Some(code) = &self.error_code {
            bounded(code, "error_code")?;
        }
        Ok(())
    }

    pub fn to_json(&self) -> Result<Vec<u8>, PublishError> {
        self.validate()?;
        serde_json::to_vec(self).map_err(|_| PublishError::InvalidPayload("json"))
    }
}

/// Publish one terminal job event. The stable key is the job id so a replay
/// cannot create a second logical completion.
pub async fn publish_job_completion(
    publisher: &dyn MetricPublisher,
    event: &JobCompletionEvent,
) -> Result<(), PublishError> {
    let payload = event.to_json()?;
    publisher
        .publish(JOBS_COMPLETED_TOPIC, &event.job_id, &payload)
        .await
}

#[cfg(test)]
mod job_completion_tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Recording {
        records: Mutex<Vec<(String, String, Vec<u8>)>>,
    }

    #[async_trait]
    impl MetricPublisher for Recording {
        async fn publish(
            &self,
            topic: &str,
            key: &str,
            payload: &[u8],
        ) -> Result<(), PublishError> {
            self.records.lock().expect("lock").push((
                topic.to_owned(),
                key.to_owned(),
                payload.to_vec(),
            ));
            Ok(())
        }
    }

    #[tokio::test]
    async fn publishes_a_bounded_terminal_contract() {
        let event = JobCompletionEvent::new(
            "tenant-a",
            "job-1",
            "service.restart",
            "succeeded",
            "kvm:helper:verified",
            None,
            1_700_000_000_000,
        )
        .expect("event");
        let publisher = Recording::default();
        publish_job_completion(&publisher, &event)
            .await
            .expect("publish");
        let records = publisher.records.lock().expect("lock");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, JOBS_COMPLETED_TOPIC);
        assert_eq!(records[0].1, "job-1");
        let value: serde_json::Value = serde_json::from_slice(&records[0].2).expect("json");
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["state"], "succeeded");
        assert_eq!(value["evidence_ref"], "kvm:helper:verified");
        assert!(value.get("grant").is_none());
        assert!(value.get("payload").is_none());
    }

    #[test]
    fn invalid_contracts_are_rejected() {
        assert!(
            JobCompletionEvent::new(
                "tenant-a",
                "job-1",
                "service.restart",
                "running",
                "e",
                None,
                1,
            )
            .is_err()
        );
        assert!(
            JobCompletionEvent::new(
                "tenant-a",
                "job-1",
                "service.restart",
                "succeeded",
                "",
                None,
                1,
            )
            .is_err()
        );
        assert!(
            JobCompletionEvent::new(
                "tenant-a",
                "job-1",
                "service.restart",
                "succeeded",
                "e",
                None,
                0,
            )
            .is_err()
        );
        assert!(
            JobCompletionEvent::new(
                "tenant-a",
                "job-1",
                "service.restart",
                "succeeded",
                "e",
                Some("a".repeat(257)),
                1,
            )
            .is_err()
        );
    }
}
