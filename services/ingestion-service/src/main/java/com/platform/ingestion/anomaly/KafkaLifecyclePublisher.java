package com.platform.ingestion.anomaly;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.persistence.Incident;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/** Publishes bounded incident lifecycle events with broker acknowledgement. */
public final class KafkaLifecyclePublisher
        implements AnomalyIncidentProcessor.LifecyclePublisher, AutoCloseable {
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper mapper;
    private final String topic;
    private final long ackTimeoutMs;

    public KafkaLifecyclePublisher(
            String bootstrapServers,
            String topic,
            ObjectMapper mapper,
            long ackTimeoutMs) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "15000");
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        this.producer = new KafkaProducer<>(properties);
        this.mapper = mapper;
        this.topic = topic;
        this.ackTimeoutMs = ackTimeoutMs;
    }

    @Override
    public void publishIncident(ServiceAnomalyEvent anomaly, Incident incident) throws Exception {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("schema_version", 1);
        payload.put("type", "incident.created");
        payload.put("incident_id", incident.incidentId());
        payload.put("tenant_id", anomaly.tenantId());
        payload.put("host_id", anomaly.hostId());
        payload.put("service_id", anomaly.serviceId());
        payload.put("instance_id", anomaly.instanceId());
        payload.put("metric_name", anomaly.metricName());
        payload.put("severity", anomaly.severity());
        payload.put("anomaly_id", anomaly.anomalyId());
        payload.put("observed_at_unix_ms", anomaly.observedAtUnixMs());
        payload.put("detector_version", anomaly.detectorVersion());
        payload.put("published_at", Instant.now().toString());
        byte[] body = mapper.writeValueAsBytes(payload);
        if (body.length > 16 * 1024) {
            throw new IllegalArgumentException("lifecycle_event_too_large");
        }
        producer.send(new ProducerRecord<>(topic, incident.incidentId(),
                        new String(body, java.nio.charset.StandardCharsets.UTF_8)))
                .get(ackTimeoutMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        producer.close(java.time.Duration.ofSeconds(5));
    }
}
