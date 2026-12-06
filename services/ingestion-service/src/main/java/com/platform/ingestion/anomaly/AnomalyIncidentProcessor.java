package com.platform.ingestion.anomaly;

import com.platform.ingestion.persistence.Incident;
import com.platform.ingestion.persistence.IncidentWriter;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Maps one validated anomaly to an idempotent incident and a lifecycle event.
 *
 * <p>Incident identity is deterministic, so a Kafka replay after a crash or
 * rebalance cannot create a second incident. The lifecycle event is published
 * after the durable create; it is at-least-once and carries the stable incident
 * id so downstream consumers can deduplicate.</p>
 */
public final class AnomalyIncidentProcessor {
    public static final int MAX_DEDUPE = 10_000;
    public static final String INCIDENT_STATUS = "OPEN";

    public interface LifecyclePublisher {
        /** Publish and wait for broker acknowledgement. */
        void publishIncident(ServiceAnomalyEvent anomaly, Incident incident) throws Exception;
    }

    public enum Kind {
        PROCESSED,
        DUPLICATE,
        PERMANENT,
        TRANSIENT
    }

    public record Outcome(Kind kind, String detail) {
        public static Outcome processed(String incidentId) {
            return new Outcome(Kind.PROCESSED, incidentId);
        }

        public static Outcome duplicate(String incidentId) {
            return new Outcome(Kind.DUPLICATE, incidentId);
        }

        public static Outcome permanent(String reason) {
            return new Outcome(Kind.PERMANENT, reason);
        }

        public static Outcome transientFailure(String reason) {
            return new Outcome(Kind.TRANSIENT, reason);
        }
    }

    private final IncidentWriter writer;
    private final LifecyclePublisher publisher;
    private final Map<String, Boolean> seen = new LinkedHashMap<>(16, 0.75f, true);

    public AnomalyIncidentProcessor(IncidentWriter writer, LifecyclePublisher publisher) {
        this.writer = writer;
        this.publisher = publisher;
    }

    public Outcome process(String raw) {
        ServiceAnomalyEvent anomaly;
        try {
            anomaly = ServiceAnomalyEvent.parse(raw);
        } catch (IllegalArgumentException error) {
            return Outcome.permanent(error.getMessage());
        }
        String incidentId = anomaly.incidentId();
        boolean duplicate;
        synchronized (seen) {
            duplicate = seen.containsKey(anomaly.anomalyId());
            seen.put(anomaly.anomalyId(), Boolean.TRUE);
            while (seen.size() > MAX_DEDUPE) {
                String oldest = seen.keySet().iterator().next();
                seen.remove(oldest);
            }
        }
        Incident incident;
        try {
            incident = writer.createIfAbsent(
                    incidentId, anomaly.serviceId(), INCIDENT_STATUS, anomaly.incidentTitle());
        } catch (RuntimeException error) {
            // The circuit breaker and transient SQL failures are retryable; a
            // validation error is not, but both are bounded by the caller.
            return Outcome.transientFailure(error.getClass().getSimpleName());
        }
        try {
            publisher.publishIncident(anomaly, incident);
        } catch (Exception error) {
            // Not committed: replay is safe because the incident is idempotent.
            return Outcome.transientFailure("lifecycle_publish_failed");
        }
        return duplicate ? Outcome.duplicate(incidentId) : Outcome.processed(incidentId);
    }

    public int dedupeSize() {
        synchronized (seen) {
            return seen.size();
        }
    }
}
