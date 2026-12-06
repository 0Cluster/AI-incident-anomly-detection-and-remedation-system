package com.platform.ingestion.anomaly;

/** Bounded environment configuration for the anomaly-to-incident consumer. */
public record AnomalyIncidentConfig(
        boolean enabled,
        String bootstrapServers,
        String anomalyTopic,
        String dlqTopic,
        String updatesTopic,
        String groupId,
        int pollMs,
        int maxAttempts,
        int maxPollRecords) {

    public AnomalyIncidentConfig {
        if (anomalyTopic == null || anomalyTopic.isBlank() || anomalyTopic.length() > 249
                || dlqTopic == null || dlqTopic.isBlank() || dlqTopic.length() > 249
                || updatesTopic == null || updatesTopic.isBlank() || updatesTopic.length() > 249
                || groupId == null || groupId.isBlank() || groupId.length() > 249) {
            throw new IllegalArgumentException("anomaly topic configuration is invalid");
        }
        if (pollMs < 50 || pollMs > 30_000) {
            throw new IllegalArgumentException("pollMs out of bounds");
        }
        if (maxAttempts < 1 || maxAttempts > 10) {
            throw new IllegalArgumentException("maxAttempts out of bounds");
        }
        if (maxPollRecords < 1 || maxPollRecords > 500) {
            throw new IllegalArgumentException("maxPollRecords out of bounds");
        }
    }

    /**
     * Enabled by default only when Kafka is configured; the caller passes the
     * broker and can override with INGESTION_ANOMALY_CONSUMER_ENABLED.
     */
    public static AnomalyIncidentConfig fromEnvironment(String bootstrapServers) {
        String enabled = System.getenv().getOrDefault(
                "INGESTION_ANOMALY_CONSUMER_ENABLED", "true");
        return new AnomalyIncidentConfig(
                Boolean.parseBoolean(enabled.trim())
                        && bootstrapServers != null
                        && !bootstrapServers.isBlank(),
                bootstrapServers == null ? "" : bootstrapServers,
                env("INGESTION_ANOMALY_TOPIC", "services.anomalies.v1"),
                env("INGESTION_ANOMALY_DLQ_TOPIC", "services.anomalies.dlq.v1"),
                env("INGESTION_ANOMALY_UPDATES_TOPIC", "incidents.updated.v1"),
                env("INGESTION_ANOMALY_GROUP_ID", "anomaly-incident-creator"),
                number("INGESTION_ANOMALY_POLL_MS", 500),
                number("INGESTION_ANOMALY_MAX_ATTEMPTS", 3),
                number("INGESTION_ANOMALY_MAX_POLL_RECORDS", 50));
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    private static int number(String name, int fallback) {
        String value = System.getenv(name);
        try {
            return value == null || value.isBlank() ? fallback : Integer.parseInt(value.trim());
        } catch (NumberFormatException error) {
            return fallback;
        }
    }
}
