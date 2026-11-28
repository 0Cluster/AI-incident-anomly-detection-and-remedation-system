package com.platform.ingestion.config;

import java.util.Map;
import java.util.regex.Pattern;

/**
 * Runtime configuration for the Kafka producer boundary. It is separate from
 * {@link IngestionConfig} and {@link Day3Config} so the HTTP/queue contract and
 * the existing database path remain independently testable.
 *
 * <p>The values below are the service's non-secret producer and lifecycle
 * settings. Durability settings such as {@code acks=all} and idempotence are
 * fixed in {@code KafkaProducerWrapper} rather than exposed as tuneable
 * environment variables.</p>
 */
public record KafkaConfig(
        boolean enabled,
        String bootstrapServers,
        String topic,
        String clientId,
        long publishTimeoutMs,
        long requestTimeoutMs,
        long closeTimeoutMs) {

    public static final boolean DEFAULT_ENABLED = true;
    public static final String DEFAULT_BOOTSTRAP_SERVERS = "127.0.0.1:9092";
    public static final String DEFAULT_TOPIC = "events.raw.v1";
    public static final String DEFAULT_CLIENT_ID = "ingestion-service";
    public static final long DEFAULT_PUBLISH_TIMEOUT_MS = 5_000;
    public static final long DEFAULT_REQUEST_TIMEOUT_MS = 3_000;
    public static final long DEFAULT_CLOSE_TIMEOUT_MS = 5_000;

    /** Must match the fixed {@code linger.ms} producer setting. */
    public static final long LINGER_MS = 20;
    private static final int MAX_TOPIC_LENGTH = 249;
    private static final Pattern TOPIC_PATTERN = Pattern.compile("[a-zA-Z0-9._-]+");

    public KafkaConfig {
        StringBuilder errors = new StringBuilder();
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            errors.append("bootstrapServers must not be blank; ");
        }
        if (clientId == null || clientId.isBlank()) {
            errors.append("clientId must not be blank; ");
        }
        if (topic == null
                || topic.isBlank()
                || topic.length() > MAX_TOPIC_LENGTH
                || ".".equals(topic)
                || "..".equals(topic)
                || !TOPIC_PATTERN.matcher(topic).matches()) {
            errors.append("topic must be a valid Kafka topic name; ");
        }
        if (publishTimeoutMs < 1_000 || publishTimeoutMs > 120_000) {
            errors.append("publishTimeoutMs must be between 1000 and 120000; ");
        }
        if (requestTimeoutMs < 100
                || publishTimeoutMs - LINGER_MS < requestTimeoutMs) {
            errors.append("requestTimeoutMs must be >= 100 and <= publishTimeoutMs - ")
                    .append(LINGER_MS)
                    .append("; ");
        }
        if (closeTimeoutMs < 100 || closeTimeoutMs > 30_000) {
            errors.append("closeTimeoutMs must be between 100 and 30000; ");
        }
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("Invalid Kafka configuration: " + errors);
        }
    }

    public static KafkaConfig fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    public static KafkaConfig fromEnvironment(Map<String, String> environment) {
        return new KafkaConfig(
                booleanValue(environment, "INGESTION_KAFKA_ENABLED", DEFAULT_ENABLED),
                stringValue(environment, "INGESTION_KAFKA_BOOTSTRAP_SERVERS",
                        DEFAULT_BOOTSTRAP_SERVERS),
                stringValue(environment, "INGESTION_KAFKA_TOPIC", DEFAULT_TOPIC),
                stringValue(environment, "INGESTION_KAFKA_CLIENT_ID", DEFAULT_CLIENT_ID),
                longValue(environment, "INGESTION_KAFKA_PUBLISH_TIMEOUT_MS",
                        DEFAULT_PUBLISH_TIMEOUT_MS),
                longValue(environment, "INGESTION_KAFKA_REQUEST_TIMEOUT_MS",
                        DEFAULT_REQUEST_TIMEOUT_MS),
                longValue(environment, "INGESTION_KAFKA_CLOSE_TIMEOUT_MS",
                        DEFAULT_CLOSE_TIMEOUT_MS));
    }

    private static String stringValue(Map<String, String> environment, String name, String defaultValue) {
        String raw = environment.get(name);
        return raw == null || raw.isBlank() ? defaultValue : raw.trim();
    }

    private static long longValue(Map<String, String> environment, String name, long defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(name + " must be a long, got: " + raw, ex);
        }
    }

    private static boolean booleanValue(Map<String, String> environment, String name, boolean defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        if ("true".equalsIgnoreCase(raw.trim())) {
            return true;
        }
        if ("false".equalsIgnoreCase(raw.trim())) {
            return false;
        }
        throw new IllegalArgumentException(name + " must be true or false, got: " + raw);
    }
}
