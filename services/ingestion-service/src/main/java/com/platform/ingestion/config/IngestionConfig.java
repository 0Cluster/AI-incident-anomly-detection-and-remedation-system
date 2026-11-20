package com.platform.ingestion.config;

import java.util.Map;

/**
 * Runtime configuration. Environment variables are used deliberately: the
 * service has no framework configuration layer, and every default is visible
 * here and in the README.
 */
public record IngestionConfig(
        int port,
        int backlog,
        int queueCapacity,
        int workerCount,
        int maxBodyBytes,
        int maxPayloadBytes,
        int maxPayloadDepth,
        long pollTimeoutMs,
        long processingDelayMs,
        int httpGraceSeconds,
        long drainTimeoutMs,
        boolean debugHeaders,
        String bindAddress) {

    public static final String DEFAULT_BIND_ADDRESS = "127.0.0.1";
    public static final int DEFAULT_PORT = 8080;
    public static final int DEFAULT_BACKLOG = 1024;
    public static final int DEFAULT_QUEUE_CAPACITY = 1000;
    public static final int DEFAULT_WORKER_COUNT = 4;
    public static final int DEFAULT_MAX_BODY_BYTES = 64 * 1024;
    public static final int DEFAULT_MAX_PAYLOAD_BYTES = 32 * 1024;
    public static final int DEFAULT_MAX_PAYLOAD_DEPTH = 32;
    public static final long DEFAULT_POLL_TIMEOUT_MS = 250;
    public static final long DEFAULT_PROCESSING_DELAY_MS = 0;
    public static final int DEFAULT_HTTP_GRACE_SECONDS = 10;
    public static final long DEFAULT_DRAIN_TIMEOUT_MS = 8_000;
    public static final boolean DEFAULT_DEBUG_HEADERS = false;

    /**
     * Backward-compatible constructor for tests and callers that do not need
     * an explicit bind address. Production configuration should use
     * {@link #fromEnvironment()}, whose default is loopback.
     */
    public IngestionConfig(
            int port,
            int backlog,
            int queueCapacity,
            int workerCount,
            int maxBodyBytes,
            int maxPayloadBytes,
            int maxPayloadDepth,
            long pollTimeoutMs,
            long processingDelayMs,
            int httpGraceSeconds,
            long drainTimeoutMs,
            boolean debugHeaders) {
        this(port, backlog, queueCapacity, workerCount, maxBodyBytes, maxPayloadBytes,
                maxPayloadDepth, pollTimeoutMs, processingDelayMs, httpGraceSeconds,
                drainTimeoutMs, debugHeaders, DEFAULT_BIND_ADDRESS);
    }

    public IngestionConfig {
        StringBuilder errors = new StringBuilder();
        if (bindAddress == null || bindAddress.isBlank()) {
            errors.append("bindAddress must not be blank; ");
        }
        if (port < 0 || port > 65_535) {
            errors.append("port must be between 0 and 65535 (0 selects an ephemeral port); ");
        }
        if (backlog <= 0) {
            errors.append("backlog must be > 0; ");
        }
        if (queueCapacity <= 0) {
            errors.append("queueCapacity must be > 0; ");
        }
        if (workerCount <= 0) {
            errors.append("workerCount must be > 0; ");
        }
        if (maxBodyBytes <= 0) {
            errors.append("maxBodyBytes must be > 0; ");
        }
        if (maxPayloadBytes <= 0 || maxPayloadBytes > maxBodyBytes) {
            errors.append("maxPayloadBytes must be > 0 and <= maxBodyBytes; ");
        }
        if (maxPayloadDepth <= 0) {
            errors.append("maxPayloadDepth must be > 0; ");
        }
        if (pollTimeoutMs <= 0) {
            errors.append("pollTimeoutMs must be > 0; ");
        }
        if (processingDelayMs < 0) {
            errors.append("processingDelayMs must be >= 0; ");
        }
        if (httpGraceSeconds < 0) {
            errors.append("httpGraceSeconds must be >= 0; ");
        }
        if (drainTimeoutMs <= 0) {
            errors.append("drainTimeoutMs must be > 0; ");
        }
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("Invalid ingestion configuration: " + errors);
        }
    }

    public static IngestionConfig fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    public static IngestionConfig fromEnvironment(Map<String, String> environment) {
        return new IngestionConfig(
                intValue(environment, "INGESTION_PORT", DEFAULT_PORT),
                intValue(environment, "INGESTION_BACKLOG", DEFAULT_BACKLOG),
                intValue(environment, "INGESTION_QUEUE_CAPACITY", DEFAULT_QUEUE_CAPACITY),
                intValue(environment, "INGESTION_WORKER_COUNT", DEFAULT_WORKER_COUNT),
                intValue(environment, "INGESTION_MAX_BODY_BYTES", DEFAULT_MAX_BODY_BYTES),
                intValue(environment, "INGESTION_MAX_PAYLOAD_BYTES", DEFAULT_MAX_PAYLOAD_BYTES),
                intValue(environment, "INGESTION_MAX_PAYLOAD_DEPTH", DEFAULT_MAX_PAYLOAD_DEPTH),
                longValue(environment, "INGESTION_POLL_TIMEOUT_MS", DEFAULT_POLL_TIMEOUT_MS),
                longValue(environment, "INGESTION_PROCESSING_DELAY_MS", DEFAULT_PROCESSING_DELAY_MS),
                intValue(environment, "INGESTION_HTTP_GRACE_SECONDS", DEFAULT_HTTP_GRACE_SECONDS),
                longValue(environment, "INGESTION_DRAIN_TIMEOUT_MS", DEFAULT_DRAIN_TIMEOUT_MS),
                booleanValue(environment, "INGESTION_DEBUG_HEADERS", DEFAULT_DEBUG_HEADERS),
                stringValue(environment, "INGESTION_BIND_ADDRESS", DEFAULT_BIND_ADDRESS));
    }

    private static String stringValue(Map<String, String> environment, String name, String defaultValue) {
        String raw = environment.get(name);
        return raw == null || raw.isBlank() ? defaultValue : raw.trim();
    }

    private static int intValue(Map<String, String> environment, String name, int defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(name + " must be an integer, got: " + raw, ex);
        }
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
