package com.platform.detection.config;

import java.io.Serializable;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Configuration for the Day 7 Flink job. There are no secrets in this record:
 * the local Compose broker uses PLAINTEXT and the checkpoint path is a local
 * shared volume. A production deployment would supply credentials from its
 * secret store instead of adding them here.
 */
public record DetectionConfig(
        String kafkaBootstrapServers,
        String sourceTopic,
        String incidentsTopic,
        String dlqTopic,
        String consumerGroupId,
        int sourceParallelism,
        long checkpointIntervalMs,
        long checkpointTimeoutMs,
        long minPauseBetweenCheckpointsMs,
        int maxConcurrentCheckpoints,
        int tolerableCheckpointFailures,
        String checkpointStorage,
        long watermarkOutOfOrdernessMs,
        long sourceIdlenessMs,
        long watermarkIntervalMs,
        double errorRatioThreshold,
        double errorsPerMinuteThreshold,
        String sinkGuarantee,
        String transactionalIdPrefix,
        long transactionTimeoutMs,
        String lateOutputPath,
        int maxEventBytes,
        int maxPayloadBytes,
        int maxPayloadDepth,
        String normalizedTopic) implements Serializable {

    public static final String DEFAULT_KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9092";
    public static final String DEFAULT_SOURCE_TOPIC = "events.raw.v1";
    public static final String DEFAULT_INCIDENTS_TOPIC = "incidents.v1";
    public static final String DEFAULT_DLQ_TOPIC = "events.dlq.v1";
    public static final String DEFAULT_CONSUMER_GROUP_ID = "detection-engine";
    public static final int DEFAULT_SOURCE_PARALLELISM = 1;
    public static final long DEFAULT_CHECKPOINT_INTERVAL_MS = 30_000;
    public static final long DEFAULT_CHECKPOINT_TIMEOUT_MS = 120_000;
    public static final long DEFAULT_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS = 5_000;
    public static final int DEFAULT_MAX_CONCURRENT_CHECKPOINTS = 1;
    public static final int DEFAULT_TOLERABLE_CHECKPOINT_FAILURES = 3;
    public static final String DEFAULT_CHECKPOINT_STORAGE = "file:///tmp/detection-checkpoints";
    public static final long DEFAULT_WATERMARK_OUT_OF_ORDERNESS_MS = 5_000;
    public static final long DEFAULT_SOURCE_IDLENESS_MS = 30_000;
    public static final long DEFAULT_WATERMARK_INTERVAL_MS = 200;
    public static final double DEFAULT_ERROR_RATIO_THRESHOLD = 0.15;
    public static final double DEFAULT_ERRORS_PER_MINUTE_THRESHOLD = 50.0;
    public static final String DEFAULT_SINK_GUARANTEE = "EXACTLY_ONCE";
    public static final String DEFAULT_TRANSACTIONAL_ID_PREFIX = "detection-engine-local";
    public static final long DEFAULT_TRANSACTION_TIMEOUT_MS = 300_000;
    public static final String DEFAULT_LATE_OUTPUT_PATH = "file:///tmp/detection-late-events";
    public static final int DEFAULT_MAX_EVENT_BYTES = 65_536;
    public static final int DEFAULT_MAX_PAYLOAD_BYTES = 32_768;
    public static final int DEFAULT_MAX_PAYLOAD_DEPTH = 32;
    public static final String DEFAULT_NORMALIZED_TOPIC = "events.normalized.v1";

    private static final Pattern TOPIC_PATTERN = Pattern.compile("[a-zA-Z0-9._-]+");
    private static final Pattern TRANSACTIONAL_PREFIX_PATTERN =
            Pattern.compile("[a-zA-Z0-9._-]+");

    public DetectionConfig {
        StringBuilder errors = new StringBuilder();
        requireText(kafkaBootstrapServers, "kafkaBootstrapServers", errors);
        requireTopic(sourceTopic, "sourceTopic", errors);
        requireTopic(incidentsTopic, "incidentsTopic", errors);
        requireTopic(dlqTopic, "dlqTopic", errors);
        requireText(consumerGroupId, "consumerGroupId", errors);
        if (sourceTopic != null && sourceTopic.equals(incidentsTopic)) {
            errors.append("incidentsTopic must differ from sourceTopic; ");
        }
        if (sourceTopic != null && sourceTopic.equals(dlqTopic)) {
            errors.append("dlqTopic must differ from sourceTopic; ");
        }
        if (incidentsTopic != null && incidentsTopic.equals(dlqTopic)) {
            errors.append("incidentsTopic must differ from dlqTopic; ");
        }
        if (sourceParallelism < 1 || sourceParallelism > 8) {
            errors.append("sourceParallelism must be between 1 and 8; ");
        }
        if (checkpointIntervalMs < 1_000 || checkpointIntervalMs > 600_000) {
            errors.append("checkpointIntervalMs must be between 1000 and 600000; ");
        }
        if (checkpointTimeoutMs < 1_000 || checkpointTimeoutMs > 1_800_000) {
            errors.append("checkpointTimeoutMs must be between 1000 and 1800000; ");
        }
        if (minPauseBetweenCheckpointsMs < 0) {
            errors.append("minPauseBetweenCheckpointsMs must be >= 0; ");
        }
        if (maxConcurrentCheckpoints < 1 || maxConcurrentCheckpoints > 10) {
            errors.append("maxConcurrentCheckpoints must be between 1 and 10; ");
        }
        if (tolerableCheckpointFailures < 0) {
            errors.append("tolerableCheckpointFailures must be >= 0; ");
        }
        requireText(checkpointStorage, "checkpointStorage", errors);
        if (watermarkOutOfOrdernessMs < 0 || watermarkOutOfOrdernessMs > 60_000) {
            errors.append("watermarkOutOfOrdernessMs must be between 0 and 60000; ");
        }
        if (sourceIdlenessMs != 0 && (sourceIdlenessMs < 1_000 || sourceIdlenessMs > 300_000)) {
            errors.append("sourceIdlenessMs must be 0 or between 1000 and 300000; ");
        }
        if (watermarkIntervalMs < 10 || watermarkIntervalMs > 5_000) {
            errors.append("watermarkIntervalMs must be between 10 and 5000; ");
        }
        if (!(errorRatioThreshold > 0.0) || errorRatioThreshold > 1.0) {
            errors.append("errorRatioThreshold must be greater than 0 and at most 1; ");
        }
        if (!(errorsPerMinuteThreshold > 0.0)) {
            errors.append("errorsPerMinuteThreshold must be greater than 0; ");
        }
        if (!"EXACTLY_ONCE".equals(sinkGuarantee) && !"AT_LEAST_ONCE".equals(sinkGuarantee)) {
            errors.append("sinkGuarantee must be EXACTLY_ONCE or AT_LEAST_ONCE; ");
        }
        if ("EXACTLY_ONCE".equals(sinkGuarantee)) {
            if (transactionalIdPrefix == null
                    || transactionalIdPrefix.isBlank()
                    || transactionalIdPrefix.length() > 200
                    || !TRANSACTIONAL_PREFIX_PATTERN.matcher(transactionalIdPrefix).matches()) {
                errors.append("transactionalIdPrefix must be non-blank and contain only "
                        + "letters, digits, '.', '_' or '-'; ");
            }
            if (transactionTimeoutMs < 60_000 || transactionTimeoutMs > 900_000) {
                errors.append("transactionTimeoutMs must be between 60000 and 900000; ");
            }
            if (transactionTimeoutMs <= checkpointIntervalMs) {
                errors.append("transactionTimeoutMs must exceed checkpointIntervalMs; ");
            }
        }
        requireText(lateOutputPath, "lateOutputPath", errors);
        requireTopic(normalizedTopic, "normalizedTopic", errors);
        if (sourceTopic != null && sourceTopic.equals(normalizedTopic)) {
            errors.append("normalizedTopic must differ from sourceTopic; ");
        }
        if (maxEventBytes < 1_024 || maxEventBytes > 1_048_576) {
            errors.append("maxEventBytes must be between 1024 and 1048576; ");
        }
        if (maxPayloadBytes < 1 || maxPayloadBytes > maxEventBytes) {
            errors.append("maxPayloadBytes must be between 1 and maxEventBytes; ");
        }
        if (maxPayloadDepth < 1 || maxPayloadDepth > 100) {
            errors.append("maxPayloadDepth must be between 1 and 100; ");
        }
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("Invalid detection configuration: " + errors);
        }
    }

    public static DetectionConfig fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    public static DetectionConfig fromEnvironment(Map<String, String> environment) {
        Objects.requireNonNull(environment, "environment must not be null");
        return new DetectionConfig(
                stringValue(environment, "DETECTION_KAFKA_BOOTSTRAP_SERVERS",
                        DEFAULT_KAFKA_BOOTSTRAP_SERVERS),
                stringValue(environment, "DETECTION_SOURCE_TOPIC", DEFAULT_SOURCE_TOPIC),
                stringValue(environment, "DETECTION_INCIDENTS_TOPIC", DEFAULT_INCIDENTS_TOPIC),
                stringValue(environment, "DETECTION_DLQ_TOPIC", DEFAULT_DLQ_TOPIC),
                stringValue(environment, "DETECTION_CONSUMER_GROUP_ID",
                        DEFAULT_CONSUMER_GROUP_ID),
                intValue(environment, "DETECTION_SOURCE_PARALLELISM",
                        DEFAULT_SOURCE_PARALLELISM),
                longValue(environment, "DETECTION_CHECKPOINT_INTERVAL_MS",
                        DEFAULT_CHECKPOINT_INTERVAL_MS),
                longValue(environment, "DETECTION_CHECKPOINT_TIMEOUT_MS",
                        DEFAULT_CHECKPOINT_TIMEOUT_MS),
                longValue(environment, "DETECTION_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS",
                        DEFAULT_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS),
                intValue(environment, "DETECTION_MAX_CONCURRENT_CHECKPOINTS",
                        DEFAULT_MAX_CONCURRENT_CHECKPOINTS),
                intValue(environment, "DETECTION_TOLERABLE_CHECKPOINT_FAILURES",
                        DEFAULT_TOLERABLE_CHECKPOINT_FAILURES),
                stringValue(environment, "DETECTION_CHECKPOINT_STORAGE",
                        DEFAULT_CHECKPOINT_STORAGE),
                longValue(environment, "DETECTION_WATERMARK_OUT_OF_ORDERNESS_MS",
                        DEFAULT_WATERMARK_OUT_OF_ORDERNESS_MS),
                longValue(environment, "DETECTION_SOURCE_IDLENESS_MS",
                        DEFAULT_SOURCE_IDLENESS_MS),
                longValue(environment, "DETECTION_WATERMARK_INTERVAL_MS",
                        DEFAULT_WATERMARK_INTERVAL_MS),
                doubleValue(environment, "DETECTION_ERROR_RATIO_THRESHOLD",
                        DEFAULT_ERROR_RATIO_THRESHOLD),
                doubleValue(environment, "DETECTION_ERRORS_PER_MINUTE_THRESHOLD",
                        DEFAULT_ERRORS_PER_MINUTE_THRESHOLD),
                stringValue(environment, "DETECTION_SINK_GUARANTEE", DEFAULT_SINK_GUARANTEE)
                        .toUpperCase(java.util.Locale.ROOT),
                stringValue(environment, "DETECTION_TRANSACTIONAL_ID_PREFIX",
                        DEFAULT_TRANSACTIONAL_ID_PREFIX),
                longValue(environment, "DETECTION_TRANSACTION_TIMEOUT_MS",
                        DEFAULT_TRANSACTION_TIMEOUT_MS),
                stringValue(environment, "DETECTION_LATE_OUTPUT_PATH",
                        DEFAULT_LATE_OUTPUT_PATH),
                intValue(environment, "DETECTION_MAX_EVENT_BYTES", DEFAULT_MAX_EVENT_BYTES),
                intValue(environment, "DETECTION_MAX_PAYLOAD_BYTES", DEFAULT_MAX_PAYLOAD_BYTES),
                intValue(environment, "DETECTION_MAX_PAYLOAD_DEPTH", DEFAULT_MAX_PAYLOAD_DEPTH),
                stringValue(environment, "DETECTION_NORMALIZED_TOPIC", DEFAULT_NORMALIZED_TOPIC));
    }

    public boolean exactlyOnceSink() {
        return "EXACTLY_ONCE".equals(sinkGuarantee);
    }

    public boolean idlenessEnabled() {
        return sourceIdlenessMs > 0;
    }

    public double windowMinutes() {
        return 5.0;
    }

    private static void requireText(String value, String name, StringBuilder errors) {
        if (value == null || value.isBlank()) {
            errors.append(name).append(" must not be blank; ");
        }
    }

    private static void requireTopic(String value, String name, StringBuilder errors) {
        if (value == null
                || value.isBlank()
                || value.length() > 249
                || ".".equals(value)
                || "..".equals(value)
                || !TOPIC_PATTERN.matcher(value).matches()) {
            errors.append(name).append(" must be a valid Kafka topic name; ");
        }
    }

    private static String stringValue(
            Map<String, String> environment, String name, String defaultValue) {
        String raw = environment.get(name);
        return raw == null || raw.isBlank() ? defaultValue : raw.trim();
    }

    private static int intValue(
            Map<String, String> environment, String name, int defaultValue) {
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

    private static long longValue(
            Map<String, String> environment, String name, long defaultValue) {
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

    private static double doubleValue(
            Map<String, String> environment, String name, double defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Double.parseDouble(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(name + " must be a number, got: " + raw, ex);
        }
    }
}
