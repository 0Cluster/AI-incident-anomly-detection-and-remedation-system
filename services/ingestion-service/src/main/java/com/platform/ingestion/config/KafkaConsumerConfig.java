package com.platform.ingestion.config;

import java.util.Map;
import java.util.regex.Pattern;

/**
 * Runtime configuration for the Day 6 Kafka consumer and its retry/DLQ
 * handoff contract. The producer bootstrap servers and request timeouts remain
 * in {@link KafkaConfig}; this record only owns consumer-specific settings.
 *
 * <p>The defaults are deliberately smaller than the syllabus examples:
 * {@code max.poll.records=25} and {@code max.poll.interval.ms=120000}. The
 * service has four bounded consumer workers and each record can perform a
 * bounded database retry plus a bounded handoff publish. A 500-record poll
 * batch would increase retained memory and the worst-case completion time
 * without adding useful throughput for this workload.</p>
 */
public record KafkaConsumerConfig(
        boolean enabled,
        String groupId,
        String clientId,
        String rawTopic,
        String retryTopic,
        String dlqTopic,
        int maxPollRecords,
        long maxPollIntervalMs,
        int workerCount,
        int dispatchQueueCapacity,
        int pendingPerPartitionCapacity,
        long pollTimeoutMs,
        long commitTimeoutMs,
        long rebalanceDrainTimeoutMs,
        long shutdownTimeoutMs,
        int maxRecordBytes,
        int retryMaxAttempts) {

    public static final boolean DEFAULT_ENABLED = true;
    public static final String DEFAULT_GROUP_ID = "ingestion-service-consumer";
    public static final String DEFAULT_CLIENT_ID = "ingestion-consumer";
    public static final String DEFAULT_RETRY_TOPIC = "events.retry.v1";
    public static final String DEFAULT_DLQ_TOPIC = "events.dlq.v1";
    public static final int DEFAULT_MAX_POLL_RECORDS = 25;
    public static final long DEFAULT_MAX_POLL_INTERVAL_MS = 120_000;
    public static final int DEFAULT_WORKER_COUNT = 4;
    public static final int DEFAULT_DISPATCH_QUEUE_CAPACITY = 8;
    public static final int DEFAULT_PENDING_PER_PARTITION_CAPACITY = 50;
    public static final long DEFAULT_POLL_TIMEOUT_MS = 500;
    public static final long DEFAULT_COMMIT_TIMEOUT_MS = 5_000;
    public static final long DEFAULT_REBALANCE_DRAIN_TIMEOUT_MS = 5_000;
    public static final long DEFAULT_SHUTDOWN_TIMEOUT_MS = 10_000;
    public static final int DEFAULT_MAX_RECORD_BYTES = 65_536;
    public static final int DEFAULT_RETRY_MAX_ATTEMPTS = 3;

    private static final int MAX_TOPIC_LENGTH = 249;
    private static final Pattern TOPIC_PATTERN = Pattern.compile("[a-zA-Z0-9._-]+");

    public KafkaConsumerConfig {
        StringBuilder errors = new StringBuilder();
        requireText(groupId, "groupId", errors);
        requireText(clientId, "clientId", errors);
        requireTopic(rawTopic, "rawTopic", errors);
        requireTopic(retryTopic, "retryTopic", errors);
        requireTopic(dlqTopic, "dlqTopic", errors);
        if (rawTopic != null && rawTopic.equals(retryTopic)) {
            errors.append("retryTopic must differ from rawTopic; ");
        }
        if (rawTopic != null && rawTopic.equals(dlqTopic)) {
            errors.append("dlqTopic must differ from rawTopic; ");
        }
        if (retryTopic != null && retryTopic.equals(dlqTopic)) {
            errors.append("dlqTopic must differ from retryTopic; ");
        }
        if (maxPollRecords < 1 || maxPollRecords > 100) {
            errors.append("maxPollRecords must be between 1 and 100; ");
        }
        if (maxPollIntervalMs < 1_000 || maxPollIntervalMs > 600_000) {
            errors.append("maxPollIntervalMs must be between 1000 and 600000; ");
        }
        if (workerCount < 1 || workerCount > 32) {
            errors.append("workerCount must be between 1 and 32; ");
        }
        if (dispatchQueueCapacity < 1 || dispatchQueueCapacity > 1_000) {
            errors.append("dispatchQueueCapacity must be between 1 and 1000; ");
        }
        if (pendingPerPartitionCapacity < maxPollRecords
                || pendingPerPartitionCapacity > 1_000) {
            errors.append("pendingPerPartitionCapacity must be >= maxPollRecords and <= 1000; ");
        }
        if (pollTimeoutMs < 10 || pollTimeoutMs > 5_000) {
            errors.append("pollTimeoutMs must be between 10 and 5000; ");
        }
        if (commitTimeoutMs < 100 || commitTimeoutMs > 30_000) {
            errors.append("commitTimeoutMs must be between 100 and 30000; ");
        }
        if (rebalanceDrainTimeoutMs < 100 || rebalanceDrainTimeoutMs > 30_000) {
            errors.append("rebalanceDrainTimeoutMs must be between 100 and 30000; ");
        }
        if (shutdownTimeoutMs < 100 || shutdownTimeoutMs > 60_000) {
            errors.append("shutdownTimeoutMs must be between 100 and 60000; ");
        }
        if (maxRecordBytes < 1_024 || maxRecordBytes > 1_048_576) {
            errors.append("maxRecordBytes must be between 1024 and 1048576; ");
        }
        if (retryMaxAttempts < 1 || retryMaxAttempts > 10) {
            errors.append("retryMaxAttempts must be between 1 and 10; ");
        }
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("Invalid Kafka consumer configuration: " + errors);
        }
    }

    public static KafkaConsumerConfig fromEnvironment() {
        return fromEnvironment(System.getenv(), KafkaConfig.DEFAULT_TOPIC);
    }

    public static KafkaConsumerConfig fromEnvironment(String defaultRawTopic) {
        return fromEnvironment(System.getenv(), defaultRawTopic);
    }

    public static KafkaConsumerConfig fromEnvironment(Map<String, String> environment) {
        return fromEnvironment(environment, KafkaConfig.DEFAULT_TOPIC);
    }

    public static KafkaConsumerConfig fromEnvironment(
            Map<String, String> environment, String defaultRawTopic) {
        return new KafkaConsumerConfig(
                booleanValue(environment, "INGESTION_CONSUMER_ENABLED", DEFAULT_ENABLED),
                stringValue(environment, "INGESTION_CONSUMER_GROUP_ID", DEFAULT_GROUP_ID),
                stringValue(environment, "INGESTION_CONSUMER_CLIENT_ID", DEFAULT_CLIENT_ID),
                stringValue(environment, "INGESTION_CONSUMER_RAW_TOPIC", defaultRawTopic),
                stringValue(environment, "INGESTION_CONSUMER_RETRY_TOPIC", DEFAULT_RETRY_TOPIC),
                stringValue(environment, "INGESTION_CONSUMER_DLQ_TOPIC", DEFAULT_DLQ_TOPIC),
                intValue(environment, "INGESTION_CONSUMER_MAX_POLL_RECORDS",
                        DEFAULT_MAX_POLL_RECORDS),
                longValue(environment, "INGESTION_CONSUMER_MAX_POLL_INTERVAL_MS",
                        DEFAULT_MAX_POLL_INTERVAL_MS),
                intValue(environment, "INGESTION_CONSUMER_WORKER_COUNT", DEFAULT_WORKER_COUNT),
                intValue(environment, "INGESTION_CONSUMER_DISPATCH_QUEUE_CAPACITY",
                        DEFAULT_DISPATCH_QUEUE_CAPACITY),
                intValue(environment, "INGESTION_CONSUMER_PENDING_PER_PARTITION",
                        DEFAULT_PENDING_PER_PARTITION_CAPACITY),
                longValue(environment, "INGESTION_CONSUMER_POLL_TIMEOUT_MS",
                        DEFAULT_POLL_TIMEOUT_MS),
                longValue(environment, "INGESTION_CONSUMER_COMMIT_TIMEOUT_MS",
                        DEFAULT_COMMIT_TIMEOUT_MS),
                longValue(environment, "INGESTION_CONSUMER_REBALANCE_DRAIN_TIMEOUT_MS",
                        DEFAULT_REBALANCE_DRAIN_TIMEOUT_MS),
                longValue(environment, "INGESTION_CONSUMER_SHUTDOWN_TIMEOUT_MS",
                        DEFAULT_SHUTDOWN_TIMEOUT_MS),
                intValue(environment, "INGESTION_CONSUMER_MAX_RECORD_BYTES",
                        DEFAULT_MAX_RECORD_BYTES),
                intValue(environment, "INGESTION_CONSUMER_RETRY_MAX_ATTEMPTS",
                        DEFAULT_RETRY_MAX_ATTEMPTS));
    }

    private static void requireText(String value, String name, StringBuilder errors) {
        if (value == null || value.isBlank()) {
            errors.append(name).append(" must not be blank; ");
        }
    }

    private static void requireTopic(String value, String name, StringBuilder errors) {
        if (value == null
                || value.isBlank()
                || value.length() > MAX_TOPIC_LENGTH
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

    private static boolean booleanValue(
            Map<String, String> environment, String name, boolean defaultValue) {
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
