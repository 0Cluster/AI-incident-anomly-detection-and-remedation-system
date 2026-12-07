package com.platform.detection.service;

import java.time.Duration;

/** Bounded configuration for {@link ServiceAnomalyJob}. */
public record ServiceAnomalyConfig(
        String kafkaBootstrapServers,
        String sourceTopic,
        String sinkTopic,
        String consumerGroupId,
        int sourceParallelism,
        int maxEventBytes,
        String checkpointStorage,
        long checkpointIntervalMs,
        int windowSize,
        double ewmaAlpha,
        double madThreshold,
        int minSamples,
        int maxSeries,
        long cooldownMs) {

    public ServiceAnomalyConfig {
        requireText(kafkaBootstrapServers, "kafkaBootstrapServers");
        requireText(sourceTopic, "sourceTopic");
        requireText(sinkTopic, "sinkTopic");
        requireText(consumerGroupId, "consumerGroupId");
        if (sourceParallelism < 1 || sourceParallelism > 64) {
            throw new IllegalArgumentException("sourceParallelism must be 1-64");
        }
        if (maxEventBytes < 1_024 || maxEventBytes > 4 * 1024 * 1024) {
            throw new IllegalArgumentException("maxEventBytes must be 1 KiB-4 MiB");
        }
        requireText(checkpointStorage, "checkpointStorage");
        if (checkpointIntervalMs < 1_000 || checkpointIntervalMs > 3_600_000) {
            throw new IllegalArgumentException("checkpointIntervalMs must be 1s-1h");
        }
        if (cooldownMs < 0 || cooldownMs > 24 * 3_600_000L) {
            throw new IllegalArgumentException("cooldownMs must be 0-24h");
        }
        // Reuse the detector's own bounds rather than duplicating them.
        new ServiceAnomalyDetector.Config(windowSize, ewmaAlpha, madThreshold, minSamples, maxSeries);
    }

    public ServiceAnomalyDetector.Config detectorConfig() {
        return new ServiceAnomalyDetector.Config(
                windowSize, ewmaAlpha, madThreshold, minSamples, maxSeries);
    }

    /** Apply a durable rule snapshot, keeping the transport and Kafka settings. */
    public ServiceAnomalyConfig withRules(
            com.platform.detection.rules.RuntimeRuleSet rules) {
        java.util.Objects.requireNonNull(rules, "rules");
        return new ServiceAnomalyConfig(
                kafkaBootstrapServers, sourceTopic, sinkTopic, consumerGroupId,
                sourceParallelism, maxEventBytes, checkpointStorage,
                checkpointIntervalMs, rules.windowSize(), rules.ewmaAlpha(),
                rules.madThreshold(), rules.minSamples(), maxSeries, rules.cooldownMs());
    }

    public static ServiceAnomalyConfig fromEnvironment() {
        return new ServiceAnomalyConfig(
                env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                env("SERVICE_METRICS_TOPIC", "services.metrics.v1"),
                env("SERVICE_ANOMALIES_TOPIC", "services.anomalies.v1"),
                env("SERVICE_ANOMALY_GROUP_ID", "service-anomaly-detector"),
                intEnv("SERVICE_ANOMALY_PARALLELISM", 2),
                intEnv("SERVICE_METRIC_MAX_BYTES", 16 * 1024),
                env("SERVICE_ANOMALY_CHECKPOINTS", "file:///tmp/flink-service-anomaly-checkpoints"),
                longEnv("SERVICE_ANOMALY_CHECKPOINT_INTERVAL_MS", 30_000L),
                intEnv("SERVICE_ANOMALY_WINDOW", 32),
                doubleEnv("SERVICE_ANOMALY_EWMA_ALPHA", 0.3),
                doubleEnv("SERVICE_ANOMALY_MAD_THRESHOLD", 4.0),
                intEnv("SERVICE_ANOMALY_MIN_SAMPLES", 8),
                intEnv("SERVICE_ANOMALY_MAX_SERIES", 256),
                longEnv("SERVICE_ANOMALY_COOLDOWN_MS", Duration.ofMinutes(5).toMillis()));
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value.trim());
    }

    private static long longEnv(String name, long fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Long.parseLong(value.trim());
    }

    private static double doubleEnv(String name, double fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Double.parseDouble(value.trim());
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank() || value.length() > 512
                || value.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }
}
