package com.platform.ingestion.anomaly;

import com.fasterxml.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Set;

/**
 * One validated service anomaly from {@code services.anomalies.v1}.
 *
 * <p>The Flink detector emits no anomaly id, so identity is derived
 * deterministically from the full evidence tuple. A Kafka replay of the same
 * anomaly therefore maps to the same incident, while two distinct spikes never
 * collide.</p>
 */
public record ServiceAnomalyEvent(
        String tenantId,
        String hostId,
        String serviceId,
        String instanceId,
        String metricName,
        double observed,
        double baseline,
        double score,
        String severity,
        String method,
        int windowSize,
        long observedAtUnixMs,
        String detectorVersion) {

    public static final Set<String> ALLOWED_METRICS = Set.of(
            "cpu.percent", "memory.rss_kib", "memory.vsz_kib", "threads", "fds", "uptime_ms",
            "io.read_bytes", "io.write_bytes", "restarts", "http.latency_ms", "http.error_ratio",
            "jvm.heap_used_kib", "gc.pause_ms");
    public static final Set<String> ALLOWED_SEVERITIES = Set.of("warning", "critical");

    public ServiceAnomalyEvent {
        requireText(tenantId, "tenant_id", 128);
        requireText(hostId, "host_id", 128);
        requireText(serviceId, "service_id", 128);
        requireText(instanceId, "instance_id", 256);
        if (!ALLOWED_METRICS.contains(metricName)) {
            throw new IllegalArgumentException("unknown metric");
        }
        if (!Double.isFinite(observed) || !Double.isFinite(baseline)
                || !Double.isFinite(score) || score < 0) {
            throw new IllegalArgumentException("invalid anomaly numbers");
        }
        if (!ALLOWED_SEVERITIES.contains(severity)) {
            throw new IllegalArgumentException("invalid severity");
        }
        requireText(method, "method", 64);
        if (windowSize < 1 || windowSize > 4_096) {
            throw new IllegalArgumentException("window_size out of bounds");
        }
        if (observedAtUnixMs <= 0) {
            throw new IllegalArgumentException("observed_at_unix_ms must be positive");
        }
        requireText(detectorVersion, "detector_version", 32);
    }

    private static void requireText(String value, String field, int max) {
        if (value == null || value.isBlank() || value.length() > max
                || value.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }

    /** Parse a bounded JSON document; unknown fields are ignored. */
    public static ServiceAnomalyEvent parse(String value) {
        if (value == null || value.isEmpty() || value.length() > 64 * 1024) {
            throw new IllegalArgumentException("anomaly_payload_invalid");
        }
        JsonNode root;
        try {
            root = new com.fasterxml.jackson.databind.ObjectMapper().readTree(value);
        } catch (Exception error) {
            throw new IllegalArgumentException("anomaly_payload_invalid", error);
        }
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("anomaly_payload_invalid");
        }
        return new ServiceAnomalyEvent(
                text(root, "tenant_id"),
                text(root, "host_id"),
                text(root, "service_id"),
                text(root, "instance_id"),
                text(root, "metric_name"),
                number(root, "observed"),
                number(root, "baseline"),
                number(root, "score"),
                text(root, "severity"),
                text(root, "method"),
                (int) number(root, "window_size"),
                (long) number(root, "observed_at_unix_ms"),
                text(root, "detector_version"));
    }

    private static String text(JsonNode root, String field) {
        JsonNode value = root.get(field);
        if (value == null || !value.isTextual()) {
            throw new IllegalArgumentException("missing " + field);
        }
        return value.asText();
    }

    private static double number(JsonNode root, String field) {
        JsonNode value = root.get(field);
        if (value == null || !value.isNumber()) {
            throw new IllegalArgumentException("missing " + field);
        }
        return value.asDouble();
    }

    /** Stable anomaly identity from every evidence field. */
    public String anomalyId() {
        String canonical = String.join("\u001f",
                tenantId, hostId, serviceId, instanceId, metricName,
                Double.toString(observed), Double.toString(baseline),
                Double.toString(score), severity, method,
                Integer.toString(windowSize), Long.toString(observedAtUnixMs),
                detectorVersion);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("sha256_unavailable", error);
        }
    }

    /** Deterministic incident id; the anomaly id is namespaced by this prefix. */
    public String incidentId() {
        return "inc-" + anomalyId();
    }

    public Instant observedAt() {
        return Instant.ofEpochMilli(observedAtUnixMs);
    }

    /** Bounded incident title (<=255 chars). */
    public String incidentTitle() {
        String title = metricName + " anomaly on " + serviceId
                + " (" + severity + ", score " + String.format(java.util.Locale.ROOT, "%.1f", score) + ")";
        return title.length() <= 255 ? title : title.substring(0, 255);
    }
}
