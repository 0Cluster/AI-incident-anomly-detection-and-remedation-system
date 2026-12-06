package com.platform.detection.service;

/**
 * One bounded service metric sample.
 *
 * <p>Metric names are an allowlist, not free text. The record carries identity
 * dimensions explicitly so a detector can isolate tenants and instances.</p>
 */
public record ServiceMetric(
        String tenantId,
        String hostId,
        String serviceId,
        String instanceId,
        String metricName,
        double value,
        long observedAtUnixMs) {

    public static final java.util.Set<String> ALLOWED_METRICS = java.util.Set.of(
            "cpu.percent", "memory.rss_kib", "memory.vsz_kib", "threads", "fds", "uptime_ms",
            "io.read_bytes", "io.write_bytes", "restarts", "http.latency_ms", "http.error_ratio",
            "jvm.heap_used_kib", "gc.pause_ms");

    public ServiceMetric {
        requireText(tenantId, "tenantId");
        requireText(hostId, "hostId");
        requireText(serviceId, "serviceId");
        requireText(instanceId, "instanceId");
        if (!ALLOWED_METRICS.contains(metricName)) {
            throw new IllegalArgumentException("unknown metric: " + metricName);
        }
        if (!Double.isFinite(value) || value < 0.0) {
            throw new IllegalArgumentException("metric value must be finite and non-negative");
        }
        if (observedAtUnixMs <= 0) {
            throw new IllegalArgumentException("observedAtUnixMs must be positive");
        }
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank() || value.length() > 128
                || value.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }

    public String seriesKey() {
        return tenantId + "|" + hostId + "|" + serviceId + "|" + instanceId + "|" + metricName;
    }
}
