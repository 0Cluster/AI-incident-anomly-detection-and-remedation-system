package com.platform.detection.service;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Evidence-carrying anomaly event. It states the observed value, the baseline,
 * the score, and the detector version; it does not claim a root cause.
 */
public record ServiceAnomaly(
        @JsonProperty("tenant_id") String tenantId,
        @JsonProperty("host_id") String hostId,
        @JsonProperty("service_id") String serviceId,
        @JsonProperty("instance_id") String instanceId,
        @JsonProperty("metric_name") String metricName,
        double observed,
        double baseline,
        double score,
        String severity,
        String method,
        @JsonProperty("window_size") int windowSize,
        @JsonProperty("observed_at_unix_ms") long observedAtUnixMs,
        @JsonProperty("detector_version") String detectorVersion) {}
