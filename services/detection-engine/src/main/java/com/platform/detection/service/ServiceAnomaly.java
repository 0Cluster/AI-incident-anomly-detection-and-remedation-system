package com.platform.detection.service;

/**
 * Evidence-carrying anomaly event. It states the observed value, the baseline,
 * the score, and the detector version; it does not claim a root cause.
 */
public record ServiceAnomaly(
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
        String detectorVersion) {}
