package com.platform.detection.rules;

import com.platform.detection.service.ServiceAnomalyDetector;
import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;

/**
 * A bounded snapshot of detector configuration loaded from the durable rule
 * table. It is resolved once at job start and carried into the Flink operator;
 * a changed rule requires a new job version, which keeps detection deterministic
 * and replayable.
 */
public record RuntimeRuleSet(
        String tenantId,
        String detectorId,
        int version,
        int windowSize,
        double ewmaAlpha,
        double madThreshold,
        int minSamples,
        int maxSeries,
        long cooldownMs,
        Instant loadedAt) implements Serializable {

    private static final long serialVersionUID = 1L;
    public static final long MIN_COOLDOWN_MS = 0L;
    public static final long MAX_COOLDOWN_MS = 24L * 60 * 60 * 1000;

    public RuntimeRuleSet {
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(detectorId, "detectorId");
        Objects.requireNonNull(loadedAt, "loadedAt");
        if (version < 1) {
            throw new IllegalArgumentException("version must be >= 1");
        }
        if (cooldownMs < MIN_COOLDOWN_MS || cooldownMs > MAX_COOLDOWN_MS) {
            throw new IllegalArgumentException("cooldownMs must be 0-86400000");
        }
        // Reuse the detector's own bounds rather than duplicating them.
        new ServiceAnomalyDetector.Config(
                windowSize, ewmaAlpha, madThreshold, minSamples, maxSeries);
    }

    public ServiceAnomalyDetector.Config detectorConfig() {
        return new ServiceAnomalyDetector.Config(
                windowSize, ewmaAlpha, madThreshold, minSamples, maxSeries);
    }
}
