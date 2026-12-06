package com.platform.detection.service;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Serializable per-series detector state used by both the in-process detector
 * and the Flink keyed process function.
 *
 * <p>The state is two fields: a bounded window of samples and the current
 * EWMA. Flink checkpoints this object; the detector logic itself is
 * deterministic so replaying from a checkpoint is safe.</p>
 */
public final class ServiceAnomalyState implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final double MAD_SCALE = 1.4826;
    private static final double SCORE_CAP = 1_000_000.0;

    private final List<Double> window = new ArrayList<>();
    private double ewma;
    private boolean initialized;

    public int size() {
        return window.size();
    }

    public List<Double> window() {
        return List.copyOf(window);
    }

    /** Observe one sample and return an anomaly when the robust score exceeds the threshold. */
    public Optional<ServiceAnomaly> observe(
            ServiceAnomalyDetector.Config config, ServiceMetric metric) {
        double value = metric.value();
        ewma = initialized ? config.ewmaAlpha() * value + (1.0 - config.ewmaAlpha()) * ewma : value;
        initialized = true;
        window.add(value);
        while (window.size() > config.windowSize()) {
            window.removeFirst();
        }
        if (window.size() < config.minSamples()) {
            return Optional.empty();
        }
        List<Double> sorted = new ArrayList<>(window);
        sorted.sort(Double::compare);
        double median = median(sorted);
        double mad = medianAbsoluteDeviation(sorted, median);
        double scale = Math.max(MAD_SCALE * mad, Math.max(Math.abs(median) * 0.01, 1e-6));
        double madScore = Math.abs(value - median) / scale;
        double ewmaScore = Math.abs(value - ewma) / scale;
        double score = Math.min(SCORE_CAP, Math.max(madScore, ewmaScore));
        if (score < config.madThreshold()) {
            return Optional.empty();
        }
        String severity = score >= config.madThreshold() * 2.0 ? "critical" : "warning";
        return Optional.of(new ServiceAnomaly(
                metric.tenantId(),
                metric.hostId(),
                metric.serviceId(),
                metric.instanceId(),
                metric.metricName(),
                value,
                median,
                Math.round(score * 1000.0) / 1000.0,
                severity,
                "ewma_median_mad",
                window.size(),
                metric.observedAtUnixMs(),
                ServiceAnomalyDetector.DETECTOR_VERSION));
    }

    private static double median(List<Double> sorted) {
        int size = sorted.size();
        if (size % 2 == 1) {
            return sorted.get(size / 2);
        }
        return (sorted.get(size / 2 - 1) + sorted.get(size / 2)) / 2.0;
    }

    private static double medianAbsoluteDeviation(List<Double> sorted, double median) {
        List<Double> deviations = new ArrayList<>(sorted.size());
        for (double value : sorted) {
            deviations.add(Math.abs(value - median));
        }
        deviations.sort(Double::compare);
        return median(deviations);
    }
}
