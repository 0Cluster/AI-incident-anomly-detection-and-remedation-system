package com.platform.detection.service;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Deterministic service-metric anomaly detector using EWMA plus median/MAD.
 *
 * <p>State is bounded twice: each series keeps at most {@code windowSize}
 * samples, and the detector keeps at most {@code maxSeries} series with LRU
 * eviction. A constant series with zero MAD uses a small relative floor so a
 * change is still detected without dividing by zero.</p>
 *
 * <p>This is the detector logic used by the Flink service-anomaly job. It is
 * not a root-cause engine: an anomaly event is evidence for the AI
 * investigation workflow, which must correlate it with other signals.</p>
 */
public final class ServiceAnomalyDetector {
    public static final String DETECTOR_VERSION = "svc-anomaly-v1";
    private static final double MAD_SCALE = 1.4826;
    private static final double SCORE_CAP = 1_000_000.0;

    public record Config(
            int windowSize, double ewmaAlpha, double madThreshold, int minSamples, int maxSeries) {
        public Config {
            if (windowSize < 5 || windowSize > 512) {
                throw new IllegalArgumentException("windowSize must be 5-512");
            }
            if (!(ewmaAlpha > 0.0 && ewmaAlpha <= 1.0)) {
                throw new IllegalArgumentException("ewmaAlpha must be (0,1]");
            }
            if (!(madThreshold >= 2.0 && madThreshold <= 20.0)) {
                throw new IllegalArgumentException("madThreshold must be 2-20");
            }
            if (minSamples < 3 || minSamples > windowSize) {
                throw new IllegalArgumentException("minSamples must be 3..windowSize");
            }
            if (maxSeries < 1 || maxSeries > 4096) {
                throw new IllegalArgumentException("maxSeries must be 1-4096");
            }
        }

        public static Config defaults() {
            return new Config(32, 0.3, 4.0, 8, 256);
        }
    }

    private static final class Series {
        final ArrayDeque<Double> window = new ArrayDeque<>();
        double ewma;
        boolean initialized;
    }

    private final Config config;
    private final LinkedHashMap<String, Series> series;

    public ServiceAnomalyDetector(Config config) {
        this.config = config;
        this.series = new LinkedHashMap<>(16, 0.75f, true);
    }

    public Config config() {
        return config;
    }

    public int trackedSeries() {
        return series.size();
    }

    /** Observe one sample and return an anomaly only when the score exceeds the threshold. */
    public Optional<ServiceAnomaly> observe(ServiceMetric metric) {
        Series state = series.get(metric.seriesKey());
        if (state == null) {
            state = new Series();
            series.put(metric.seriesKey(), state);
            evict();
        }
        double value = metric.value();
        state.ewma = state.initialized ? config.ewmaAlpha() * value + (1.0 - config.ewmaAlpha()) * state.ewma : value;
        state.initialized = true;
        state.window.addLast(value);
        while (state.window.size() > config.windowSize()) {
            state.window.removeFirst();
        }
        if (state.window.size() < config.minSamples()) {
            return Optional.empty();
        }

        List<Double> sorted = new ArrayList<>(state.window);
        sorted.sort(Double::compare);
        double median = median(sorted);
        double mad = medianAbsoluteDeviation(sorted, median);
        double scale = Math.max(MAD_SCALE * mad, Math.max(Math.abs(median) * 0.01, 1e-6));
        double madScore = Math.abs(value - median) / scale;
        double ewmaScore = Math.abs(value - state.ewma) / scale;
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
                state.window.size(),
                metric.observedAtUnixMs(),
                DETECTOR_VERSION));
    }

    private void evict() {
        while (series.size() > config.maxSeries()) {
            Map.Entry<String, Series> oldest = series.entrySet().iterator().next();
            series.remove(oldest.getKey());
        }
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
