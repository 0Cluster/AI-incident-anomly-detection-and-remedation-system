package com.platform.detection.service;

import java.io.Serializable;
import java.util.LinkedHashMap;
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

    public record Config(
            int windowSize, double ewmaAlpha, double madThreshold, int minSamples, int maxSeries)
            implements Serializable {
        private static final long serialVersionUID = 1L;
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

    private final Config config;
    private final LinkedHashMap<String, ServiceAnomalyState> series;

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
        ServiceAnomalyState state = series.get(metric.seriesKey());
        if (state == null) {
            state = new ServiceAnomalyState();
            series.put(metric.seriesKey(), state);
            evict();
        }
        return state.observe(config, metric);
    }

    private void evict() {
        while (series.size() > config.maxSeries()) {
            Map.Entry<String, ServiceAnomalyState> oldest = series.entrySet().iterator().next();
            series.remove(oldest.getKey());
        }
    }

}
