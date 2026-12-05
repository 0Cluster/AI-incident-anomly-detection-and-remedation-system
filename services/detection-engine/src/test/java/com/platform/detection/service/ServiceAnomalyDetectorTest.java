package com.platform.detection.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Optional;
import org.junit.jupiter.api.Test;

class ServiceAnomalyDetectorTest {
    private static long clock = 1_700_000_000_000L;

    private static ServiceMetric metric(String instance, double value) {
        clock += 1_000;
        return new ServiceMetric(
                "tenant-a", "host-1", "unit:worker", instance, "memory.rss_kib", value, clock);
    }

    private static ServiceAnomalyDetector detector() {
        return new ServiceAnomalyDetector(ServiceAnomalyDetector.Config.defaults());
    }

    @Test
    void aStableSeriesDoesNotRaiseAnAnomaly() {
        ServiceAnomalyDetector detector = detector();
        for (int index = 0; index < 40; index++) {
            assertThat(detector.observe(metric("inst-1", 1_000 + (index % 2)))).isEmpty();
        }
    }

    @Test
    void aSpikeIsFlaggedWithEvidence() {
        ServiceAnomalyDetector detector = detector();
        for (int index = 0; index < 20; index++) {
            detector.observe(metric("inst-1", 1_000 + (index % 3)));
        }
        Optional<ServiceAnomaly> anomaly = detector.observe(metric("inst-1", 9_000));
        assertThat(anomaly).isPresent();
        ServiceAnomaly event = anomaly.orElseThrow();
        assertThat(event.severity()).isEqualTo("critical");
        assertThat(event.method()).isEqualTo("ewma_median_mad");
        assertThat(event.baseline()).isBetween(999.0, 1_002.0);
        assertThat(event.score()).isGreaterThan(10.0);
        assertThat(event.detectorVersion()).isEqualTo(ServiceAnomalyDetector.DETECTOR_VERSION);
        assertThat(event.windowSize()).isLessThanOrEqualTo(32);
    }

    @Test
    void aChangeInAConstantSeriesIsDetected() {
        ServiceAnomalyDetector detector = detector();
        for (int index = 0; index < 12; index++) {
            assertThat(detector.observe(metric("inst-1", 100))).isEmpty();
        }
        assertThat(detector.observe(metric("inst-1", 400))).isPresent();
    }

    @Test
    void seriesAreIsolatedAndStateIsBounded() {
        ServiceAnomalyDetector detector = new ServiceAnomalyDetector(
                new ServiceAnomalyDetector.Config(16, 0.3, 4.0, 8, 4));
        for (int index = 0; index < 20; index++) {
            detector.observe(metric("inst-" + index, 1_000));
        }
        assertThat(detector.trackedSeries()).isEqualTo(4);

        for (int index = 0; index < 12; index++) {
            detector.observe(metric("inst-1", 1_000));
        }
        // An anomaly on one instance must not be attributed to another.
        Optional<ServiceAnomaly> anomaly = detector.observe(metric("inst-1", 8_000));
        assertThat(anomaly).isPresent();
        assertThat(anomaly.orElseThrow().instanceId()).isEqualTo("inst-1");
    }

    @Test
    void invalidMetricsAndConfigsAreRejected() {
        assertThatThrownBy(() -> new ServiceMetric(
                        "tenant-a", "host-1", "svc", "i", "shell.command", 1, clock))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ServiceMetric(
                        "tenant-a", "host-1", "svc", "i", "cpu.percent", Double.NaN, clock))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ServiceMetric(
                        "tenant-a", "host-1", "svc", "i", "cpu.percent", 1, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ServiceAnomalyDetector.Config(4, 0.3, 4.0, 3, 10))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
