package com.platform.detection.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class DetectionRuleStoreTest {
    private static final Instant NOW = Instant.parse("2026-12-07T00:00:00Z");

    private static DetectionRuleStore.DetectorConfigRow row(
            int version, int window, double alpha, double mad, int min, int cooldown) {
        return new DetectionRuleStore.DetectorConfigRow(
                "tenant-a", "svc-anomaly-v1", version, window, alpha, mad, min, cooldown, NOW);
    }

    @Test
    void resolvesTheHighestValidVersion() {
        var rules = DetectionRuleStore.resolve(
                "tenant-a",
                "svc-anomaly-v1",
                List.of(row(1, 16, 0.2, 3.0, 4, 60), row(3, 32, 0.3, 4.0, 8, 300),
                        row(2, 24, 0.25, 3.5, 6, 120)),
                256);

        assertThat(rules).isNotNull();
        assertThat(rules.version()).isEqualTo(3);
        assertThat(rules.windowSize()).isEqualTo(32);
        assertThat(rules.madThreshold()).isEqualTo(4.0);
        assertThat(rules.cooldownMs()).isEqualTo(300_000L);
        assertThat(rules.detectorConfig().maxSeries()).isEqualTo(256);
        assertThat(rules.loadedAt()).isEqualTo(NOW);
    }

    @Test
    void ignoresRowsFromOtherTenantsAndDetectors() {
        var otherTenant = new DetectionRuleStore.DetectorConfigRow(
                "tenant-b", "svc-anomaly-v1", 9, 32, 0.3, 4.0, 8, 300, NOW);
        var otherDetector = new DetectionRuleStore.DetectorConfigRow(
                "tenant-a", "other-detector", 9, 32, 0.3, 4.0, 8, 300, NOW);
        var rules = DetectionRuleStore.resolve(
                "tenant-a", "svc-anomaly-v1", List.of(otherTenant, otherDetector), 256);
        assertThat(rules).isNull();
    }

    @Test
    void invalidValuesNeverReachTheOperator() {
        // A high version with an out-of-range MAD threshold must be skipped; a
        // lower valid version is used instead.
        var rules = DetectionRuleStore.resolve(
                "tenant-a",
                "svc-anomaly-v1",
                List.of(row(1, 32, 0.3, 4.0, 8, 300), row(2, 32, 0.3, 100.0, 8, 300)),
                256);
        assertThat(rules).isNotNull();
        assertThat(rules.version()).isEqualTo(1);

        assertThat(DetectionRuleStore.resolve(
                "tenant-a", "svc-anomaly-v1",
                List.of(row(1, 32, Double.NaN, 4.0, 8, 300)), 256)).isNull();
        assertThat(DetectionRuleStore.resolve(
                "tenant-a", "svc-anomaly-v1",
                List.of(row(1, 32, 0.3, 4.0, 8, -1)), 256)).isNull();
    }

    @Test
    void everyLoadedSnapshotSatisfiesTheDetectorBounds() {
        var rules = DetectionRuleStore.resolve(
                "tenant-a", "svc-anomaly-v1",
                List.of(row(1, 512, 1.0, 20.0, 512, 86_400)), 4_096);
        assertThat(rules).isNotNull();
        assertThat(rules.detectorConfig().windowSize()).isEqualTo(512);

        assertThatThrownBy(() -> new RuntimeRuleSet(
                "tenant-a", "svc-anomaly-v1", 1, 4, 0.3, 4.0, 8, 256, 0, NOW))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
