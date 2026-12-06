package com.platform.detection.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.platform.detection.json.DetectionJson;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic replay of recorded service metrics through the keyed detector.
 *
 * <p>The fixture is a fixed set of flat samples; no clock, Kafka, or Flink
 * cluster is involved. Replaying the same bytes must always produce the same
 * anomaly set, which is what makes the detector safe to use as evidence for an
 * incident.</p>
 */
class ServiceAnomalyReplayTest {

    private record Fixture(
            String tenantId,
            String hostId,
            String serviceId,
            String instanceId,
            String metricName,
            long baseTime,
            List<Double> samples,
            Set<Integer> expected) {}

    private Fixture load() throws Exception {
        JsonNode root;
        try (InputStream input = getClass().getResourceAsStream("/service-metric-replay.json")) {
            assertThat(input).as("replay fixture").isNotNull();
            root = DetectionJson.mapper().readTree(input);
        }
        assertThat(root.path("schema_version").asInt()).isEqualTo(1);
        List<Double> samples = new ArrayList<>();
        root.path("samples").forEach(node -> samples.add(node.asDouble()));
        assertThat(samples.size()).isBetween(1, 1_024);
        Set<Integer> expected = new HashSet<>();
        root.path("expected_anomaly_indices").forEach(node -> expected.add(node.asInt()));
        return new Fixture(
                root.path("tenant_id").asText(),
                root.path("host_id").asText(),
                root.path("service_id").asText(),
                root.path("instance_id").asText(),
                root.path("metric_name").asText(),
                root.path("base_time_unix_ms").asLong(),
                samples,
                expected);
    }

    private List<ServiceAnomaly> replay(Fixture fixture) {
        ServiceAnomalyDetector.Config config = new ServiceAnomalyDetector.Config(
                8, 0.3, 4.0, 5, 16);
        ServiceAnomalyDetector detector = new ServiceAnomalyDetector(config);
        List<ServiceAnomaly> anomalies = new ArrayList<>();
        for (int index = 0; index < fixture.samples().size(); index++) {
            ServiceMetric metric = new ServiceMetric(
                    fixture.tenantId(),
                    fixture.hostId(),
                    fixture.serviceId(),
                    fixture.instanceId(),
                    fixture.metricName(),
                    fixture.samples().get(index),
                    fixture.baseTime() + index * 1_000L);
            detector.observe(metric).ifPresent(anomalies::add);
        }
        return anomalies;
    }

    @Test
    void recordedMetricsReplayToTheSameAnomalies() throws Exception {
        Fixture fixture = load();
        List<ServiceAnomaly> first = replay(fixture);
        List<ServiceAnomaly> second = replay(fixture);
        assertThat(first).isEqualTo(second);

        Set<Integer> observed = new HashSet<>();
        for (ServiceAnomaly anomaly : first) {
            int index = (int) ((anomaly.observedAtUnixMs() - fixture.baseTime()) / 1_000L);
            observed.add(index);
            assertThat(anomaly.serviceId()).isEqualTo(fixture.serviceId());
            assertThat(anomaly.instanceId()).isEqualTo(fixture.instanceId());
            assertThat(anomaly.metricName()).isEqualTo(fixture.metricName());
            assertThat(anomaly.detectorVersion()).isEqualTo(ServiceAnomalyDetector.DETECTOR_VERSION);
            assertThat(anomaly.baseline()).isGreaterThan(0.0);
            assertThat(anomaly.score()).isGreaterThan(0.0);
            assertThat(anomaly.severity()).isIn("warning", "critical");
        }
        assertThat(observed).isEqualTo(fixture.expected());
    }

    @Test
    void replayIsIsolatedBySeriesIdentity() throws Exception {
        Fixture fixture = load();
        ServiceAnomalyDetector.Config config = new ServiceAnomalyDetector.Config(
                8, 0.3, 4.0, 5, 16);
        ServiceAnomalyDetector detector = new ServiceAnomalyDetector(config);
        int spikes = 0;
        for (int index = 0; index < fixture.samples().size(); index++) {
            // Alternate instances so no single series ever sees a spike after
            // its baseline is established.
            String instance = index == 20 || index == 29
                    ? "inst-spike"
                    : "inst-" + (index % 2);
            double value = index == 20 || index == 29
                    ? fixture.samples().get(index)
                    : 2.0;
            ServiceMetric metric = new ServiceMetric(
                    fixture.tenantId(),
                    fixture.hostId(),
                    fixture.serviceId(),
                    instance,
                    fixture.metricName(),
                    value,
                    fixture.baseTime() + index * 1_000L);
            if (detector.observe(metric).isPresent()) {
                spikes++;
            }
        }
        assertThat(spikes).isZero();
    }
}
