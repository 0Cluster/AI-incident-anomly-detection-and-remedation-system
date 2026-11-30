package com.platform.detection.config;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DetectionConfigTest {

    @Test
    void defaultsMatchDocumentedValues() {
        DetectionConfig config = DetectionConfig.fromEnvironment(Map.of());
        assertThat(config.kafkaBootstrapServers()).isEqualTo("127.0.0.1:9092");
        assertThat(config.sourceTopic()).isEqualTo("events.raw.v1");
        assertThat(config.incidentsTopic()).isEqualTo("incidents.v1");
        assertThat(config.dlqTopic()).isEqualTo("events.dlq.v1");
        assertThat(config.checkpointIntervalMs()).isEqualTo(30_000L);
        assertThat(config.watermarkOutOfOrdernessMs()).isEqualTo(5_000L);
        assertThat(config.sourceIdlenessMs()).isEqualTo(30_000L);
        assertThat(config.errorRatioThreshold()).isEqualTo(0.15);
        assertThat(config.errorsPerMinuteThreshold()).isEqualTo(50.0);
        assertThat(config.exactlyOnceSink()).isTrue();
    }

    @Test
    void rejectsSameIncidentsAndDlqTopic() {
        assertThatThrownBy(() -> DetectionConfig.fromEnvironment(Map.of(
                "DETECTION_INCIDENTS_TOPIC", "events.dlq.v1")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("incidentsTopic must differ from dlqTopic");
    }
}
