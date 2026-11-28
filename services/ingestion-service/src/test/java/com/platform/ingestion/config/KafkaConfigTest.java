package com.platform.ingestion.config;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaConfigTest {

    @Test
    void defaultsAreExplicit() {
        KafkaConfig config = KafkaConfig.fromEnvironment(Map.of());

        assertThat(config.enabled()).isTrue();
        assertThat(config.bootstrapServers()).isEqualTo("127.0.0.1:9092");
        assertThat(config.topic()).isEqualTo("events.raw.v1");
        assertThat(config.clientId()).isEqualTo("ingestion-service");
        assertThat(config.publishTimeoutMs()).isEqualTo(5_000);
        assertThat(config.requestTimeoutMs()).isEqualTo(3_000);
        assertThat(config.closeTimeoutMs()).isEqualTo(5_000);
    }

    @Test
    void environmentOverridesEveryField() {
        KafkaConfig config = KafkaConfig.fromEnvironment(Map.of(
                "INGESTION_KAFKA_ENABLED", "false",
                "INGESTION_KAFKA_BOOTSTRAP_SERVERS", "broker-a:19092,broker-b:19092",
                "INGESTION_KAFKA_TOPIC", "events.test.v1",
                "INGESTION_KAFKA_CLIENT_ID", "test-ingestion",
                "INGESTION_KAFKA_PUBLISH_TIMEOUT_MS", "9000",
                "INGESTION_KAFKA_REQUEST_TIMEOUT_MS", "4000",
                "INGESTION_KAFKA_CLOSE_TIMEOUT_MS", "7000"));

        assertThat(config.enabled()).isFalse();
        assertThat(config.bootstrapServers()).isEqualTo("broker-a:19092,broker-b:19092");
        assertThat(config.topic()).isEqualTo("events.test.v1");
        assertThat(config.clientId()).isEqualTo("test-ingestion");
        assertThat(config.publishTimeoutMs()).isEqualTo(9_000);
        assertThat(config.requestTimeoutMs()).isEqualTo(4_000);
        assertThat(config.closeTimeoutMs()).isEqualTo(7_000);
    }

    @Test
    void rejectsInvalidTopic() {
        assertThatThrownBy(() -> new KafkaConfig(
                true, "127.0.0.1:9092", "bad topic", "ingestion-service", 5_000, 3_000, 5_000))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("topic");
    }

    @Test
    void rejectsAckTimeoutThatCannotContainRequestTimeoutAndLinger() {
        assertThatThrownBy(() -> new KafkaConfig(
                true, "127.0.0.1:9092", "events.raw.v1", "ingestion-service",
                2_000, 1_990, 5_000))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requestTimeoutMs");
    }

    @Test
    void rejectsBlankBootstrapServers() {
        assertThatThrownBy(() -> new KafkaConfig(
                true, " ", "events.raw.v1", "ingestion-service", 5_000, 3_000, 5_000))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bootstrapServers");
    }
}
