package com.platform.ingestion.config;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IngestionConfigTest {

    @Test
    void defaultsAreExplicitAndBounded() {
        IngestionConfig config = IngestionConfig.fromEnvironment(Map.of());

        assertThat(config.port()).isEqualTo(8080);
        assertThat(config.bindAddress()).isEqualTo("127.0.0.1");
        assertThat(config.backlog()).isEqualTo(1024);
        assertThat(config.queueCapacity()).isEqualTo(1000);
        assertThat(config.workerCount()).isEqualTo(4);
        assertThat(config.maxBodyBytes()).isEqualTo(64 * 1024);
        assertThat(config.maxPayloadBytes()).isEqualTo(32 * 1024);
        assertThat(config.maxPayloadDepth()).isEqualTo(32);
        assertThat(config.pollTimeoutMs()).isEqualTo(250);
        assertThat(config.processingDelayMs()).isZero();
        assertThat(config.httpGraceSeconds()).isEqualTo(10);
        assertThat(config.drainTimeoutMs()).isEqualTo(8_000);
        assertThat(config.debugHeaders()).isFalse();
    }

    @Test
    void environmentOverridesEveryField() {
        IngestionConfig config = IngestionConfig.fromEnvironment(Map.ofEntries(
                Map.entry("INGESTION_PORT", "0"),
                Map.entry("INGESTION_BACKLOG", "32"),
                Map.entry("INGESTION_QUEUE_CAPACITY", "12"),
                Map.entry("INGESTION_WORKER_COUNT", "2"),
                Map.entry("INGESTION_MAX_BODY_BYTES", "2048"),
                Map.entry("INGESTION_MAX_PAYLOAD_BYTES", "1024"),
                Map.entry("INGESTION_MAX_PAYLOAD_DEPTH", "8"),
                Map.entry("INGESTION_POLL_TIMEOUT_MS", "10"),
                Map.entry("INGESTION_PROCESSING_DELAY_MS", "5"),
                Map.entry("INGESTION_HTTP_GRACE_SECONDS", "0"),
                Map.entry("INGESTION_DRAIN_TIMEOUT_MS", "100"),
                Map.entry("INGESTION_DEBUG_HEADERS", "true"),
                Map.entry("INGESTION_BIND_ADDRESS", "0.0.0.0")));

        assertThat(config.port()).isZero();
        assertThat(config.bindAddress()).isEqualTo("0.0.0.0");
        assertThat(config.backlog()).isEqualTo(32);
        assertThat(config.queueCapacity()).isEqualTo(12);
        assertThat(config.workerCount()).isEqualTo(2);
        assertThat(config.maxBodyBytes()).isEqualTo(2048);
        assertThat(config.maxPayloadBytes()).isEqualTo(1024);
        assertThat(config.maxPayloadDepth()).isEqualTo(8);
        assertThat(config.pollTimeoutMs()).isEqualTo(10);
        assertThat(config.processingDelayMs()).isEqualTo(5);
        assertThat(config.httpGraceSeconds()).isZero();
        assertThat(config.drainTimeoutMs()).isEqualTo(100);
        assertThat(config.debugHeaders()).isTrue();
    }

    @Test
    void rejectsInvalidValuesWithFieldNames() {
        assertThatThrownBy(() -> IngestionConfig.fromEnvironment(
                Map.of("INGESTION_WORKER_COUNT", "0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("workerCount");
        assertThatThrownBy(() -> IngestionConfig.fromEnvironment(
                Map.of("INGESTION_QUEUE_CAPACITY", "0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("queueCapacity");
        assertThatThrownBy(() -> IngestionConfig.fromEnvironment(
                Map.of("INGESTION_PORT", "65536")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("port");
        assertThatThrownBy(() -> IngestionConfig.fromEnvironment(
                Map.of("INGESTION_MAX_BODY_BYTES", "100", "INGESTION_MAX_PAYLOAD_BYTES", "101")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxPayloadBytes");
        assertThatThrownBy(() -> IngestionConfig.fromEnvironment(
                Map.of("INGESTION_WORKER_COUNT", "many")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("INGESTION_WORKER_COUNT");
        assertThatThrownBy(() -> IngestionConfig.fromEnvironment(
                Map.of("INGESTION_DEBUG_HEADERS", "sometimes")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("INGESTION_DEBUG_HEADERS");
    }
}
