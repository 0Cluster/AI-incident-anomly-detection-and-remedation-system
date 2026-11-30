package com.platform.ingestion.consumer;

import com.platform.ingestion.config.KafkaConfig;
import com.platform.ingestion.config.KafkaConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaConsumerConfigTest {

    @Test
    void defaultsUseExistingRawTopicAndDocumentedRetryDlqContract() {
        KafkaConsumerConfig config = KafkaConsumerConfig.fromEnvironment(Map.of());

        assertThat(config.enabled()).isTrue();
        assertThat(config.groupId()).isEqualTo("ingestion-service-consumer");
        assertThat(config.clientId()).isEqualTo("ingestion-consumer");
        assertThat(config.rawTopic()).isEqualTo("events.raw.v1");
        assertThat(config.retryTopic()).isEqualTo("events.retry.v1");
        assertThat(config.dlqTopic()).isEqualTo("events.dlq.v1");
        assertThat(config.maxPollRecords()).isEqualTo(25);
        assertThat(config.maxPollIntervalMs()).isEqualTo(120_000);
        assertThat(config.workerCount()).isEqualTo(4);
        assertThat(config.retryMaxAttempts()).isEqualTo(3);
    }

    @Test
    void rawTopicFollowsProducerTopicUnlessExplicitlyOverridden() {
        KafkaConsumerConfig followed = KafkaConsumerConfig.fromEnvironment(
                Map.of(), "custom.raw.v1");
        KafkaConsumerConfig overridden = KafkaConsumerConfig.fromEnvironment(
                Map.of("INGESTION_CONSUMER_RAW_TOPIC", "explicit.raw.v1"),
                "custom.raw.v1");

        assertThat(followed.rawTopic()).isEqualTo("custom.raw.v1");
        assertThat(overridden.rawTopic()).isEqualTo("explicit.raw.v1");
    }

    @Test
    void consumerPropertiesDisableAutoCommitAndUseClassicCooperativeProtocol() {
        KafkaConfig kafkaConfig = KafkaConfig.fromEnvironment(Map.of());
        KafkaConsumerConfig consumerConfig = ConsumerTestSupport.config();

        Properties properties = KafkaConsumerClient.createConsumerProperties(
                kafkaConfig, consumerConfig);

        assertThat(properties.getProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG))
                .isEqualTo("false");
        assertThat(properties.getProperty(ConsumerConfig.GROUP_PROTOCOL_CONFIG))
                .isEqualTo("classic");
        assertThat(properties.getProperty(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG))
                .isEqualTo(CooperativeStickyAssignor.class.getName());
        assertThat(properties.getProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG))
                .isEqualTo(ByteArrayDeserializer.class.getName());
        assertThat(properties.getProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG))
                .isEqualTo(ByteArrayDeserializer.class.getName());
        assertThat(properties.getProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG))
                .isEqualTo("10");
        assertThat(properties.getProperty(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG))
                .isEqualTo("60000");
        assertThat(properties.getProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG))
                .isEqualTo("earliest");
        assertThat(properties.getProperty(ConsumerConfig.FETCH_MAX_BYTES_CONFIG))
                .isEqualTo("1048576");
        assertThat(properties.getProperty(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG))
                .isEqualTo("1048576");
        assertThat(properties.getProperty(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG))
                .isEqualTo(Long.toString(kafkaConfig.publishTimeoutMs()));
    }

    @Test
    void overlappingTopicFamilyIsRejected() {
        assertThatThrownBy(() -> new KafkaConsumerConfig(
                true,
                "group",
                "client",
                "events.raw.v1",
                "events.raw.v1",
                "events.dlq.v1",
                10,
                60_000,
                2,
                4,
                20,
                50,
                1_000,
                200,
                5_000,
                65_536,
                3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryTopic must differ from rawTopic");
    }

    @Test
    void invalidNumericEnvironmentValueFailsClearly() {
        assertThatThrownBy(() -> KafkaConsumerConfig.fromEnvironment(
                Map.of("INGESTION_CONSUMER_MAX_POLL_RECORDS", "many")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("INGESTION_CONSUMER_MAX_POLL_RECORDS");
    }
}
