package com.platform.operations;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Real-broker smoke for the Kafka publisher. Skipped unless OPS_KAFKA_IT=true.
 * It creates a unique topic and consumes the message back; it does not run the
 * relay, which is covered separately with a recording publisher.
 */
class KafkaOutboxPublisherIntegrationTest {
    @Test
    void a_published_message_round_trips_through_the_broker() throws Exception {
        assumeTrue(
                "true".equalsIgnoreCase(System.getenv("OPS_KAFKA_IT")),
                "set OPS_KAFKA_IT=true");
        String bootstrap = System.getenv().getOrDefault("OPS_KAFKA_BOOTSTRAP", "127.0.0.1:9092");
        String topic = "ops.it." + UUID.randomUUID().toString().replace("-", "");
        String key = "42";
        byte[] payload = "{\"job_id\":\"job-1\"}".getBytes(StandardCharsets.UTF_8);

        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
        }
        try (KafkaOutboxPublisher publisher = new KafkaOutboxPublisher(bootstrap, "ops-it-publisher")) {
            publisher.publish(topic, key, payload);
        }

        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "ops-it-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, byte[]> record : records) {
                    assertThat(record.key()).isEqualTo(key);
                    assertThat(new String(record.value(), StandardCharsets.UTF_8))
                            .isEqualTo(new String(payload, StandardCharsets.UTF_8));
                    return;
                }
            }
        }
        fail("the published message was not consumed before the deadline");
    }
}
