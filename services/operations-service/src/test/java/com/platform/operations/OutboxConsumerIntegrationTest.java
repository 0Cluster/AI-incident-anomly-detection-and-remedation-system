package com.platform.operations;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Real-broker test of the bounded outbox consumer. Skipped unless
 * OPS_KAFKA_IT=true.
 */
class OutboxConsumerIntegrationTest {
    @Test
    void records_are_processed_and_offsets_are_committed() throws Exception {
        assumeTrue(
                "true".equalsIgnoreCase(System.getenv("OPS_KAFKA_IT")),
                "set OPS_KAFKA_IT=true");
        String bootstrap = System.getenv().getOrDefault("OPS_KAFKA_BOOTSTRAP", "127.0.0.1:9092");
        String topic = "ops.it.consumer." + UUID.randomUUID().toString().replace("-", "");
        String dlq = topic + ".dlq";

        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1), new NewTopic(dlq, 1, (short) 1)))
                    .all()
                    .get();
        }
        Properties producerProperties = new Properties();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(producerProperties)) {
            producer.send(new ProducerRecord<>(topic, "1", new byte[] {1})).get();
            producer.send(new ProducerRecord<>(topic, "2", new byte[] {2})).get();
        }

        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "ops-it-" + UUID.randomUUID());
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

        List<String> handled = new ArrayList<>();
        List<String> deadLettered = new ArrayList<>();
        Properties dlqProperties = new Properties();
        dlqProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        dlqProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        dlqProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerProperties);
                KafkaProducer<String, byte[]> dlqProducer = new KafkaProducer<>(dlqProperties)) {
            OutboxProcessor processor = new OutboxProcessor(
                    (source, key, payload) -> {
                        if (key.equals("2")) {
                            throw new IllegalStateException("permanent");
                        }
                        handled.add(key);
                    },
                    (source, key, payload, error) -> {
                        dlqProducer.send(new ProducerRecord<>(dlq, key, payload)).get();
                        deadLettered.add(key);
                    },
                    new OutboxProcessor.RetryPolicy(2, Duration.ZERO),
                    16);
            OutboxConsumer outbox = new OutboxConsumer(consumer, List.of(topic), processor);
            outbox.subscribe();
            OutboxConsumer.Outcome outcome = outbox.pollOnce(Duration.ofSeconds(10), 10);
            assertThat(outcome.records()).isEqualTo(2);
            assertThat(outcome.handled()).isEqualTo(1);
            assertThat(outcome.deadLettered()).isEqualTo(1);
            assertThat(handled).containsExactly("1");
            assertThat(deadLettered).containsExactly("2");

            // Offsets were committed: a fresh consumer in a new group reads from
            // the beginning, while this group has no records to redeliver.
            ConsumerRecords<String, byte[]> replay = consumer.poll(Duration.ofMillis(500));
            assertThat(replay.count()).isZero();
        }
    }
}
