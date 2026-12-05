package com.platform.operations;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Properties;

/**
 * Kafka producer with an at-least-once handoff.
 *
 * <p>Idempotent producer retries prevent broker-side duplicates from producer
 * retries within one producer session, but they do not make the database mark
 * and the broker acknowledgement atomic. A crash between them republishes the
 * row; the stable key (outbox id) lets a consumer deduplicate.</p>
 */
public final class KafkaOutboxPublisher implements OutboxPublisher {
    private static final Duration SEND_TIMEOUT = Duration.ofSeconds(10);
    private final KafkaProducer<String, byte[]> producer;

    public KafkaOutboxPublisher(String bootstrapServers, String clientId) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "15000");
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        this.producer = new KafkaProducer<>(properties);
    }

    @Override
    public void publish(String topic, String key, byte[] payload) throws Exception {
        producer.send(new ProducerRecord<>(topic, key, payload)).get();
    }

    @Override
    public void close() {
        producer.close(SEND_TIMEOUT);
    }
}
