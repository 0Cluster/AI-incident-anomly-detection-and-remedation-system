package com.platform.ingestion.consumer;

import com.platform.ingestion.config.KafkaConfig;
import com.platform.ingestion.config.KafkaConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Production {@link ConsumerClient}. It owns one {@code KafkaConsumer} and is
 * only used by the consumer owner thread. Raw key/value bytes are deliberately
 * deserialized by Kafka; JSON decoding and validation happen in application
 * code so malformed bytes remain available for DLQ routing.
 *
 * <p>This group uses the classic group protocol with
 * {@link CooperativeStickyAssignor}. The newer {@code group.protocol=consumer}
 * protocol must not be combined with that assignor. There are no pre-existing
 * members of this new consumer group in the repository; all future members
 * must use the same cooperative protocol.</p>
 */
public final class KafkaConsumerClient implements ConsumerClient {

    private final KafkaConsumer<byte[], byte[]> consumer;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public KafkaConsumerClient(KafkaConfig kafkaConfig, KafkaConsumerConfig consumerConfig) {
        Objects.requireNonNull(kafkaConfig, "kafkaConfig must not be null");
        Objects.requireNonNull(consumerConfig, "consumerConfig must not be null");
        this.consumer = new KafkaConsumer<>(createConsumerProperties(kafkaConfig, consumerConfig));
    }

    @Override
    public ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
        return consumer.poll(timeout);
    }

    @Override
    public void subscribe(Collection<String> topics, ConsumerRebalanceListener listener) {
        consumer.subscribe(topics, listener);
    }

    @Override
    public void pause(Collection<TopicPartition> partitions) {
        consumer.pause(partitions);
    }

    @Override
    public void resume(Collection<TopicPartition> partitions) {
        consumer.resume(partitions);
    }

    @Override
    public void seek(TopicPartition partition, long offset) {
        consumer.seek(partition, offset);
    }

    @Override
    public void commitSync(
            Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
        consumer.commitSync(offsets, timeout);
    }

    @Override
    public OffsetAndMetadata committed(TopicPartition partition, Duration timeout) {
        return consumer.committed(partition, timeout);
    }

    @Override
    public OptionalLong currentLag(TopicPartition partition) {
        return consumer.currentLag(partition);
    }

    @Override
    public void wakeup() {
        if (!closed.get()) {
            consumer.wakeup();
        }
    }

    @Override
    public void close(Duration timeout) {
        if (closed.compareAndSet(false, true)) {
            consumer.close(timeout);
        }
    }

    static Properties createConsumerProperties(
            KafkaConfig kafkaConfig, KafkaConsumerConfig consumerConfig) {
        Objects.requireNonNull(kafkaConfig, "kafkaConfig must not be null");
        Objects.requireNonNull(consumerConfig, "consumerConfig must not be null");
        Properties properties = new Properties();
        properties.setProperty(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaConfig.bootstrapServers());
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, consumerConfig.groupId());
        properties.setProperty(ConsumerConfig.CLIENT_ID_CONFIG, consumerConfig.clientId());
        properties.setProperty(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic");
        properties.setProperty(
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                CooperativeStickyAssignor.class.getName());
        properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.setProperty(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        properties.setProperty(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        properties.setProperty(
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
                Integer.toString(consumerConfig.maxPollRecords()));
        properties.setProperty(
                ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG,
                Long.toString(consumerConfig.maxPollIntervalMs()));
        properties.setProperty(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "1048576");
        properties.setProperty(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "1048576");
        properties.setProperty(
                ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG,
                Long.toString(kafkaConfig.requestTimeoutMs()));
        properties.setProperty(
                ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                Long.toString(kafkaConfig.publishTimeoutMs()));
        return properties;
    }
}
