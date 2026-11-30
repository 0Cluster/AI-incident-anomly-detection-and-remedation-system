package com.platform.ingestion.consumer;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.OptionalLong;

/**
 * Narrow owner-thread view of the Kafka consumer. Only the consumer owner
 * thread may call these methods; workers only produce completion events.
 *
 * <p>The interface exists so the poll/commit/rebalance logic can be tested
 * without an embedded broker. The production implementation is a direct
 * wrapper around {@code KafkaConsumer<byte[], byte[]>}.</p>
 */
public interface ConsumerClient {

    ConsumerRecords<byte[], byte[]> poll(Duration timeout);

    void subscribe(Collection<String> topics, ConsumerRebalanceListener listener);

    void pause(Collection<TopicPartition> partitions);

    void resume(Collection<TopicPartition> partitions);

    void seek(TopicPartition partition, long offset);

    void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout);

    OffsetAndMetadata committed(TopicPartition partition, Duration timeout);

    OptionalLong currentLag(TopicPartition partition);

    void wakeup();

    void close(Duration timeout);
}
