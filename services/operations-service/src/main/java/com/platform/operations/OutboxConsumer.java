package com.platform.operations;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Bounded Kafka consumer for the operations outbox.
 *
 * <p>Offsets are committed only after a record is handled or dead-lettered. A
 * handler and dead-letter failure stops the batch without committing, so the
 * record is redelivered. Because earlier records in the same batch may already
 * have been handled, the delivery guarantee is at-least-once and the processor
 * deduplicates by key within its lifetime.</p>
 */
public final class OutboxConsumer implements AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;
    private final OutboxProcessor processor;
    private final List<String> topics;

    public OutboxConsumer(
            KafkaConsumer<String, byte[]> consumer,
            List<String> topics,
            OutboxProcessor processor) {
        this.consumer = consumer;
        this.topics = List.copyOf(topics);
        this.processor = processor;
    }

    public record Outcome(
            int handled, int deadLettered, int duplicates, int records) {}

    /** Subscribe once; repeated calls are harmless. */
    public void subscribe() {
        consumer.subscribe(topics);
    }

    /**
     * Poll one bounded batch, process it, and commit the next offsets.
     *
     * @throws OutboxProcessor.DeliveryFailed when a record could not be handled
     *     or dead-lettered; nothing from that record onward is committed.
     */
    public Outcome pollOnce(Duration timeout, int maxRecords) {
        int bounded = Math.max(1, Math.min(maxRecords, 500));
        ConsumerRecords<String, byte[]> records = consumer.poll(timeout);
        Map<TopicPartition, OffsetAndMetadata> commits = new HashMap<>();
        List<TopicPartition> paused = new ArrayList<>();
        int handled = 0;
        int deadLettered = 0;
        int duplicates = 0;
        int processed = 0;
        for (ConsumerRecord<String, byte[]> record : records) {
            if (processed >= bounded) {
                paused.add(new TopicPartition(record.topic(), record.partition()));
                break;
            }
            try {
                switch (processor.process(record.topic(), record.key(), record.value())) {
                    case HANDLED -> handled++;
                    case DEAD_LETTERED -> deadLettered++;
                    case DUPLICATE -> duplicates++;
                }
            } catch (OutboxProcessor.DeliveryFailed failed) {
                // Seek back so the failed record is redelivered, then stop.
                TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                consumer.seek(partition, record.offset());
                commit(commits);
                throw failed;
            }
            commits.put(
                    new TopicPartition(record.topic(), record.partition()),
                    new OffsetAndMetadata(record.offset() + 1));
            processed++;
        }
        commit(commits);
        return new Outcome(handled, deadLettered, duplicates, processed);
    }

    private void commit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        if (!offsets.isEmpty()) {
            consumer.commitSync(offsets);
        }
    }

    @Override
    public void close() {
        consumer.close();
    }
}
