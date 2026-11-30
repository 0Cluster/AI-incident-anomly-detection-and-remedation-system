package com.platform.ingestion.consumer;

import com.platform.ingestion.config.KafkaConsumerConfig;
import com.platform.ingestion.support.TestEvents;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class ConsumerTestSupport {

    static final TopicPartition PARTITION_0 = new TopicPartition("events.raw.v1", 0);
    static final TopicPartition PARTITION_1 = new TopicPartition("events.raw.v1", 1);
    static final long TIMESTAMP = 1_700_000_000_000L;

    private ConsumerTestSupport() {
    }

    static KafkaConsumerConfig config() {
        return new KafkaConsumerConfig(
                true,
                "test-consumer-group",
                "test-consumer",
                "events.raw.v1",
                "events.retry.v1",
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
                3);
    }

    static ConsumerRecord<byte[], byte[]> record(
            TopicPartition partition, long offset, String eventId) {
        return record(partition, offset, TestEvents.body(eventId), new RecordHeaders());
    }

    static ConsumerRecord<byte[], byte[]> record(
            TopicPartition partition, long offset, String body, Headers headers) {
        byte[] key = "checkout-api".getBytes(StandardCharsets.UTF_8);
        byte[] value = body.getBytes(StandardCharsets.UTF_8);
        return new ConsumerRecord<>(
                partition.topic(),
                partition.partition(),
                offset,
                TIMESTAMP,
                TimestampType.CREATE_TIME,
                null,
                key.length,
                value.length,
                key,
                value,
                headers,
                Optional.empty());
    }

    static ConsumerRecord<byte[], byte[]> rawRecord(
            TopicPartition partition, long offset, byte[] value) {
        return new ConsumerRecord<>(
                partition.topic(),
                partition.partition(),
                offset,
                TIMESTAMP,
                TimestampType.CREATE_TIME,
                null,
                -1,
                value.length,
                null,
                value,
                new RecordHeaders(),
                Optional.empty());
    }

    static ConsumerRecords<byte[], byte[]> records(
            ConsumerRecord<byte[], byte[]>... records) {
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> byPartition =
                new HashMap<>();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            byPartition.computeIfAbsent(
                    new TopicPartition(record.topic(), record.partition()),
                    ignored -> new ArrayList<>()).add(record);
        }
        return new ConsumerRecords<>(byPartition);
    }
}
