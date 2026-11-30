package com.platform.detection.model;

import java.io.Serializable;
import java.util.Arrays;

/**
 * Raw Kafka record retained until the application has validated it. Keeping
 * the original bytes is required for a faithful DLQ handoff when the value is
 * malformed. The event-time field is extracted separately so Flink's source
 * watermark generator never has to inspect user payloads.
 */
public class RawKafkaEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String topic;
    private int partition;
    private long offset;
    private long kafkaTimestamp;
    private byte[] key;
    private byte[] value;
    private long eventTimeMillis = Long.MIN_VALUE;

    public RawKafkaEvent() {
    }

    public RawKafkaEvent(
            String topic,
            int partition,
            long offset,
            long kafkaTimestamp,
            byte[] key,
            byte[] value,
            long eventTimeMillis) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.kafkaTimestamp = kafkaTimestamp;
        this.key = key;
        this.value = value;
        this.eventTimeMillis = eventTimeMillis;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public int getPartition() {
        return partition;
    }

    public void setPartition(int partition) {
        this.partition = partition;
    }

    public long getOffset() {
        return offset;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    public long getKafkaTimestamp() {
        return kafkaTimestamp;
    }

    public void setKafkaTimestamp(long kafkaTimestamp) {
        this.kafkaTimestamp = kafkaTimestamp;
    }

    public byte[] getKey() {
        return key;
    }

    public void setKey(byte[] key) {
        this.key = key;
    }

    public byte[] getValue() {
        return value;
    }

    public void setValue(byte[] value) {
        this.value = value;
    }

    public long getEventTimeMillis() {
        return eventTimeMillis;
    }

    public void setEventTimeMillis(long eventTimeMillis) {
        this.eventTimeMillis = eventTimeMillis;
    }

    @Override
    public String toString() {
        return "RawKafkaEvent[topic=" + topic
                + ", partition=" + partition
                + ", offset=" + offset
                + ", valueLength=" + (value == null ? 0 : value.length)
                + ", keyLength=" + (key == null ? 0 : key.length)
                + "]";
    }

    /** Package-visible copy constructor is intentionally avoided; tests use setters. */
    static byte[] copy(byte[] bytes) {
        return bytes == null ? null : Arrays.copyOf(bytes, bytes.length);
    }
}
