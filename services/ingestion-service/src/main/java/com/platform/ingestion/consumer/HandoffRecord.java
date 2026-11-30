package com.platform.ingestion.consumer;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.util.Objects;

/**
 * Immutable-by-convention handoff record: original key/value bytes plus bounded
 * metadata headers. The producer only reads it.
 */
public record HandoffRecord(String topic, byte[] key, byte[] value, Headers headers) {

    public HandoffRecord {
        Objects.requireNonNull(topic, "topic must not be null");
        if (topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        key = key == null ? null : key.clone();
        value = value == null ? null : value.clone();
        RecordHeaders copy = new RecordHeaders();
        if (headers != null) {
            for (Header header : headers) {
                copy.add(header.key(), header.value() == null ? null : header.value().clone());
            }
        }
        headers = copy;
    }

    @Override
    public byte[] key() {
        return key == null ? null : key.clone();
    }

    @Override
    public byte[] value() {
        return value == null ? null : value.clone();
    }

    @Override
    public Headers headers() {
        RecordHeaders copy = new RecordHeaders();
        for (Header header : headers) {
            copy.add(header.key(), header.value() == null ? null : header.value().clone());
        }
        return copy;
    }
}
