package com.platform.ingestion.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.KafkaConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Objects;

/**
 * Builds the durable retry handoff and the DLQ envelope.
 *
 * <p>Retry records keep the original key and value bytes so a future re-drive
 * can republish them to the raw topic. DLQ records use a JSON envelope because
 * the original bytes may not be valid JSON or UTF-8. In both cases the stable
 * handoff identity is {@code originTopic:partition:offset:attempt}, repeated in
 * the {@code x-handoff-id} header and in the DLQ envelope.</p>
 */
public final class HandoffRecordFactory {

    public static final String HEADER_HANDOFF_ID = "x-handoff-id";
    public static final String HEADER_HANDOFF_KIND = "x-handoff-kind";
    public static final String HEADER_ORIGINAL_TOPIC = "x-original-topic";
    public static final String HEADER_ORIGINAL_PARTITION = "x-original-partition";
    public static final String HEADER_ORIGINAL_OFFSET = "x-original-offset";
    public static final String HEADER_TIMESTAMP = "x-timestamp";
    public static final String HEADER_ORIGINAL_TIMESTAMP = "x-original-timestamp";
    public static final String HEADER_EVENT_ID = "x-event-id";
    public static final String HEADER_RETRY_COUNT = "x-retry-count";
    public static final String HEADER_RETRY_MAX_ATTEMPTS = "x-retry-max-attempts";
    public static final String HEADER_ERROR_CLASS = "x-error-class";
    public static final String HEADER_ERROR_REASON = "x-error-reason";
    public static final String HEADER_CORRELATION_ID = "x-correlation-id";
    public static final String HEADER_CONTENT_TYPE = "x-content-type";

    private final ObjectMapper mapper;
    private final KafkaConsumerConfig config;

    public HandoffRecordFactory(ObjectMapper mapper, KafkaConsumerConfig config) {
        this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    /**
     * The next attempt number for a raw record. A fresh record has no retry
     * header and becomes attempt 1. A re-driven record carries the previous
     * attempt in {@code x-retry-count}; this method increments it.
     */
    public int nextRetryAttempt(ConsumerRecord<byte[], byte[]> record) {
        int previous = Math.max(0, headerInt(record, HEADER_RETRY_COUNT, 0));
        return previous >= config.retryMaxAttempts()
                ? config.retryMaxAttempts() + 1
                : previous + 1;
    }

    public int currentRetryCount(ConsumerRecord<byte[], byte[]> record) {
        return Math.min(
                config.retryMaxAttempts() + 1,
                Math.max(0, headerInt(record, HEADER_RETRY_COUNT, 0)));
    }

    public boolean retryExhausted(int attempt) {
        return attempt > config.retryMaxAttempts();
    }

    public HandoffRecord retry(
            ConsumerRecord<byte[], byte[]> record,
            String eventId,
            Throwable failure,
            int attempt) {
        String handoffId = handoffId(record, attempt);
        Headers headers = headers(record, "retry", handoffId, attempt, eventId, failure);
        return new HandoffRecord(config.retryTopic(), record.key(), record.value(), headers);
    }

    public HandoffRecord dlq(
            ConsumerRecord<byte[], byte[]> record,
            String eventId,
            String eventType,
            String eventTimestamp,
            Throwable failure,
            int retryCount) throws JsonProcessingException {
        String handoffId = handoffId(record, retryCount);
        String correlationId = correlationId(record, eventId, handoffId);
        DlqEnvelope envelope = new DlqEnvelope(
                record.topic(),
                record.partition(),
                record.offset(),
                recordTimestamp(record),
                record.key() == null ? null : Base64.getEncoder().encodeToString(record.key()),
                record.value() == null
                        ? null
                        : Base64.getEncoder().encodeToString(record.value()),
                eventId,
                eventType,
                eventTimestamp,
                retryCount,
                FailureReason.className(failure),
                FailureReason.describe(failure),
                correlationId,
                handoffId);
        Headers headers = headers(record, "dlq", handoffId, retryCount, eventId, failure);
        return new HandoffRecord(
                config.dlqTopic(), record.key(), mapper.writeValueAsBytes(envelope), headers);
    }

    private Headers headers(
            ConsumerRecord<byte[], byte[]> record,
            String kind,
            String handoffId,
            int retryCount,
            String eventId,
            Throwable failure) {
        Headers headers = new RecordHeaders();
        add(headers, HEADER_HANDOFF_KIND, kind);
        add(headers, HEADER_HANDOFF_ID, handoffId);
        add(headers, HEADER_ORIGINAL_TOPIC, record.topic());
        add(headers, HEADER_ORIGINAL_PARTITION, Integer.toString(record.partition()));
        add(headers, HEADER_ORIGINAL_OFFSET, Long.toString(record.offset()));
        add(headers, HEADER_TIMESTAMP, recordTimestamp(record));
        add(headers, HEADER_ORIGINAL_TIMESTAMP, Long.toString(record.timestamp()));
        add(headers, HEADER_EVENT_ID, eventId);
        add(headers, HEADER_RETRY_COUNT, Integer.toString(retryCount));
        add(headers, HEADER_RETRY_MAX_ATTEMPTS, Integer.toString(config.retryMaxAttempts()));
        add(headers, HEADER_ERROR_CLASS, FailureReason.className(failure));
        add(headers, HEADER_ERROR_REASON, FailureReason.describe(failure));
        add(headers, HEADER_CORRELATION_ID, correlationId(record, eventId, handoffId));
        add(headers, HEADER_CONTENT_TYPE, "application/json");
        return headers;
    }

    private static String correlationId(
            ConsumerRecord<byte[], byte[]> record, String eventId, String handoffId) {
        String existing = headerString(record, HEADER_CORRELATION_ID);
        if (existing != null && !existing.isBlank()) {
            return existing;
        }
        if (eventId != null && !eventId.isBlank()) {
            return eventId;
        }
        return handoffId;
    }

    private static String handoffId(ConsumerRecord<byte[], byte[]> record, int attempt) {
        return record.topic()
                + ":" + record.partition()
                + ":" + record.offset()
                + ":" + attempt;
    }

    private static String recordTimestamp(ConsumerRecord<byte[], byte[]> record) {
        return record.timestamp() < 0
                ? null
                : Instant.ofEpochMilli(record.timestamp()).toString();
    }

    private static void add(Headers headers, String key, String value) {
        if (value == null) {
            return;
        }
        String bounded = value.length() <= 1_024 ? value : value.substring(0, 1_024) + "...";
        headers.add(key, bounded.getBytes(StandardCharsets.UTF_8));
    }

    private static String headerString(ConsumerRecord<byte[], byte[]> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static int headerInt(
            ConsumerRecord<byte[], byte[]> record, String name, int defaultValue) {
        String raw = headerString(record, name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException ex) {
            return defaultValue;
        }
    }
}
