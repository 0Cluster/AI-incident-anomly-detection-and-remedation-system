package com.platform.detection.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.platform.detection.json.DetectionJson;
import com.platform.detection.model.DlqEnvelope;
import com.platform.detection.model.InvalidEvent;
import com.platform.detection.model.RawKafkaEvent;
import com.platform.detection.parser.EventParser;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;

/**
 * Reuses the Day 6 DLQ envelope and headers for permanently invalid raw
 * records. Original key/value bytes remain available as Base64; only a bounded,
 * sanitized reason is exposed. No stack trace or payload text is logged here.
 */
public final class InvalidEventDlqSerializationSchema
        implements KafkaRecordSerializationSchema<InvalidEvent> {

    private static final long serialVersionUID = 1L;
    private static final int MAX_HEADER_LENGTH = 1_024;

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

    private final String topic;

    public InvalidEventDlqSerializationSchema(String topic) {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            InvalidEvent element,
            KafkaSinkContext context,
            Long timestamp) {
        RawKafkaEvent raw = element.getRaw();
        if (raw == null) {
            throw new IllegalArgumentException("invalid event has no original Kafka record");
        }
        String handoffId = "detection:"
                + raw.getTopic() + ":"
                + raw.getPartition() + ":"
                + raw.getOffset() + ":0";
        String eventId = element.getEventId();
        String correlationId = eventId == null || eventId.isBlank() ? handoffId : eventId;
        String reason = EventParser.sanitize(element.getReason());
        DlqEnvelope envelope = new DlqEnvelope(
                raw.getTopic(),
                raw.getPartition(),
                raw.getOffset(),
                recordTimestamp(raw),
                raw.getKey() == null ? null : Base64.getEncoder().encodeToString(raw.getKey()),
                raw.getValue() == null ? null : Base64.getEncoder().encodeToString(raw.getValue()),
                eventId,
                null,
                null,
                0,
                "InvalidEventException",
                reason,
                correlationId,
                handoffId);
        Headers headers = headers(raw, eventId, reason, handoffId, correlationId);
        try {
            byte[] value = DetectionJson.mapper().writeValueAsBytes(envelope);
            return new ProducerRecord<>(
                    topic, null, null, raw.getKey(), value, headers);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("could not serialize DLQ envelope", ex);
        }
    }

    private static Headers headers(
            RawKafkaEvent raw,
            String eventId,
            String reason,
            String handoffId,
            String correlationId) {
        Headers headers = new RecordHeaders();
        add(headers, HEADER_HANDOFF_KIND, "dlq");
        add(headers, HEADER_HANDOFF_ID, handoffId);
        add(headers, HEADER_ORIGINAL_TOPIC, raw.getTopic());
        add(headers, HEADER_ORIGINAL_PARTITION, Integer.toString(raw.getPartition()));
        add(headers, HEADER_ORIGINAL_OFFSET, Long.toString(raw.getOffset()));
        add(headers, HEADER_TIMESTAMP, recordTimestamp(raw));
        add(headers, HEADER_ORIGINAL_TIMESTAMP, Long.toString(raw.getKafkaTimestamp()));
        add(headers, HEADER_EVENT_ID, eventId);
        add(headers, HEADER_RETRY_COUNT, "0");
        add(headers, HEADER_RETRY_MAX_ATTEMPTS, "0");
        add(headers, HEADER_ERROR_CLASS, "InvalidEventException");
        add(headers, HEADER_ERROR_REASON, reason);
        add(headers, HEADER_CORRELATION_ID, correlationId);
        add(headers, HEADER_CONTENT_TYPE, "application/json");
        return headers;
    }

    private static String recordTimestamp(RawKafkaEvent raw) {
        return raw.getKafkaTimestamp() < 0
                ? null
                : Instant.ofEpochMilli(raw.getKafkaTimestamp()).toString();
    }

    private static void add(Headers headers, String key, String value) {
        if (value == null) {
            return;
        }
        String bounded = value.length() <= MAX_HEADER_LENGTH
                ? value
                : value.substring(0, MAX_HEADER_LENGTH) + "...";
        headers.add(key, bounded.getBytes(StandardCharsets.UTF_8));
    }
}
