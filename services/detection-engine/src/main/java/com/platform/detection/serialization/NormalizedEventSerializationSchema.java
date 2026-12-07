package com.platform.detection.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.platform.detection.json.DetectionJson;
import com.platform.detection.model.Event;
import com.platform.detection.model.NormalizedEvent;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

/** Serializes a validated Event as a bounded, versioned normalized contract. */
public final class NormalizedEventSerializationSchema
        implements KafkaRecordSerializationSchema<Event> {

    private static final long serialVersionUID = 1L;
    private final String topic;

    public NormalizedEventSerializationSchema(String topic) {
        if (topic == null || topic.isBlank() || topic.length() > 249) {
            throw new IllegalArgumentException("invalid normalized topic");
        }
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            Event element, KafkaSinkContext context, Long timestamp) {
        NormalizedEvent normalized = NormalizedEvent.from(element);
        try {
            byte[] value = DetectionJson.mapper().writeValueAsBytes(normalized);
            if (value.length > 64 * 1024) {
                throw new IllegalArgumentException("normalized event exceeds its byte bound");
            }
            // Stable key: the event id gives consumers an idempotency guard.
            byte[] key = normalized.eventId().getBytes(StandardCharsets.UTF_8);
            return new ProducerRecord<>(topic, null, null, key, value);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException(
                    "could not serialize normalized event " + normalized.eventId(), ex);
        }
    }
}
