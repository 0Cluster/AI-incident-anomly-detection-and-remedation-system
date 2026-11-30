package com.platform.detection.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.platform.detection.json.DetectionJson;
import com.platform.detection.model.IncidentAlert;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

/**
 * Serializes a versioned IncidentAlert as JSON. The key is the existing event
 * source, preserving the same routing identity as the raw event producer where
 * possible. The sink, not this serializer, owns the delivery guarantee.
 */
public final class IncidentAlertSerializationSchema
        implements KafkaRecordSerializationSchema<IncidentAlert> {

    private static final long serialVersionUID = 1L;

    private final String topic;

    public IncidentAlertSerializationSchema(String topic) {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            IncidentAlert element,
            KafkaSinkContext context,
            Long timestamp) {
        try {
            byte[] value = DetectionJson.mapper().writeValueAsBytes(element);
            byte[] key = element.getSource() == null
                    ? null
                    : element.getSource().getBytes(StandardCharsets.UTF_8);
            return new ProducerRecord<>(topic, null, null, key, value);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException(
                    "could not serialize incident alert " + element.getAlertId(), ex);
        }
    }
}
