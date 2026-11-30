package com.platform.detection.serialization;

import com.platform.detection.json.DetectionJson;
import com.platform.detection.model.InvalidEvent;
import com.platform.detection.model.RawKafkaEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

class InvalidEventDlqSerializationTest {

    @Test
    void preservesOriginalBytesAndBoundedReason() throws Exception {
        byte[] value = "{\"bad\":true".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        RawKafkaEvent raw = new RawKafkaEvent(
                "events.raw.v1", 1, 42L, 1_700_000_000_000L,
                "checkout-api".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                value, Long.MIN_VALUE);
        InvalidEvent invalid = new InvalidEvent(raw, "evt-9", "malformed JSON");

        ProducerRecord<byte[], byte[]> record =
                new InvalidEventDlqSerializationSchema("events.dlq.v1")
                        .serialize(invalid, null, null);

        var envelope = DetectionJson.mapper().readTree(record.value());
        assertThat(envelope.get("originalTopic").asText()).isEqualTo("events.raw.v1");
        assertThat(envelope.get("originalPartition").asInt()).isEqualTo(1);
        assertThat(envelope.get("originalOffset").asLong()).isEqualTo(42L);
        assertThat(envelope.get("originalValueBase64").asText())
                .isEqualTo(Base64.getEncoder().encodeToString(value));
        assertThat(envelope.get("errorClass").asText()).isEqualTo("InvalidEventException");
        assertThat(envelope.get("errorReason").asText()).isEqualTo("malformed JSON");
        assertThat(envelope.get("retryCount").asInt()).isZero();
    }
}
