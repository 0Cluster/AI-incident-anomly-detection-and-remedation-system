package com.platform.detection.serialization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.platform.detection.model.Event;
import com.platform.detection.model.NormalizedEvent;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

class NormalizedEventSerializationSchemaTest {
    @Test
    void publishesABoundedVersionedContractWithAStableKey() {
        var schema = new NormalizedEventSerializationSchema("events.normalized.v1");
        Event event = new Event("evt-1", "payment.failed", "checkout", 1_700_000_000_000L);

        ProducerRecord<byte[], byte[]> record = schema.serialize(event, null, null);

        assertThat(record.topic()).isEqualTo("events.normalized.v1");
        assertThat(new String(record.key(), StandardCharsets.UTF_8)).isEqualTo("evt-1");
        String json = new String(record.value(), StandardCharsets.UTF_8);
        assertThat(json).contains("\"schemaVersion\":1")
                .contains("\"eventId\":\"evt-1\"")
                .contains("\"source\":\"checkout\"")
                .contains("\"error\":true")
                .doesNotContain("payload");
    }

    @Test
    void validationRejectsUntrustedFields() {
        assertThatThrownBy(() -> new NormalizedEvent(2, "evt", "t", "s", 1L, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new NormalizedEvent(1, "", "t", "s", 1L, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new NormalizedEvent(1, "evt", "t", "s", 0L, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new NormalizedEventSerializationSchema(""))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
