package com.platform.ingestion.consumer;

import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventDecoderTest {

    private final EventDecoder decoder = new EventDecoder(
            JsonSupport.createObjectMapper(), 65_536, 32_768, 32);

    @Test
    void decodesTheExistingEventPayloadSchema() throws Exception {
        EventPayload event = decoder.decode(
                TestEvents.validBody().getBytes(StandardCharsets.UTF_8));

        assertThat(event.eventId()).isEqualTo("evt-101");
        assertThat(event.eventType()).isEqualTo("payment.failed");
        assertThat(event.source()).isEqualTo("checkout-api");
        assertThat(event.timestamp().toString()).isEqualTo(TestEvents.TIMESTAMP);
        assertThat(event.payload().get("amount").asInt()).isEqualTo(42);
    }

    @Test
    void malformedJsonIsPermanentAndDoesNotEchoThePayload() {
        String body = "{\"eventId\":\"evt-bad\",\"source\":\"checkout-api\"";

        assertThatThrownBy(() -> decoder.decode(body.getBytes(StandardCharsets.UTF_8)))
                .isInstanceOfSatisfying(PermanentEventException.class, ex -> {
                    assertThat(ex.reason()).isEqualTo("malformed JSON");
                    assertThat(ex.eventId()).isNull();
                });
    }

    @Test
    void schemaFailureRetainsEventIdForDlqMetadata() {
        String body = TestEvents.validBody().replace("\"source\": \"checkout-api\",", "");

        assertThatThrownBy(() -> decoder.decode(body.getBytes(StandardCharsets.UTF_8)))
                .isInstanceOfSatisfying(PermanentEventException.class, ex -> {
                    assertThat(ex.eventId()).isEqualTo("evt-101");
                    assertThat(ex.reason()).contains("schema validation failed");
                });
    }

    @Test
    void emptyAndOversizedValuesArePermanent() {
        assertThatThrownBy(() -> decoder.decode(new byte[0]))
                .isInstanceOf(PermanentEventException.class)
                .hasMessageContaining("empty");

        byte[] oversized = new byte[65_537];
        assertThatThrownBy(() -> decoder.decode(oversized))
                .isInstanceOf(PermanentEventException.class)
                .hasMessageContaining("exceeds");
    }

    @Test
    void invalidUtf8IsPermanent() {
        byte[] invalid = new byte[] {(byte) 0xC3, 0x28};

        assertThatThrownBy(() -> decoder.decode(invalid))
                .isInstanceOfSatisfying(PermanentEventException.class, ex -> {
                    assertThat(ex.reason()).isEqualTo("malformed JSON");
                    assertThat(ex.eventId()).isNull();
                });
    }
}
