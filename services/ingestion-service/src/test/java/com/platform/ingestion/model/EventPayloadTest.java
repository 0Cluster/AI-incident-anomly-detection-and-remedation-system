package com.platform.ingestion.model;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventPayloadTest {

    private final ObjectMapper mapper = JsonSupport.createObjectMapper();

    @Test
    void constructorAndAccessorDefensivelyCopyMutablePayload() {
        ObjectNode source = TestEvents.payload();
        EventPayload event = new EventPayload(
                "evt-1", "payment.failed", Instant.parse(TestEvents.TIMESTAMP), "checkout-api", source);

        source.put("amount", 999);
        assertThat(event.payload().get("amount").asInt()).isEqualTo(42);

        ObjectNode returned = (ObjectNode) event.payload();
        returned.put("amount", 777);
        assertThat(event.payload().get("amount").asInt()).isEqualTo(42);
    }

    @Test
    void rejectsNullBlankAndOversizedScalars() {
        ObjectNode payload = TestEvents.payload();
        Instant timestamp = Instant.parse(TestEvents.TIMESTAMP);

        assertThatThrownBy(() -> new EventPayload(null, "type", timestamp, "source", payload))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("eventId");
        assertThatThrownBy(() -> new EventPayload(" ", "type", timestamp, "source", payload))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("eventId");
        assertThatThrownBy(() -> new EventPayload("x".repeat(129), "type", timestamp, "source", payload))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("128");
        assertThatThrownBy(() -> new EventPayload("id", " ", timestamp, "source", payload))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("eventType");
        assertThatThrownBy(() -> new EventPayload("id", "type", timestamp, null, payload))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("source");
    }

    @Test
    void rejectsNullTimestampPayloadAndJsonNullPayload() {
        ObjectNode payload = TestEvents.payload();
        Instant timestamp = Instant.parse(TestEvents.TIMESTAMP);

        assertThatThrownBy(() -> new EventPayload("id", "type", null, "source", payload))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("timestamp");
        assertThatThrownBy(() -> new EventPayload("id", "type", timestamp, "source", null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("payload");
        assertThatThrownBy(() -> new EventPayload("id", "type", timestamp, "source", NullNode.instance))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("JSON null");
    }

    @Test
    void toStringDoesNotRenderPayloadContents() {
        ObjectNode payload = JsonNodeFactory.instance.objectNode();
        payload.put("secret", "hunter2");
        EventPayload event = new EventPayload(
                "evt-1", "payment.failed", Instant.parse(TestEvents.TIMESTAMP), "checkout-api", payload);

        assertThat(event.toString())
                .contains("evt-1")
                .doesNotContain("hunter2")
                .contains("payloadType=OBJECT");
    }

    @Test
    void jacksonRoundTripPreservesFieldsAndPayload() throws Exception {
        EventPayload event = TestEvents.event("evt-42");

        String json = mapper.writeValueAsString(event);
        EventPayload decoded = mapper.readValue(json, EventPayload.class);

        assertThat(decoded.eventId()).isEqualTo("evt-42");
        assertThat(decoded.eventType()).isEqualTo("payment.failed");
        assertThat(decoded.timestamp()).isEqualTo(Instant.parse(TestEvents.TIMESTAMP));
        assertThat(decoded.source()).isEqualTo("checkout-api");
        assertThat(decoded.payload()).isEqualTo(event.payload());

        JsonNode firstRead = decoded.payload();
        ((ObjectNode) firstRead).put("amount", 1);
        assertThat(decoded.payload().get("amount").asInt()).isEqualTo(42);
    }
}
