package com.platform.ingestion.support;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.platform.ingestion.model.EventPayload;

import java.time.Instant;

public final class TestEvents {

    public static final String TIMESTAMP = "2026-11-16T12:00:00Z";

    private TestEvents() {
    }

    public static String validBody() {
        return body("evt-101");
    }

    public static String body(String eventId) {
        return """
                {
                  "eventId": "%s",
                  "eventType": "payment.failed",
                  "timestamp": "%s",
                  "source": "checkout-api",
                  "payload": {"amount": 42, "currency": "USD"}
                }
                """.formatted(eventId, TIMESTAMP);
    }

    public static EventPayload event(String eventId) {
        return new EventPayload(
                eventId,
                "payment.failed",
                Instant.parse(TIMESTAMP),
                "checkout-api",
                payload());
    }

    public static ObjectNode payload() {
        ObjectNode payload = JsonNodeFactory.instance.objectNode();
        payload.put("amount", 42);
        payload.put("currency", "USD");
        return payload;
    }
}
