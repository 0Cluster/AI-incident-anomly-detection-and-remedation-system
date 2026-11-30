package com.platform.detection.parser;

import com.platform.detection.json.DetectionJson;
import com.platform.detection.model.Event;
import com.platform.detection.model.RawKafkaEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventParserTest {

    private static final int MAX_EVENT_BYTES = 65_536;
    private static final int MAX_PAYLOAD_BYTES = 32_768;
    private static final int MAX_PAYLOAD_DEPTH = 32;
    private static final String TIMESTAMP = "2026-11-30T12:00:00Z";

    private static RawKafkaEvent raw(String body) {
        RawKafkaEvent raw = new RawKafkaEvent();
        raw.setValue(body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return raw;
    }

    @Test
    void extractsValidTimestampAsEpochMilliseconds() throws Exception {
        String body = body("evt-1", TIMESTAMP);
        Event event = new EventParser(MAX_EVENT_BYTES, MAX_PAYLOAD_BYTES, MAX_PAYLOAD_DEPTH)
                .parse(raw(body));
        assertThat(event.getEventId()).isEqualTo("evt-1");
        assertThat(event.getEventTimeMillis()).isEqualTo(Instant.parse(TIMESTAMP).toEpochMilli());
        assertThat(event.isError()).isFalse();
    }

    @Test
    void rejectsMissingTimestamp() {
        String body = """
                {"eventId":"evt-2","eventType":"payment.succeeded","source":"checkout-api","payload":{}}
                """;
        assertThatThrownBy(() -> new EventParser(MAX_EVENT_BYTES, MAX_PAYLOAD_BYTES, MAX_PAYLOAD_DEPTH)
                .parse(raw(body)))
                .isInstanceOf(InvalidEventException.class)
                .hasMessageContaining("timestamp is required");
    }

    @Test
    void rejectsNumericTimestampBecauseContractUsesIsoInstant() {
        String body = """
                {"eventId":"evt-3","eventType":"payment.succeeded","timestamp":1700000000,"source":"checkout-api","payload":{}}
                """;
        assertThatThrownBy(() -> new EventParser(MAX_EVENT_BYTES, MAX_PAYLOAD_BYTES, MAX_PAYLOAD_DEPTH)
                .parse(raw(body)))
                .isInstanceOf(InvalidEventException.class)
                .hasMessageContaining("timestamp must be an ISO-8601 instant string");
    }

    @Test
    void rejectsNumericTimestampStringThatIsNotIsoInstant() {
        String body = body("evt-4", "1700000000");
        assertThatThrownBy(() -> new EventParser(MAX_EVENT_BYTES, MAX_PAYLOAD_BYTES, MAX_PAYLOAD_DEPTH)
                .parse(raw(body)))
                .isInstanceOf(InvalidEventException.class)
                .hasMessageContaining("timestamp must be a valid ISO-8601 instant");
    }

    @Test
    void rejectsUnknownFields() {
        String body = """
                {"eventId":"evt-5","eventType":"payment.succeeded","timestamp":"%s","source":"checkout-api","payload":{},"extra":1}
                """.formatted(TIMESTAMP);
        assertThatThrownBy(() -> new EventParser(MAX_EVENT_BYTES, MAX_PAYLOAD_BYTES, MAX_PAYLOAD_DEPTH)
                .parse(raw(body)))
                .isInstanceOf(InvalidEventException.class)
                .hasMessageContaining("extra is not a recognized field");
    }

    @Test
    void rejectsOversizedRecordWithoutQuotingInput() {
        String body = body("evt-6", TIMESTAMP);
        byte[] oversized = new byte[MAX_EVENT_BYTES + 1];
        java.util.Arrays.fill(oversized, (byte) 'a');
        RawKafkaEvent raw = new RawKafkaEvent();
        raw.setValue(oversized);
        assertThatThrownBy(() -> new EventParser(MAX_EVENT_BYTES, MAX_PAYLOAD_BYTES, MAX_PAYLOAD_DEPTH)
                .parse(raw))
                .isInstanceOf(InvalidEventException.class)
                .hasMessageContaining("event value exceeds");
    }

    @Test
    void rejectsMalformedJsonWithoutParserMessage() {
        RawKafkaEvent raw = new RawKafkaEvent();
        raw.setValue("{not json".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThatThrownBy(() -> new EventParser(MAX_EVENT_BYTES, MAX_PAYLOAD_BYTES, MAX_PAYLOAD_DEPTH)
                .parse(raw))
                .isInstanceOf(InvalidEventException.class)
                .hasMessage("malformed JSON");
    }

    private static String body(String eventId, String timestamp) {
        return """
                {"eventId":"%s","eventType":"payment.succeeded","timestamp":"%s","source":"checkout-api","payload":{"amount":42}}
                """.formatted(eventId, timestamp);
    }
}
