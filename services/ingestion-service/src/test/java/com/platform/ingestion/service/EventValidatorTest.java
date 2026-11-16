package com.platform.ingestion.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.support.TestEvents;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;

class EventValidatorTest {

    private final ObjectMapper mapper = JsonSupport.createObjectMapper();
    private final EventValidator validator = new EventValidator(mapper, 1_024, 4);

    @Test
    void acceptsValidEvent() {
        assertThatCode(() -> validator.validate(read(TestEvents.validBody())))
                .doesNotThrowAnyException();
    }

    @Test
    void reportsMissingFieldsAsValidationErrors() {
        ValidationException ex = thrownBy(
                () -> validator.validate(read("{}")), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field)
                .containsExactlyInAnyOrder("eventId", "eventType", "timestamp", "source", "payload");
    }

    @Test
    void rejectsUnknownField() {
        String json = TestEvents.validBody().replaceFirst("\\{", "{\"unexpected\":true,");
        ValidationException ex = thrownBy(
                () -> validator.validate(read(json)), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field).contains("unexpected");
        assertThat(ex.errors()).extracting(ValidationError::message)
                .contains("is not a recognized field");
    }

    @Test
    void rejectsWrongTypesAndBlankFields() {
        String json = """
                {"eventId":123,"eventType":"  ","timestamp":123,"source":null,"payload":{}}
                """;
        ValidationException ex = thrownBy(
                () -> validator.validate(read(json)), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field)
                .contains("eventId", "eventType", "timestamp", "source");
    }

    @Test
    void rejectsInvalidTimestampAsMalformedRequest() {
        String json = TestEvents.validBody().replace(TestEvents.TIMESTAMP, "not-an-instant");
        MalformedRequestException ex = thrownBy(
                () -> validator.validate(read(json)), MalformedRequestException.class);

        assertThat(ex).hasMessageContaining("ISO-8601");
    }

    @Test
    void blankTimestampIsAFieldValidationErrorNotASyntaxError() {
        String json = TestEvents.validBody().replace(TestEvents.TIMESTAMP, "   ");
        ValidationException ex = thrownBy(
                () -> validator.validate(read(json)), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field).contains("timestamp");
    }

    @Test
    void rejectsNullPayload() {
        String json = TestEvents.validBody().replace(
                "{\"amount\": 42, \"currency\": \"USD\"}", "null");
        ValidationException ex = thrownBy(
                () -> validator.validate(read(json)), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field).contains("payload");
    }

    @Test
    void rejectsPayloadOverByteLimit() {
        EventValidator small = new EventValidator(mapper, 10, 4);
        ValidationException ex = thrownBy(
                () -> small.validate(read(TestEvents.validBody())), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field).contains("payload");
        assertThat(ex.errors()).extracting(ValidationError::message)
                .anyMatch(message -> message.contains("bytes"));
    }

    @Test
    void rejectsPayloadOverDepthLimit() {
        EventValidator shallow = new EventValidator(mapper, 1_024, 2);
        String json = """
                {"eventId":"id","eventType":"type","timestamp":"2026-11-16T12:00:00Z",
                 "source":"source","payload":{"a":{"b":1}}}
                """;
        ValidationException ex = thrownBy(
                () -> shallow.validate(read(json)), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field).contains("payload");
        assertThat(ex.errors()).extracting(ValidationError::message)
                .anyMatch(message -> message.contains("levels deep"));
    }

    @Test
    void rejectsNonObjectRoot() {
        ValidationException ex = thrownBy(
                () -> validator.validate(read("[]")), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field).contains("body");
    }

    @Test
    void rejectsOversizedScalarField() {
        String json = TestEvents.validBody().replace("evt-101", "x".repeat(129));
        ValidationException ex = thrownBy(
                () -> validator.validate(read(json)), ValidationException.class);

        assertThat(ex.errors()).extracting(ValidationError::field).contains("eventId");
    }

    private static <T extends Throwable> T thrownBy(ThrowingCallable callable, Class<T> type) {
        Throwable thrown = catchThrowable(callable);
        assertThat(thrown).isInstanceOf(type);
        return type.cast(thrown);
    }

    private JsonNode read(String json) throws Exception {
        return mapper.readTree(json);
    }
}
