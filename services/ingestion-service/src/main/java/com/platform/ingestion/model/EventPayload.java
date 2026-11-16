package com.platform.ingestion.model;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable event accepted by the ingestion API.
 *
 * <p>Java records are only shallowly immutable: all fields are final, but a
 * {@link JsonNode} can be a mutable {@code ObjectNode}/{@code ArrayNode}. The
 * compact constructor therefore stores a defensive deep copy, and the
 * accessor returns another deep copy. Callers can never mutate the JSON state
 * held by this record.</p>
 *
 * <p>This record enforces structural invariants (non-null, non-blank, maximum
 * scalar lengths, non-null payload). The HTTP boundary additionally validates
 * payload byte size, payload depth, exact field names and ISO-8601 timestamp
 * syntax through {@code EventValidator}.</p>
 */
public record EventPayload(
        String eventId,
        String eventType,
        Instant timestamp,
        String source,
        JsonNode payload) {

    public EventPayload {
        eventId = requireText(eventId, "eventId", EventLimits.MAX_ID_LENGTH);
        eventType = requireText(eventType, "eventType", EventLimits.MAX_EVENT_TYPE_LENGTH);
        timestamp = Objects.requireNonNull(timestamp, "timestamp must not be null");
        source = requireText(source, "source", EventLimits.MAX_SOURCE_LENGTH);
        Objects.requireNonNull(payload, "payload must not be null");
        if (payload.isNull()) {
            throw new IllegalArgumentException("payload must not be JSON null");
        }
        payload = payload.deepCopy();
    }

    @Override
    public JsonNode payload() {
        return payload.deepCopy();
    }

    private static String requireText(String value, String field, int maxLength) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        if (value.length() > maxLength) {
            throw new IllegalArgumentException(field + " must be at most " + maxLength + " characters");
        }
        return value;
    }

    /**
     * Never render the payload: it may contain sensitive business data. Logs
     * use event IDs and metadata only.
     */
    @Override
    public String toString() {
        return "EventPayload[eventId=" + eventId
                + ", eventType=" + eventType
                + ", timestamp=" + timestamp
                + ", source=" + source
                + ", payloadType=" + payload.getNodeType() + "]";
    }
}
