package com.platform.detection.model;

import java.io.Serializable;
import java.util.Objects;

/**
 * Versioned normalized event contract. It is derived from a validated
 * {@link Event} and intentionally keeps only the identity/time/error facts the
 * platform can prove. The business payload is not copied forward.
 */
public record NormalizedEvent(
        int schemaVersion,
        String eventId,
        String eventType,
        String source,
        long eventTimeMillis,
        boolean error) implements Serializable {

    private static final long serialVersionUID = 1L;
    public static final int SCHEMA_VERSION = 1;

    public NormalizedEvent {
        if (eventId == null || eventId.isBlank() || eventId.length() > 256) {
            throw new IllegalArgumentException("invalid eventId");
        }
        if (eventType == null || eventType.isBlank() || eventType.length() > 128) {
            throw new IllegalArgumentException("invalid eventType");
        }
        if (source == null || source.isBlank() || source.length() > 128) {
            throw new IllegalArgumentException("invalid source");
        }
        if (eventTimeMillis <= 0) {
            throw new IllegalArgumentException("eventTimeMillis must be positive");
        }
        if (schemaVersion != SCHEMA_VERSION) {
            throw new IllegalArgumentException("unsupported schema version");
        }
    }

    public static NormalizedEvent from(Event event) {
        Objects.requireNonNull(event, "event");
        return new NormalizedEvent(
                SCHEMA_VERSION,
                event.getEventId(),
                event.getEventType(),
                event.getSource(),
                event.getEventTimeMillis(),
                event.isError());
    }
}
