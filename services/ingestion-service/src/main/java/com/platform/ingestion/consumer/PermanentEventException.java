package com.platform.ingestion.consumer;

/**
 * A payload that cannot become a valid event. These failures are routed to the
 * DLQ; dependency failures are deliberately not represented by this type.
 */
public final class PermanentEventException extends Exception {

    private final String eventId;
    private final String reason;

    public PermanentEventException(String reason, String eventId) {
        super(reason);
        this.reason = reason;
        this.eventId = eventId;
    }

    public PermanentEventException(String reason, String eventId, Throwable cause) {
        super(reason, cause);
        this.reason = reason;
        this.eventId = eventId;
    }

    public String eventId() {
        return eventId;
    }

    public String reason() {
        return reason;
    }
}
