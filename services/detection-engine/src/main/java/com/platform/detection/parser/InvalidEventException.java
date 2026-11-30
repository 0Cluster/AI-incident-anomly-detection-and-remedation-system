package com.platform.detection.parser;

/**
 * A permanent validation failure. The reason is deliberately generic and
 * bounded; it never contains a stack trace, credentials or the raw payload.
 */
public final class InvalidEventException extends Exception {

    private final String eventId;
    private final String reason;

    public InvalidEventException(String reason, String eventId) {
        super(reason);
        this.reason = reason;
        this.eventId = eventId;
    }

    public InvalidEventException(String reason, String eventId, Throwable cause) {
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
