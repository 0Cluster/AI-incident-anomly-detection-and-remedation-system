package com.platform.ingestion.model;

/**
 * Fixed, documented limits for the scalar event fields. Payload limits are
 * configurable because they are tied to the request-body budget.
 */
public final class EventLimits {

    public static final int MAX_ID_LENGTH = 128;
    public static final int MAX_EVENT_TYPE_LENGTH = 128;
    public static final int MAX_SOURCE_LENGTH = 128;

    private EventLimits() {
    }
}
