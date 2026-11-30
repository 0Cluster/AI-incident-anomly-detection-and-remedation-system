package com.platform.detection.model;

import java.io.Serializable;
import java.time.Instant;

/**
 * Validated event facts used by the detector. The business payload is not
 * retained after validation because the count window needs only identity,
 * event time and the error classification derived from {@code eventType}.
 */
public class Event implements Serializable {

    private static final long serialVersionUID = 1L;

    private String eventId;
    private String eventType;
    private String source;
    private long eventTimeMillis;

    public Event() {
    }

    public Event(String eventId, String eventType, String source, long eventTimeMillis) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.source = source;
        this.eventTimeMillis = eventTimeMillis;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public long getEventTimeMillis() {
        return eventTimeMillis;
    }

    public void setEventTimeMillis(long eventTimeMillis) {
        this.eventTimeMillis = eventTimeMillis;
    }

    public Instant eventTime() {
        return Instant.ofEpochMilli(eventTimeMillis);
    }

    /**
     * The repository event contract has no severity field. The only observed
     * failure convention is the existing {@code payment.failed} fixture, so
     * the detector uses the anchored {@code .failed} event-type suffix. This
     * is documented as a contract gap, not presented as a pre-existing field.
     */
    public boolean isError() {
        return eventType != null && eventType.endsWith(".failed");
    }

    public GroupingKey groupingKey() {
        return new GroupingKey(source, eventType);
    }

    @Override
    public String toString() {
        return "Event[eventId=" + eventId
                + ", eventType=" + eventType
                + ", source=" + source
                + ", eventTimeMillis=" + eventTimeMillis
                + ", error=" + isError()
                + "]";
    }
}
