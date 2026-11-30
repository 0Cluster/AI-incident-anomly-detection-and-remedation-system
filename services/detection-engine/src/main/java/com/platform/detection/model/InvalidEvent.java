package com.platform.detection.model;

import java.io.Serializable;

/** A record that cannot become a valid event and must be sent to the DLQ. */
public class InvalidEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private RawKafkaEvent raw;
    private String eventId;
    private String reason;

    public InvalidEvent() {
    }

    public InvalidEvent(RawKafkaEvent raw, String eventId, String reason) {
        this.raw = raw;
        this.eventId = eventId;
        this.reason = reason;
    }

    public RawKafkaEvent getRaw() {
        return raw;
    }

    public void setRaw(RawKafkaEvent raw) {
        this.raw = raw;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }
}
