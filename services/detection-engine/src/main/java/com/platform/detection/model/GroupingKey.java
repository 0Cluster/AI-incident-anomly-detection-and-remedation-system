package com.platform.detection.model;

import java.io.Serializable;
import java.util.Objects;

/**
 * Existing grouping identity available in the actual event contract. The
 * event schema has {@code source} and {@code eventType} but no
 * {@code service_name}; the incident database's service_name column is not an
 * event field and must not be guessed here.
 */
public class GroupingKey implements Serializable {

    private static final long serialVersionUID = 1L;

    private String source;
    private String eventType;

    public GroupingKey() {
    }

    public GroupingKey(String source, String eventType) {
        this.source = source;
        this.eventType = eventType;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof GroupingKey that)) {
            return false;
        }
        return Objects.equals(source, that.source) && Objects.equals(eventType, that.eventType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(source, eventType);
    }

    @Override
    public String toString() {
        return "GroupingKey[source=" + source + ", eventType=" + eventType + "]";
    }
}
