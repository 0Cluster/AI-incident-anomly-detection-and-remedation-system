package com.platform.ingestion.persistence;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.service.DurableAdmissionException;
import com.platform.ingestion.service.DurableEventStore;

import java.sql.SQLException;
import java.util.Objects;

/**
 * Durable admission backed by the existing idempotent event store. A duplicate
 * event id is a success: the event is already durable.
 */
public final class JdbcDurableEventStore implements DurableEventStore {

    private final EventStore events;

    public JdbcDurableEventStore(EventStore events) {
        this.events = Objects.requireNonNull(events, "events must not be null");
    }

    @Override
    public void persist(EventPayload event) throws DurableAdmissionException {
        try {
            events.insert(event);
        } catch (SQLException ex) {
            throw new DurableAdmissionException("event_store_unavailable", ex);
        }
    }
}
