package com.platform.ingestion.service;

import com.platform.ingestion.model.EventPayload;

/**
 * Optional durable admission step: persist a validated event before the HTTP
 * boundary acknowledges it.
 *
 * <p>Without a durable store, 202 means only that the event entered the
 * bounded in-memory queue. With one, 202 additionally means the event was
 * written to durable storage. Persistence is idempotent by event id, so a
 * client retry after a failed acknowledgement is safe.</p>
 */
@FunctionalInterface
public interface DurableEventStore {

    /**
     * Persist the event. Throws when durability cannot be confirmed.
     */
    void persist(EventPayload event) throws DurableAdmissionException;

    /** Queue-only admission: 202 is not a durability guarantee. */
    static DurableEventStore none() {
        return event -> {
        };
    }
}
