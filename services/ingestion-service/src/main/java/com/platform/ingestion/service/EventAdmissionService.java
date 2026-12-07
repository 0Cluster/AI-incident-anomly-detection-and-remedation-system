package com.platform.ingestion.service;

import com.platform.ingestion.lifecycle.IngestionLifecycle;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.queue.EventQueue;

import java.util.Objects;
import java.util.Optional;

/**
 * The only path from HTTP validation into the queue.
 *
 * <p>The lifecycle read lock is held across the state check, the
 * non-blocking offer, and the optional durable write. Shutdown takes the
 * write lock, so it cannot transition to STOPPING until every admission that
 * already observed RUNNING has completed. Once the transition is visible,
 * offers are impossible and new requests are counted as shutdown rejects.</p>
 *
 * <p>With a {@link DurableEventStore}, the event is offered first and then
 * persisted before the caller acknowledges it. If persistence fails the
 * caller receives {@link AdmissionResult#DURABILITY_UNAVAILABLE}; the queued
 * event may still be processed, which is safe because processing is
 * idempotent by event id.</p>
 */
public final class EventAdmissionService {

    private final IngestionLifecycle lifecycle;
    private final EventQueue queue;
    private final DurableEventStore durableStore;

    public EventAdmissionService(IngestionLifecycle lifecycle, EventQueue queue) {
        this(lifecycle, queue, DurableEventStore.none());
    }

    public EventAdmissionService(
            IngestionLifecycle lifecycle,
            EventQueue queue,
            DurableEventStore durableStore) {
        this.lifecycle = Objects.requireNonNull(lifecycle, "lifecycle must not be null");
        this.queue = Objects.requireNonNull(queue, "queue must not be null");
        this.durableStore = Objects.requireNonNull(durableStore, "durableStore must not be null");
    }

    public AdmissionResult admit(EventPayload event) {
        Optional<AdmissionResult> result = lifecycle.withAdmission(() -> {
            if (!queue.offer(event)) {
                return AdmissionResult.QUEUE_FULL;
            }
            try {
                durableStore.persist(event);
            } catch (DurableAdmissionException ex) {
                return AdmissionResult.DURABILITY_UNAVAILABLE;
            }
            return AdmissionResult.ACCEPTED;
        });
        if (result.isEmpty()) {
            queue.recordShutdownRejected();
            return AdmissionResult.STOPPING;
        }
        return result.get();
    }
}
