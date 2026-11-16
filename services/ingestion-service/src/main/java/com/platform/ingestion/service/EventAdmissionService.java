package com.platform.ingestion.service;

import com.platform.ingestion.lifecycle.IngestionLifecycle;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.queue.EventQueue;

import java.util.Optional;

/**
 * The only path from HTTP validation into the queue.
 *
 * <p>The lifecycle read lock is held across the state check and the
 * non-blocking offer. Shutdown takes the write lock, so it cannot transition
 * to STOPPING until every admission that already observed RUNNING has
 * completed its offer. Once the transition is visible, offers are impossible
 * and new requests are counted as shutdown rejects.</p>
 */
public final class EventAdmissionService {

    private final IngestionLifecycle lifecycle;
    private final EventQueue queue;

    public EventAdmissionService(IngestionLifecycle lifecycle, EventQueue queue) {
        this.lifecycle = lifecycle;
        this.queue = queue;
    }

    public AdmissionResult admit(EventPayload event) {
        Optional<Boolean> offered = lifecycle.withAdmission(() -> queue.offer(event));
        if (offered.isEmpty()) {
            queue.recordShutdownRejected();
            return AdmissionResult.STOPPING;
        }
        return offered.get() ? AdmissionResult.ACCEPTED : AdmissionResult.QUEUE_FULL;
    }
}
