package com.platform.ingestion.worker;

import com.platform.ingestion.model.EventPayload;

import java.util.List;
import java.util.Objects;

/**
 * Runs processors in declaration order and stops on the first failure. The
 * current service uses this to preserve the existing MySQL write before the
 * Kafka publish; the two operations are not one atomic transaction.
 */
public final class CompositeEventProcessor implements EventProcessor {

    private final List<EventProcessor> delegates;

    public CompositeEventProcessor(List<EventProcessor> delegates) {
        Objects.requireNonNull(delegates, "delegates must not be null");
        this.delegates = List.copyOf(delegates);
        if (this.delegates.isEmpty()) {
            throw new IllegalArgumentException("delegates must not be empty");
        }
    }

    @Override
    public void process(EventPayload event) throws Exception {
        Objects.requireNonNull(event, "event must not be null");
        for (EventProcessor delegate : delegates) {
            delegate.process(event);
        }
    }
}
