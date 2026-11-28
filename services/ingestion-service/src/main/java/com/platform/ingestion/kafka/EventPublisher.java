package com.platform.ingestion.kafka;

import com.platform.ingestion.model.EventPayload;

import java.util.concurrent.CompletableFuture;

/**
 * Asynchronous boundary between the bounded worker path and a downstream
 * publisher. Completion of the returned future means the downstream system
 * accepted the event; it does not change the HTTP admission contract.
 */
@FunctionalInterface
public interface EventPublisher {

    CompletableFuture<Void> publish(EventPayload event);
}
