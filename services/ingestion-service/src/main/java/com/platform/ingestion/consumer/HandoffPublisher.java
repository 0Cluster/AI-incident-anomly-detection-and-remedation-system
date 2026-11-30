package com.platform.ingestion.consumer;

import java.util.concurrent.CompletableFuture;

/**
 * Asynchronous retry/DLQ handoff boundary. Completion means the broker
 * acknowledged the record; failure means the source offset must not be marked
 * complete.
 */
@FunctionalInterface
public interface HandoffPublisher {

    CompletableFuture<Void> publish(HandoffRecord record);
}
