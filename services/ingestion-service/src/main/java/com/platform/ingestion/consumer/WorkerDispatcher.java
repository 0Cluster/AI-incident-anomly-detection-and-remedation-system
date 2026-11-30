package com.platform.ingestion.consumer;

import java.time.Duration;

/**
 * Bounded worker dispatch used by the consumer owner. Submitting a task must
 * never block the owner; {@link #submit(Runnable)} returns {@code false} when
 * the bounded queue is full so the owner can pause partitions and keep polling
 * for heartbeats and completion events.
 */
public interface WorkerDispatcher {

    boolean submit(Runnable task);

    int queuedTaskCount();

    int activeWorkerCount();

    void close(Duration timeout);
}
