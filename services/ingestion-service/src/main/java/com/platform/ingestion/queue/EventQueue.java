package com.platform.ingestion.queue;

import com.platform.ingestion.model.EventPayload;

import java.util.concurrent.TimeUnit;

/**
 * Small abstraction between admission/workers and the in-memory queue. Kafka
 * will eventually implement a different adapter with different durability
 * semantics; the rest of the service should not depend on ArrayBlockingQueue.
 */
public interface EventQueue {

    /**
     * Non-blocking admission. Returns false when the queue is full.
     */
    boolean offer(EventPayload event);

    /**
     * Worker-side consumption. Returns null when the timeout expires.
     */
    EventPayload poll(long timeout, TimeUnit unit) throws InterruptedException;

    int size();

    int capacity();

    void recordProcessed();

    void recordFailed();

    void recordShutdownRejected();

    QueueSnapshot snapshot();
}
