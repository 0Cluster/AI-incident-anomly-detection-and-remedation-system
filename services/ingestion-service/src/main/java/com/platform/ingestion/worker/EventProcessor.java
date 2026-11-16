package com.platform.ingestion.worker;

import com.platform.ingestion.model.EventPayload;

/**
 * Replacement point for real processing (Kafka produce, database write, etc.).
 * Implementations may throw; the worker records a failure and keeps consuming.
 */
@FunctionalInterface
public interface EventProcessor {

    void process(EventPayload event) throws Exception;
}
