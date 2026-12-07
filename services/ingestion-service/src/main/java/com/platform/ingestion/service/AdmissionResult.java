package com.platform.ingestion.service;

public enum AdmissionResult {
    ACCEPTED,
    QUEUE_FULL,
    STOPPING,
    /**
     * The event was offered to the queue but durability could not be
     * confirmed. The client should retry; processing remains idempotent by
     * event id, so the first attempt may still complete.
     */
    DURABILITY_UNAVAILABLE
}
