package com.platform.ingestion.api;

/**
 * Operational snapshot. These counters are process-local; they reset on
 * restart because there is no persistent store yet.
 */
public record HealthResponse(
        String status,
        int queueSize,
        int queueCapacity,
        long offeredCount,
        long acceptedCount,
        long rejectedCount,
        long processedCount,
        long failedCount,
        long shutdownRejectedCount) {
}
