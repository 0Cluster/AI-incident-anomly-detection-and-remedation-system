package com.platform.ingestion.queue;

/**
 * Point-in-time view of queue counters. The admission counters are captured
 * under the same lock as the offer operation, so
 * {@code offeredCount == acceptedCount + rejectedCount} is true for every
 * snapshot. The queue size is the instantaneous ArrayBlockingQueue size at the
 * moment of the snapshot.
 */
public record QueueSnapshot(
        int size,
        int capacity,
        long offeredCount,
        long acceptedCount,
        long rejectedCount,
        long processedCount,
        long failedCount,
        long shutdownRejectedCount) {

    public boolean admissionCountersConsistent() {
        return offeredCount == acceptedCount + rejectedCount;
    }
}
