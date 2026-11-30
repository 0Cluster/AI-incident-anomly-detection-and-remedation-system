package com.platform.ingestion.consumer;

import java.util.Map;

/**
 * Immutable, process-local consumer metrics. These are the signals available
 * without adding a metrics registry or exporter. They are exposed through the
 * existing {@code /healthz} response when the consumer is wired.
 *
 * <p>All counters are monotonic except the gauges {@code lastPollGapNanos},
 * {@code pausedPartitions}, {@code workerQueueDepth}, {@code activeWorkers},
 * and {@code lagByPartition}. Commit latency is a cumulative nanosecond total;
 * divide by
 * {@code commitSuccesses + commitFailures} for an average.</p>
 */
public record ConsumerMetricsSnapshot(
        long recordsConsumed,
        long recordsProcessed,
        long permanentFailures,
        long processingFailures,
        long retryPublished,
        long dlqPublished,
        long handoffFailures,
        long interrupted,
        long dispatched,
        long noCommit,
        long commitSuccesses,
        long commitFailures,
        long commitLatencyNanos,
        long pollCount,
        long pollErrors,
        long lastPollGapNanos,
        long maxPollGapNanos,
        long assignedPartitions,
        long revokedPartitions,
        long lostPartitions,
        long staleCompletions,
        long duplicateSkipped,
        long pauseCount,
        long pauseNanos,
        int pausedPartitions,
        int workerQueueDepth,
        int activeWorkers,
        Map<String, Long> lagByPartition) {

    public ConsumerMetricsSnapshot {
        lagByPartition = lagByPartition == null ? Map.of() : Map.copyOf(lagByPartition);
    }
}
