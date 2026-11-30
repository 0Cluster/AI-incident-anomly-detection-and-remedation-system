package com.platform.ingestion.api;

import com.platform.ingestion.consumer.ConsumerMetricsSnapshot;
import com.platform.ingestion.metrics.MetricsSnapshot;
import com.platform.ingestion.persistence.IncidentCircuitBreakerSnapshot;

/**
 * Operational snapshot. Queue and request counters are process-local and reset
 * on restart; they do not report MySQL or Redis health. Durable event rows are
 * queried from MySQL separately. {@code incidentCircuitBreaker} is null when
 * persistence is disabled and otherwise reports the internal incident write
 * breaker state.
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
        long shutdownRejectedCount,
        MetricsSnapshot requestMetrics,
        IncidentCircuitBreakerSnapshot incidentCircuitBreaker,
        ConsumerMetricsSnapshot consumerMetrics) {
}
