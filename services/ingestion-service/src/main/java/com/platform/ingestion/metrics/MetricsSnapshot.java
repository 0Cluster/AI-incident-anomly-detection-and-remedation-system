package com.platform.ingestion.metrics;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Point-in-time request metrics. Counters use {@link java.util.concurrent.atomic.LongAdder}
 * and are not a single atomic multi-counter snapshot; concurrent reads may
 * observe slightly inconsistent totals.
 *
 * <p>Scope: only requests to {@code /events} count as received/admitted/
 * rejected and only those handlers contribute latency. {@code /healthz},
 * unknown paths, and the health response itself are excluded so the health
 * request does not change the metrics it returns.</p>
 */
public record MetricsSnapshot(
        long requestsReceived,
        long requestsAdmitted,
        long requestsRejected,
        long bytesRead,
        int inFlightRequests,
        long rateLimiterDegraded,
        Map<String, Long> rejectionsByReason,
        LatencySnapshot requestLatency) {

    public MetricsSnapshot {
        rejectionsByReason = Collections.unmodifiableMap(new LinkedHashMap<>(rejectionsByReason));
    }
}
