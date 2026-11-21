package com.platform.ingestion.metrics;

import java.util.List;

/**
 * Snapshot of the request-latency histogram. Latency units are microseconds.
 *
 * <p>{@code p50Micros}, {@code p95Micros}, and {@code p99Micros} are
 * bucket-resolution estimates, not exact interpolated percentiles. A value of
 * {@code -1} means the estimate falls in the overflow bucket.</p>
 */
public record LatencySnapshot(
        String unit,
        long count,
        double meanMicros,
        long p50Micros,
        long p95Micros,
        long p99Micros,
        long overflowCount,
        List<Bucket> buckets) {

    public LatencySnapshot {
        buckets = List.copyOf(buckets);
    }

    /**
     * One finite histogram bucket. The upper bound is inclusive.
     */
    public record Bucket(long upperBoundMicros, long count) {
    }
}
