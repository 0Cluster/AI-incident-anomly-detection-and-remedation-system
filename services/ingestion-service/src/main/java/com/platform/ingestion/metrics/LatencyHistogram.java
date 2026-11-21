package com.platform.ingestion.metrics;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;

/**
 * Fixed-bucket request-latency histogram.
 *
 * <p>Elapsed time is supplied by the caller as nanoseconds, normally from
 * {@link System#nanoTime()}. It is converted to whole microseconds by floor
 * division. Bucket upper bounds are inclusive: an observation of exactly
 * 100 microseconds belongs to the {@code <=100} bucket; 101 microseconds
 * belongs to {@code <=250}.</p>
 *
 * <p>Quantiles are estimates at bucket resolution. The reported value is the
 * upper bound of the bucket that contains the requested rank, not an exact
 * interpolation. A quantile that falls in the overflow bucket is reported as
 * {@code -1}; {@link LatencySnapshot#overflowCount()} preserves the count.</p>
 *
 * <p>The counters use {@link LongAdder}, so concurrent {@link #snapshot()}
 * sums are not a single atomic snapshot. Counts can lag or be internally
 * inconsistent while requests are completing. This is intentional for cheap
 * concurrent statistics; it is not an accounting ledger.</p>
 */
public final class LatencyHistogram {

    /**
     * Inclusive upper bounds in microseconds. The last finite bucket is
     * 10 seconds; slower observations go to the overflow bucket.
     */
    public static final List<Long> BUCKET_UPPER_BOUNDS_MICROS = List.of(
            100L,
            250L,
            500L,
            1_000L,
            2_500L,
            5_000L,
            10_000L,
            25_000L,
            50_000L,
            100_000L,
            250_000L,
            500_000L,
            1_000_000L,
            2_500_000L,
            5_000_000L,
            10_000_000L);

    private final LongAdder[] buckets;
    private final LongAdder count = new LongAdder();
    private final LongAdder totalNanos = new LongAdder();
    private final LongAdder overflowCount = new LongAdder();

    public LatencyHistogram() {
        this.buckets = new LongAdder[BUCKET_UPPER_BOUNDS_MICROS.size()];
        for (int i = 0; i < buckets.length; i++) {
            buckets[i] = new LongAdder();
        }
    }

    /**
     * Records one completed request. The caller must invoke this exactly once
     * per request, at the documented completion boundary.
     */
    public void recordNanos(long elapsedNanos) {
        if (elapsedNanos < 0) {
            throw new IllegalArgumentException("elapsedNanos must be >= 0");
        }
        long micros = elapsedNanos / 1_000L;
        count.increment();
        totalNanos.add(elapsedNanos);

        for (int i = 0; i < buckets.length; i++) {
            if (micros <= BUCKET_UPPER_BOUNDS_MICROS.get(i)) {
                buckets[i].increment();
                return;
            }
        }
        overflowCount.increment();
    }

    public LatencySnapshot snapshot() {
        long totalCount = count.sum();
        long observedNanos = totalNanos.sum();
        long overflow = overflowCount.sum();
        long[] bucketCounts = new long[buckets.length];
        List<LatencySnapshot.Bucket> bucketSnapshots = new ArrayList<>(buckets.length);

        for (int i = 0; i < buckets.length; i++) {
            bucketCounts[i] = buckets[i].sum();
            bucketSnapshots.add(new LatencySnapshot.Bucket(
                    BUCKET_UPPER_BOUNDS_MICROS.get(i), bucketCounts[i]));
        }

        double meanMicros = totalCount == 0
                ? 0.0
                : (double) observedNanos / totalCount / 1_000.0;

        return new LatencySnapshot(
                "microseconds",
                totalCount,
                meanMicros,
                quantileMicros(bucketCounts, totalCount, 0.50),
                quantileMicros(bucketCounts, totalCount, 0.95),
                quantileMicros(bucketCounts, totalCount, 0.99),
                overflow,
                bucketSnapshots);
    }

    private static long quantileMicros(long[] bucketCounts, long totalCount, double percentile) {
        if (totalCount <= 0) {
            return 0;
        }
        long rank = (long) Math.ceil(percentile * totalCount);
        long cumulative = 0;
        for (int i = 0; i < bucketCounts.length; i++) {
            cumulative += bucketCounts[i];
            if (cumulative >= rank) {
                return BUCKET_UPPER_BOUNDS_MICROS.get(i);
            }
        }
        // The rank is in the overflow bucket, or a concurrent snapshot is
        // internally inconsistent. Do not invent a finite upper bound.
        return -1;
    }
}
