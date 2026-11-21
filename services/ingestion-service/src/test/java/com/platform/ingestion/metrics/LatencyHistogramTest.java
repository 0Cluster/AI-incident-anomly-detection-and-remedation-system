package com.platform.ingestion.metrics;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

class LatencyHistogramTest {

    @Test
    void emptyHistogramReportsZeroes() {
        LatencySnapshot snapshot = new LatencyHistogram().snapshot();

        assertThat(snapshot.unit()).isEqualTo("microseconds");
        assertThat(snapshot.count()).isZero();
        assertThat(snapshot.meanMicros()).isZero();
        assertThat(snapshot.p50Micros()).isZero();
        assertThat(snapshot.p95Micros()).isZero();
        assertThat(snapshot.p99Micros()).isZero();
        assertThat(snapshot.overflowCount()).isZero();
        assertThat(snapshot.buckets()).hasSize(LatencyHistogram.BUCKET_UPPER_BOUNDS_MICROS.size());
        assertThat(snapshot.buckets()).allSatisfy(bucket -> assertThat(bucket.count()).isZero());
    }

    @Test
    void upperBoundsAreInclusiveAndMeasuredInMicroseconds() {
        LatencyHistogram histogram = new LatencyHistogram();
        histogram.recordNanos(100_000L);      // 100 us -> <=100
        histogram.recordNanos(100_999L);      // 100 us after floor -> <=100
        histogram.recordNanos(101_000L);      // 101 us -> <=250

        LatencySnapshot snapshot = histogram.snapshot();
        List<LatencySnapshot.Bucket> buckets = snapshot.buckets();

        assertThat(snapshot.count()).isEqualTo(3);
        assertThat(buckets.get(0).upperBoundMicros()).isEqualTo(100);
        assertThat(buckets.get(0).count()).isEqualTo(2);
        assertThat(buckets.get(1).upperBoundMicros()).isEqualTo(250);
        assertThat(buckets.get(1).count()).isEqualTo(1);
        assertThat(snapshot.p50Micros()).isEqualTo(100);
        assertThat(snapshot.p95Micros()).isEqualTo(250);
        assertThat(snapshot.p99Micros()).isEqualTo(250);
    }

    @Test
    void knownQuantilesAreBucketResolutionEstimates() {
        LatencyHistogram histogram = new LatencyHistogram();
        histogram.recordNanos(50_000L);       // <=100
        histogram.recordNanos(200_000L);      // <=250
        histogram.recordNanos(700_000L);      // <=1,000
        histogram.recordNanos(2_000_000L);    // <=2,500

        LatencySnapshot snapshot = histogram.snapshot();

        assertThat(snapshot.count()).isEqualTo(4);
        assertThat(snapshot.meanMicros()).isCloseTo(737.5, within(0.0001));
        assertThat(snapshot.p50Micros()).isEqualTo(250);
        assertThat(snapshot.p95Micros()).isEqualTo(2_500);
        assertThat(snapshot.p99Micros()).isEqualTo(2_500);
    }

    @Test
    void lastFiniteBucketAndOverflowAreDistinct() {
        LatencyHistogram histogram = new LatencyHistogram();
        histogram.recordNanos(10_000_000_000L);  // exactly 10,000,000 us
        histogram.recordNanos(10_000_001_000L);  // overflow

        LatencySnapshot snapshot = histogram.snapshot();

        assertThat(snapshot.count()).isEqualTo(2);
        assertThat(snapshot.overflowCount()).isEqualTo(1);
        assertThat(snapshot.buckets().get(snapshot.buckets().size() - 1).count()).isEqualTo(1);
        assertThat(snapshot.p50Micros()).isEqualTo(10_000_000);
        assertThat(snapshot.p99Micros()).isEqualTo(-1);
    }

    @Test
    void rejectsNegativeElapsedTime() {
        assertThatThrownBy(() -> new LatencyHistogram().recordNanos(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("elapsedNanos");
    }
}
