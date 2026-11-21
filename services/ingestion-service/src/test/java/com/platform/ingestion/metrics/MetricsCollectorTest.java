package com.platform.ingestion.metrics;

import com.platform.ingestion.metrics.MetricsCollector.RejectionReason;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetricsCollectorTest {

    @Test
    void countsReceivedAdmittedRejectedBytesAndLatencySeparately() {
        MetricsCollector metrics = new MetricsCollector();

        metrics.requestStarted();
        metrics.addBytesRead(10);
        metrics.eventAdmitted();
        metrics.requestCompleted(1_000_000L);

        metrics.requestStarted();
        metrics.addBytesRead(20);
        metrics.eventRejected(RejectionReason.QUEUE_FULL);
        metrics.requestCompleted(2_000_000L);

        MetricsSnapshot snapshot = metrics.snapshot();

        assertThat(snapshot.requestsReceived()).isEqualTo(2);
        assertThat(snapshot.requestsAdmitted()).isEqualTo(1);
        assertThat(snapshot.requestsRejected()).isEqualTo(1);
        assertThat(snapshot.bytesRead()).isEqualTo(30);
        assertThat(snapshot.inFlightRequests()).isZero();
        assertThat(snapshot.rejectionsByReason().get("queue_full")).isEqualTo(1);
        assertThat(snapshot.requestLatency().count()).isEqualTo(2);
        assertThat(snapshot.requestLatency().p50Micros()).isEqualTo(1_000);
        assertThat(snapshot.requestLatency().p95Micros()).isEqualTo(2_500);
    }

    @Test
    void everyRejectionReasonHasANamedCounter() {
        MetricsCollector metrics = new MetricsCollector();

        for (RejectionReason reason : RejectionReason.values()) {
            metrics.requestStarted();
            metrics.eventRejected(reason);
            metrics.requestCompleted(1_000L);
        }

        MetricsSnapshot snapshot = metrics.snapshot();

        assertThat(snapshot.requestsReceived()).isEqualTo(RejectionReason.values().length);
        assertThat(snapshot.requestsAdmitted()).isZero();
        assertThat(snapshot.requestsRejected()).isEqualTo(RejectionReason.values().length);
        assertThat(snapshot.rejectionsByReason())
                .hasSize(RejectionReason.values().length)
                .allSatisfy((name, count) -> assertThat(count).isEqualTo(1));
        assertThat(snapshot.inFlightRequests()).isZero();
    }

    @Test
    void inFlightIsReleasedEvenWhenLatencyRecordingRejectsTheValue() {
        MetricsCollector metrics = new MetricsCollector();
        metrics.requestStarted();

        assertThatThrownBy(() -> metrics.requestCompleted(-1))
                .isInstanceOf(IllegalArgumentException.class);

        assertThat(metrics.snapshot().inFlightRequests()).isZero();
        assertThat(metrics.snapshot().requestLatency().count()).isZero();
    }

    @Test
    void rejectsNegativeByteCounts() {
        assertThatThrownBy(() -> new MetricsCollector().addBytesRead(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bytes");
    }

    @Test
    void concurrentStartsAndCompletionsBalanceTheGauge() throws Exception {
        int requests = 200;
        MetricsCollector metrics = new MetricsCollector();
        ExecutorService executor = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);

        try {
            for (int i = 0; i < requests; i++) {
                executor.submit(() -> {
                    start.await();
                    metrics.requestStarted();
                    metrics.eventAdmitted();
                    metrics.requestCompleted(1_000L);
                    return null;
                });
            }
            start.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            executor.shutdownNow();
        }

        MetricsSnapshot snapshot = metrics.snapshot();
        assertThat(snapshot.requestsReceived()).isEqualTo(requests);
        assertThat(snapshot.requestsAdmitted()).isEqualTo(requests);
        assertThat(snapshot.requestsRejected()).isZero();
        assertThat(snapshot.inFlightRequests()).isZero();
        assertThat(snapshot.requestLatency().count()).isEqualTo(requests);
    }
}
