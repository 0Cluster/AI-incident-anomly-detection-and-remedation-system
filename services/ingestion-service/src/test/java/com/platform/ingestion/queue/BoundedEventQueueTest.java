package com.platform.ingestion.queue;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BoundedEventQueueTest {

    @Test
    void offerTracksAcceptedAndRejectedAdmissions() {
        BoundedEventQueue queue = new BoundedEventQueue(2);

        assertThat(queue.offer(TestEvents.event("evt-1"))).isTrue();
        assertThat(queue.offer(TestEvents.event("evt-2"))).isTrue();
        assertThat(queue.offer(TestEvents.event("evt-3"))).isFalse();

        QueueSnapshot snapshot = queue.snapshot();
        assertThat(snapshot.size()).isEqualTo(2);
        assertThat(snapshot.capacity()).isEqualTo(2);
        assertThat(snapshot.offeredCount()).isEqualTo(3);
        assertThat(snapshot.acceptedCount()).isEqualTo(2);
        assertThat(snapshot.rejectedCount()).isEqualTo(1);
        assertThat(snapshot.admissionCountersConsistent()).isTrue();
    }

    @Test
    void concurrentOffersNeverExceedCapacityOrBreakInvariant() throws Exception {
        int capacity = 100;
        int attempts = 500;
        BoundedEventQueue queue = new BoundedEventQueue(capacity);
        ExecutorService executor = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> futures = new ArrayList<>();

        try {
            for (int i = 0; i < attempts; i++) {
                String id = "evt-" + i;
                futures.add(executor.submit(() -> {
                    start.await();
                    return queue.offer(TestEvents.event(id));
                }));
            }
            start.countDown();

            int accepted = 0;
            for (Future<Boolean> future : futures) {
                if (future.get(4, TimeUnit.SECONDS)) {
                    accepted++;
                }
            }

            QueueSnapshot snapshot = queue.snapshot();
            assertThat(accepted).isLessThanOrEqualTo(capacity);
            assertThat(snapshot.size()).isEqualTo(accepted);
            assertThat(snapshot.offeredCount()).isEqualTo(attempts);
            assertThat(snapshot.acceptedCount()).isEqualTo(accepted);
            assertThat(snapshot.acceptedCount() + snapshot.rejectedCount()).isEqualTo(attempts);
            assertThat(snapshot.admissionCountersConsistent()).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void pollReturnsQueuedEventAndNullWhenEmpty() throws Exception {
        BoundedEventQueue queue = new BoundedEventQueue(2);
        EventPayload event = TestEvents.event("evt-1");
        queue.offer(event);

        assertThat(queue.poll(100, TimeUnit.MILLISECONDS)).isSameAs(event);
        assertThat(queue.poll(10, TimeUnit.MILLISECONDS)).isNull();
    }

    @Test
    void preservesFifoOrderForAcceptedEvents() throws Exception {
        BoundedEventQueue queue = new BoundedEventQueue(3);
        EventPayload first = TestEvents.event("evt-1");
        EventPayload second = TestEvents.event("evt-2");
        EventPayload third = TestEvents.event("evt-3");

        assertThat(queue.offer(first)).isTrue();
        assertThat(queue.offer(second)).isTrue();
        assertThat(queue.offer(third)).isTrue();

        assertThat(queue.poll(100, TimeUnit.MILLISECONDS)).isSameAs(first);
        assertThat(queue.poll(100, TimeUnit.MILLISECONDS)).isSameAs(second);
        assertThat(queue.poll(100, TimeUnit.MILLISECONDS)).isSameAs(third);
    }

    @Test
    void recordsProcessingFailureAndShutdownRejectionCounters() {
        BoundedEventQueue queue = new BoundedEventQueue(2);
        queue.recordProcessed();
        queue.recordFailed();
        queue.recordShutdownRejected();

        QueueSnapshot snapshot = queue.snapshot();
        assertThat(snapshot.processedCount()).isEqualTo(1);
        assertThat(snapshot.failedCount()).isEqualTo(1);
        assertThat(snapshot.shutdownRejectedCount()).isEqualTo(1);
    }

    @Test
    void rejectsNonPositiveCapacity() {
        assertThatThrownBy(() -> new BoundedEventQueue(0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
