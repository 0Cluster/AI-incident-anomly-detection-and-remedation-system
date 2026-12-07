package com.platform.ingestion.service;

import com.platform.ingestion.lifecycle.IngestionLifecycle;
import com.platform.ingestion.lifecycle.IngestionState;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.queue.BoundedEventQueue;
import com.platform.ingestion.queue.EventQueue;
import com.platform.ingestion.queue.QueueSnapshot;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class EventAdmissionServiceTest {

    @Test
    void acceptsEventWhileRunning() {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        BoundedEventQueue queue = new BoundedEventQueue(2);
        EventAdmissionService admission = new EventAdmissionService(lifecycle, queue);

        assertThat(admission.admit(TestEvents.event("evt-1"))).isEqualTo(AdmissionResult.ACCEPTED);
        assertThat(queue.size()).isEqualTo(1);
        assertThat(queue.snapshot().acceptedCount()).isEqualTo(1);
        assertThat(queue.snapshot().shutdownRejectedCount()).isZero();
    }

    @Test
    void reportsQueueFull() {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        BoundedEventQueue queue = new BoundedEventQueue(1);
        EventAdmissionService admission = new EventAdmissionService(lifecycle, queue);

        assertThat(admission.admit(TestEvents.event("evt-1"))).isEqualTo(AdmissionResult.ACCEPTED);
        assertThat(admission.admit(TestEvents.event("evt-2"))).isEqualTo(AdmissionResult.QUEUE_FULL);

        QueueSnapshot snapshot = queue.snapshot();
        assertThat(snapshot.acceptedCount()).isEqualTo(1);
        assertThat(snapshot.rejectedCount()).isEqualTo(1);
        assertThat(snapshot.offeredCount()).isEqualTo(2);
        assertThat(snapshot.shutdownRejectedCount()).isZero();
    }

    @Test
    void rejectsAfterStoppingWithoutOffering() {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        BoundedEventQueue queue = new BoundedEventQueue(2);
        EventAdmissionService admission = new EventAdmissionService(lifecycle, queue);

        assertThat(lifecycle.beginShutdown()).isTrue();
        assertThat(admission.admit(TestEvents.event("evt-1"))).isEqualTo(AdmissionResult.STOPPING);

        QueueSnapshot snapshot = queue.snapshot();
        assertThat(snapshot.offeredCount()).isZero();
        assertThat(snapshot.acceptedCount()).isZero();
        assertThat(snapshot.shutdownRejectedCount()).isEqualTo(1);
    }

    @Test
    void durableStorePersistsBeforeAcknowledgement() {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        BoundedEventQueue queue = new BoundedEventQueue(2);
        java.util.List<String> persisted = new java.util.ArrayList<>();
        EventAdmissionService admission = new EventAdmissionService(
                lifecycle, queue, event -> persisted.add(event.eventId()));

        assertThat(admission.admit(TestEvents.event("evt-1"))).isEqualTo(AdmissionResult.ACCEPTED);
        assertThat(persisted).containsExactly("evt-1");
        assertThat(queue.size()).isEqualTo(1);
    }

    @Test
    void aDurabilityFailureIsReportedAndNeverAcknowledgedAsAccepted() {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        BoundedEventQueue queue = new BoundedEventQueue(2);
        EventAdmissionService admission = new EventAdmissionService(
                lifecycle, queue, event -> {
                    throw new DurableAdmissionException("event_store_unavailable", null);
                });

        assertThat(admission.admit(TestEvents.event("evt-1")))
                .isEqualTo(AdmissionResult.DURABILITY_UNAVAILABLE);
        // The event was already offered, so a retry with the same id is
        // idempotent rather than a second logical event.
        assertThat(queue.size()).isEqualTo(1);
    }

    @Test
    void aFullQueueDoesNotPersist() {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        BoundedEventQueue queue = new BoundedEventQueue(1);
        java.util.List<String> persisted = new java.util.ArrayList<>();
        EventAdmissionService admission = new EventAdmissionService(
                lifecycle, queue, event -> persisted.add(event.eventId()));

        assertThat(admission.admit(TestEvents.event("evt-1"))).isEqualTo(AdmissionResult.ACCEPTED);
        assertThat(admission.admit(TestEvents.event("evt-2"))).isEqualTo(AdmissionResult.QUEUE_FULL);
        assertThat(persisted).containsExactly("evt-1");
    }

    @Test
    void aStoppingServiceDoesNotPersist() {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        BoundedEventQueue queue = new BoundedEventQueue(2);
        java.util.List<String> persisted = new java.util.ArrayList<>();
        EventAdmissionService admission = new EventAdmissionService(
                lifecycle, queue, event -> persisted.add(event.eventId()));

        assertThat(lifecycle.beginShutdown()).isTrue();
        assertThat(admission.admit(TestEvents.event("evt-1"))).isEqualTo(AdmissionResult.STOPPING);
        assertThat(persisted).isEmpty();
        assertThat(queue.size()).isZero();
    }

    @Test
    void withAdmissionDoesNotInvokeActionWhenStopped() {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        AtomicBoolean invoked = new AtomicBoolean(false);

        lifecycle.beginShutdown();
        Optional<Boolean> result = lifecycle.withAdmission(() -> {
            invoked.set(true);
            return true;
        });

        assertThat(result).isEmpty();
        assertThat(invoked).isFalse();
    }

    @Test
    void shutdownWaitsForInFlightAdmissionAndNoAdmissionEscapesAfterStopping() throws Exception {
        IngestionLifecycle lifecycle = new IngestionLifecycle();
        BlockingOfferQueue queue = new BlockingOfferQueue(10);
        EventAdmissionService admission = new EventAdmissionService(lifecycle, queue);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            Future<AdmissionResult> admissionFuture =
                    executor.submit(() -> admission.admit(TestEvents.event("evt-in-flight")));
            assertThat(queue.awaitOfferEntered(2_000)).isTrue();

            CountDownLatch shutdownTaskStarted = new CountDownLatch(1);
            Future<Boolean> shutdownFuture = executor.submit(() -> {
                shutdownTaskStarted.countDown();
                return lifecycle.beginShutdown();
            });
            assertThat(shutdownTaskStarted.await(2, TimeUnit.SECONDS)).isTrue();

            queue.releaseOffer();

            assertThat(admissionFuture.get(2, TimeUnit.SECONDS)).isEqualTo(AdmissionResult.ACCEPTED);
            assertThat(shutdownFuture.get(2, TimeUnit.SECONDS)).isTrue();
            assertThat(lifecycle.state()).isEqualTo(IngestionState.STOPPING);

            assertThat(admission.admit(TestEvents.event("evt-after-stop")))
                    .isEqualTo(AdmissionResult.STOPPING);
            QueueSnapshot snapshot = queue.snapshot();
            assertThat(snapshot.offeredCount()).isEqualTo(1);
            assertThat(snapshot.acceptedCount()).isEqualTo(1);
            assertThat(snapshot.shutdownRejectedCount()).isEqualTo(1);
            assertThat(snapshot.admissionCountersConsistent()).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Test double: delegates to a real bounded queue but holds the offer until
     * the test releases it, so the shutdown/read-lock ordering can be observed
     * deterministically.
     */
    private static final class BlockingOfferQueue implements EventQueue {

        private final BoundedEventQueue delegate;
        private final CountDownLatch offerEntered = new CountDownLatch(1);
        private final CountDownLatch releaseOffer = new CountDownLatch(1);

        private BlockingOfferQueue(int capacity) {
            this.delegate = new BoundedEventQueue(capacity);
        }

        @Override
        public boolean offer(EventPayload event) {
            offerEntered.countDown();
            try {
                if (!releaseOffer.await(2, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("offer latch was not released");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(ex);
            }
            return delegate.offer(event);
        }

        private boolean awaitOfferEntered(long timeoutMillis) throws InterruptedException {
            return offerEntered.await(timeoutMillis, TimeUnit.MILLISECONDS);
        }

        private void releaseOffer() {
            releaseOffer.countDown();
        }

        @Override
        public EventPayload poll(long timeout, TimeUnit unit) throws InterruptedException {
            return delegate.poll(timeout, unit);
        }

        @Override
        public int size() {
            return delegate.size();
        }

        @Override
        public int capacity() {
            return delegate.capacity();
        }

        @Override
        public void recordProcessed() {
            delegate.recordProcessed();
        }

        @Override
        public void recordFailed() {
            delegate.recordFailed();
        }

        @Override
        public void recordShutdownRejected() {
            delegate.recordShutdownRejected();
        }

        @Override
        public QueueSnapshot snapshot() {
            return delegate.snapshot();
        }
    }
}
