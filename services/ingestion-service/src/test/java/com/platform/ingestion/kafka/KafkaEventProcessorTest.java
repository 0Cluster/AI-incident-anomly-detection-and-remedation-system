package com.platform.ingestion.kafka;

import com.platform.ingestion.lifecycle.IngestionLifecycle;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.queue.BoundedEventQueue;
import com.platform.ingestion.support.TestEvents;
import com.platform.ingestion.worker.EventWorkerPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaEventProcessorTest {

    private final IngestionLifecycle lifecycle = new IngestionLifecycle();
    private final BoundedEventQueue queue = new BoundedEventQueue(10);
    private EventWorkerPool pool;

    @AfterEach
    void cleanup() {
        if (pool != null) {
            lifecycle.beginShutdown();
            pool.drain(Duration.ofMillis(200));
        }
    }

    @Test
    void workerHandsEventToPublisherAndCountsAcknowledgedSuccess() {
        AtomicReference<EventPayload> published = new AtomicReference<>();
        EventPublisher publisher = event -> {
            published.set(event);
            return CompletableFuture.completedFuture(null);
        };
        KafkaEventProcessor processor = new KafkaEventProcessor(publisher, Duration.ofSeconds(2));
        pool = new EventWorkerPool(queue, processor, 1, 20, lifecycle);
        pool.start();

        EventPayload event = TestEvents.event("evt-worker-ok");
        assertThat(queue.offer(event)).isTrue();
        lifecycle.beginShutdown();
        EventWorkerPool.DrainResult result = pool.drain(Duration.ofSeconds(2));

        assertThat(result.drained()).isTrue();
        assertThat(result.remaining()).isZero();
        assertThat(result.snapshot().processedCount()).isEqualTo(1);
        assertThat(result.snapshot().failedCount()).isZero();
        assertThat(published.get()).isSameAs(event);
    }

    @Test
    void workerCountsFailedAsyncPublishAsFailureNotSuccess() {
        EventPublisher publisher = event -> CompletableFuture.failedFuture(
                new IllegalStateException("broker unavailable"));
        KafkaEventProcessor processor = new KafkaEventProcessor(publisher, Duration.ofSeconds(2));
        pool = new EventWorkerPool(queue, processor, 1, 20, lifecycle);
        pool.start();

        assertThat(queue.offer(TestEvents.event("evt-worker-fail"))).isTrue();
        lifecycle.beginShutdown();
        EventWorkerPool.DrainResult result = pool.drain(Duration.ofSeconds(2));

        assertThat(result.drained()).isTrue();
        assertThat(result.snapshot().processedCount()).isZero();
        assertThat(result.snapshot().failedCount()).isEqualTo(1);
    }

    @Test
    void timedOutPublishThrowsAndIsNotTreatedAsSuccess() {
        CompletableFuture<Void> neverCompletes = new CompletableFuture<>();
        KafkaEventProcessor processor = new KafkaEventProcessor(
                event -> neverCompletes, Duration.ofMillis(10));

        assertThatThrownBy(() -> processor.process(TestEvents.event("evt-timeout")))
                .isInstanceOf(KafkaPublishException.class)
                .hasMessageContaining("timed out");
        assertThat(neverCompletes.isCancelled()).isTrue();
    }
}
