package com.platform.ingestion.worker;

import com.platform.ingestion.lifecycle.IngestionLifecycle;
import com.platform.ingestion.queue.BoundedEventQueue;
import com.platform.ingestion.queue.QueueSnapshot;
import com.platform.ingestion.support.RecordingProcessor;
import com.platform.ingestion.support.SlowProcessor;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class EventWorkerPoolTest {

    private final IngestionLifecycle lifecycle = new IngestionLifecycle();
    private final BoundedEventQueue queue = new BoundedEventQueue(20);
    private EventWorkerPool pool;

    @AfterEach
    void cleanup() {
        if (pool != null) {
            lifecycle.beginShutdown();
            pool.drain(Duration.ofMillis(200));
        }
    }

    @Test
    void processesEventsThenDrainsCleanly() throws Exception {
        RecordingProcessor processor = new RecordingProcessor(5);
        pool = new EventWorkerPool(queue, processor, 1, 20, lifecycle);
        pool.start();

        for (int i = 0; i < 5; i++) {
            assertThat(queue.offer(TestEvents.event("evt-" + i))).isTrue();
        }
        assertThat(processor.awaitProcessed(2_000)).isTrue();

        lifecycle.beginShutdown();
        EventWorkerPool.DrainResult result = pool.drain(Duration.ofSeconds(2));

        assertThat(result.drained()).isTrue();
        assertThat(result.terminated()).isTrue();
        assertThat(result.remaining()).isZero();
        assertThat(result.snapshot().processedCount()).isEqualTo(5);
        assertThat(result.snapshot().failedCount()).isZero();
        assertThat(pool.isTerminated()).isTrue();
    }

    @Test
    void processorFailureIsCountedAndWorkerKeepsConsuming() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch processed = new CountDownLatch(1);
        EventProcessor processor = event -> {
            if (calls.getAndIncrement() == 0) {
                throw new IllegalStateException("simulated processing failure");
            }
            processed.countDown();
        };
        pool = new EventWorkerPool(queue, processor, 1, 20, lifecycle);
        pool.start();

        queue.offer(TestEvents.event("evt-fail"));
        queue.offer(TestEvents.event("evt-ok"));
        assertThat(processed.await(2, TimeUnit.SECONDS)).isTrue();

        QueueSnapshot snapshot = queue.snapshot();
        assertThat(snapshot.failedCount()).isEqualTo(1);

        lifecycle.beginShutdown();
        EventWorkerPool.DrainResult result = pool.drain(Duration.ofSeconds(2));
        assertThat(result.drained()).isTrue();
        assertThat(result.snapshot().failedCount()).isEqualTo(1);
        assertThat(result.snapshot().processedCount()).isEqualTo(1);
    }

    @Test
    void deadlineInterruptsWorkersAndReportsRemainingEvents() throws Exception {
        SlowProcessor processor = new SlowProcessor();
        pool = new EventWorkerPool(queue, processor, 1, 20, lifecycle);
        pool.start();

        queue.offer(TestEvents.event("evt-in-flight"));
        assertThat(processor.awaitStarted(2_000)).isTrue();
        for (int i = 0; i < 4; i++) {
            queue.offer(TestEvents.event("evt-queued-" + i));
        }

        lifecycle.beginShutdown();
        EventWorkerPool.DrainResult result = pool.drain(Duration.ofMillis(100));

        assertThat(result.drained()).isFalse();
        assertThat(result.terminated()).isTrue();
        assertThat(result.remaining()).isGreaterThanOrEqualTo(1);
        assertThat(result.snapshot().failedCount()).isGreaterThanOrEqualTo(1);
        assertThat(pool.isTerminated()).isTrue();
    }
}
