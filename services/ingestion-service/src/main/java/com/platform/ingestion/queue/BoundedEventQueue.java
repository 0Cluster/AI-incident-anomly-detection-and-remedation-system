package com.platform.ingestion.queue;

import com.platform.ingestion.model.EventPayload;

import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/**
 * Bounded, process-local queue.
 *
 * <p>Admission uses {@link ArrayBlockingQueue#offer(Object)} and therefore
 * never blocks an HTTP handler. The queue capacity is the memory bound: an
 * unbounded queue would turn overload into an out-of-memory error and hide
 * backpressure from clients.</p>
 *
 * <p>The admission counters are updated while holding {@code metricsLock},
 * and snapshots read them under the same lock. This guarantees the documented
 * invariant {@code offered = accepted + rejected} even under concurrent
 * admission. processed/failed/shutdownRejected use long adders because they
 * are monotonic counters with no cross-counter invariant.</p>
 */
public final class BoundedEventQueue implements EventQueue {

    private final ArrayBlockingQueue<EventPayload> queue;
    private final int capacity;
    private final Object metricsLock = new Object();

    private long offeredCount;
    private long acceptedCount;
    private long rejectedCount;

    private final LongAdder processedCount = new LongAdder();
    private final LongAdder failedCount = new LongAdder();
    private final LongAdder shutdownRejectedCount = new LongAdder();

    public BoundedEventQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        this.capacity = capacity;
        this.queue = new ArrayBlockingQueue<>(capacity);
    }

    @Override
    public boolean offer(EventPayload event) {
        Objects.requireNonNull(event, "event must not be null");
        synchronized (metricsLock) {
            offeredCount++;
            boolean accepted = queue.offer(event);
            if (accepted) {
                acceptedCount++;
            } else {
                rejectedCount++;
            }
            return accepted;
        }
    }

    @Override
    public EventPayload poll(long timeout, TimeUnit unit) throws InterruptedException {
        return queue.poll(timeout, unit);
    }

    @Override
    public int size() {
        return queue.size();
    }

    @Override
    public int capacity() {
        return capacity;
    }

    @Override
    public void recordProcessed() {
        processedCount.increment();
    }

    @Override
    public void recordFailed() {
        failedCount.increment();
    }

    @Override
    public void recordShutdownRejected() {
        shutdownRejectedCount.increment();
    }

    @Override
    public QueueSnapshot snapshot() {
        synchronized (metricsLock) {
            return new QueueSnapshot(
                    queue.size(),
                    capacity,
                    offeredCount,
                    acceptedCount,
                    rejectedCount,
                    processedCount.sum(),
                    failedCount.sum(),
                    shutdownRejectedCount.sum());
        }
    }
}
