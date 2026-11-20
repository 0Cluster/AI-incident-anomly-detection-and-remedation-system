package com.platform.ingestion.worker;

import com.platform.ingestion.lifecycle.IngestionLifecycle;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.queue.EventQueue;
import com.platform.ingestion.queue.QueueSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Fixed platform-thread worker pool. The worker count is the processing
 * concurrency bound; HTTP request concurrency is virtual and therefore
 * independent.
 *
 * <p>The executor is deliberately a {@link ThreadPoolExecutor} with a
 * {@link SynchronousQueue}, not {@code Executors.newFixedThreadPool}: the
 * latter owns an unbounded task queue. This pool submits exactly
 * {@code workerCount} long-lived worker loops once at start, then accepts no
 * more tasks, so there is no task backlog and no hidden memory growth path.</p>
 *
 * <p>Workers exit only when the lifecycle is no longer RUNNING and the queue is
 * empty. Once shutdown has published STOPPING, no new offers can occur (see
 * IngestionLifecycle), so an empty queue is final.</p>
 */
public final class EventWorkerPool {

    private static final Logger LOG = LoggerFactory.getLogger(EventWorkerPool.class);

    private final EventQueue queue;
    private final EventProcessor processor;
    private final int workerCount;
    private final long pollTimeoutMs;
    private final IngestionLifecycle lifecycle;

    private final AtomicBoolean started = new AtomicBoolean(false);
    private volatile ExecutorService executor;

    public EventWorkerPool(
            EventQueue queue,
            EventProcessor processor,
            int workerCount,
            long pollTimeoutMs,
            IngestionLifecycle lifecycle) {
        if (workerCount <= 0) {
            throw new IllegalArgumentException("workerCount must be > 0");
        }
        if (pollTimeoutMs <= 0) {
            throw new IllegalArgumentException("pollTimeoutMs must be > 0");
        }
        this.queue = queue;
        this.processor = processor;
        this.workerCount = workerCount;
        this.pollTimeoutMs = pollTimeoutMs;
        this.lifecycle = lifecycle;
    }

    public void start() {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("worker pool already started");
        }
        executor = new ThreadPoolExecutor(
                workerCount,
                workerCount,
                0L,
                TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(),
                Thread.ofPlatform().name("ingestion-worker-", 1).daemon(false).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        for (int i = 0; i < workerCount; i++) {
            executor.execute(this::runWorker);
        }
        LOG.info("started worker pool: workers={} pollTimeoutMs={}", workerCount, pollTimeoutMs);
    }

    private void runWorker() {
        final String workerName = Thread.currentThread().getName();
        LOG.debug("worker {} started", workerName);
        while (true) {
            try {
                EventPayload event = queue.poll(pollTimeoutMs, TimeUnit.MILLISECONDS);
                if (event == null) {
                    if (!lifecycle.isRunning() && queue.size() == 0) {
                        LOG.debug("worker {} drained and exiting", workerName);
                        return;
                    }
                    continue;
                }

                try {
                    processor.process(event);
                    queue.recordProcessed();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    queue.recordFailed();
                    LOG.warn("worker interrupted while processing eventId={}", event.eventId());
                    return;
                } catch (Exception ex) {
                    queue.recordFailed();
                    LOG.warn("processing failed eventId={} eventType={} source={} error={}",
                            event.eventId(), event.eventType(), event.source(), ex.toString());
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                LOG.debug("worker {} interrupted while polling; exiting", workerName);
                return;
            } catch (RuntimeException ex) {
                LOG.error("worker {} failed in its loop; exiting", workerName, ex);
                return;
            }
        }
    }

    /**
     * Stops admission must already have happened. Shuts down the executor,
     * waits up to {@code timeout} for workers to finish naturally, then
     * interrupts them. The returned {@code drained} flag is false when the
     * deadline expired; {@code terminated} reports whether the executor
     * eventually terminated after the forced interrupt.
     */
    public DrainResult drain(Duration timeout) {
        if (timeout == null || timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }
        ExecutorService current = executor;
        if (current == null) {
            return new DrainResult(true, true, queue.size(), queue.snapshot());
        }

        current.shutdown();
        boolean terminated;
        try {
            terminated = current.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            terminated = false;
        }
        boolean drained = terminated;

        if (!terminated) {
            LOG.warn("worker drain deadline expired; interrupting {} worker(s); queueSize={}",
                    workerCount, queue.size());
            current.shutdownNow();
            try {
                terminated = current.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                terminated = false;
            }
        }

        int remaining = queue.size();
        QueueSnapshot snapshot = queue.snapshot();
        LOG.info("worker drain complete: drained={} terminated={} remaining={} processed={} failed={}",
                drained, terminated, remaining, snapshot.processedCount(), snapshot.failedCount());
        return new DrainResult(drained, terminated, remaining, snapshot);
    }

    public boolean isTerminated() {
        ExecutorService current = executor;
        return current != null && current.isTerminated();
    }

    public record DrainResult(
            boolean drained,
            boolean terminated,
            int remaining,
            QueueSnapshot snapshot) {
    }
}
