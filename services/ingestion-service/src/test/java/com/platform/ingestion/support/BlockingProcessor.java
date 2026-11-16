package com.platform.ingestion.support;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.worker.EventProcessor;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Blocks the first processing call until release() is invoked. Used to make
 * queue-full tests deterministic without timing-based sleeps.
 */
public final class BlockingProcessor implements EventProcessor {

    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch processedLatch;
    private final AtomicInteger processed = new AtomicInteger();

    public BlockingProcessor(int expectedEvents) {
        this.processedLatch = new CountDownLatch(expectedEvents);
    }

    @Override
    public void process(EventPayload event) throws InterruptedException {
        started.countDown();
        release.await();
        processed.incrementAndGet();
        processedLatch.countDown();
    }

    public boolean awaitStarted(long timeoutMillis) throws InterruptedException {
        return started.await(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    public boolean awaitProcessed(long timeoutMillis) throws InterruptedException {
        return processedLatch.await(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    public void release() {
        release.countDown();
    }

    public int processed() {
        return processed.get();
    }
}
