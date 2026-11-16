package com.platform.ingestion.support;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.worker.EventProcessor;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Sleeps long enough that a forced drain deadline is guaranteed to expire. It
 * intentionally lets InterruptedException propagate so the worker records the
 * in-flight event as failed and exits.
 */
public final class SlowProcessor implements EventProcessor {

    private final CountDownLatch started = new CountDownLatch(1);

    @Override
    public void process(EventPayload event) throws InterruptedException {
        started.countDown();
        Thread.sleep(5_000);
    }

    public boolean awaitStarted(long timeoutMillis) throws InterruptedException {
        return started.await(timeoutMillis, TimeUnit.MILLISECONDS);
    }
}
