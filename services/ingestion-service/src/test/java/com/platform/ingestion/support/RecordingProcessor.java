package com.platform.ingestion.support;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.worker.EventProcessor;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public final class RecordingProcessor implements EventProcessor {

    private final List<String> processedIds = new CopyOnWriteArrayList<>();
    private final CountDownLatch processedLatch;

    public RecordingProcessor(int expectedEvents) {
        this.processedLatch = new CountDownLatch(expectedEvents);
    }

    @Override
    public void process(EventPayload event) {
        processedIds.add(event.eventId());
        processedLatch.countDown();
    }

    public boolean awaitProcessed(long timeoutMillis) throws InterruptedException {
        return processedLatch.await(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    public List<String> processedIds() {
        return List.copyOf(processedIds);
    }

    public int count() {
        return processedIds.size();
    }
}
