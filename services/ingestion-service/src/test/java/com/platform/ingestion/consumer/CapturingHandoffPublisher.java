package com.platform.ingestion.consumer;

import org.apache.kafka.common.KafkaException;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

final class CapturingHandoffPublisher implements HandoffPublisher {

    private final List<HandoffRecord> records = new CopyOnWriteArrayList<>();
    private final AtomicBoolean fail = new AtomicBoolean(false);

    void fail(boolean fail) {
        this.fail.set(fail);
    }

    List<HandoffRecord> records() {
        return List.copyOf(records);
    }

    HandoffRecord last() {
        if (records.isEmpty()) {
            throw new IllegalStateException("no handoff record");
        }
        return records.get(records.size() - 1);
    }

    @Override
    public CompletableFuture<Void> publish(HandoffRecord record) {
        records.add(record);
        if (fail.get()) {
            return CompletableFuture.failedFuture(new KafkaException("simulated handoff failure"));
        }
        return CompletableFuture.completedFuture(null);
    }
}
