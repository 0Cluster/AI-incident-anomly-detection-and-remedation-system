package com.platform.ingestion.consumer;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Thread-safe, process-local counters for the consumer. The owner thread and
 * worker threads update them; the health endpoint only reads the resulting
 * snapshot, so it never calls a KafkaConsumer method from a non-owner thread.
 */
public final class ConsumerMetrics {

    private final LongAdder recordsConsumed = new LongAdder();
    private final LongAdder recordsProcessed = new LongAdder();
    private final LongAdder permanentFailures = new LongAdder();
    private final LongAdder processingFailures = new LongAdder();
    private final LongAdder retryPublished = new LongAdder();
    private final LongAdder dlqPublished = new LongAdder();
    private final LongAdder handoffFailures = new LongAdder();
    private final LongAdder interrupted = new LongAdder();
    private final LongAdder dispatched = new LongAdder();
    private final LongAdder noCommit = new LongAdder();
    private final LongAdder commitSuccesses = new LongAdder();
    private final LongAdder commitFailures = new LongAdder();
    private final LongAdder commitLatencyNanos = new LongAdder();
    private final LongAdder pollCount = new LongAdder();
    private final LongAdder pollErrors = new LongAdder();
    private final LongAdder assignedPartitions = new LongAdder();
    private final LongAdder revokedPartitions = new LongAdder();
    private final LongAdder lostPartitions = new LongAdder();
    private final LongAdder staleCompletions = new LongAdder();
    private final LongAdder duplicateSkipped = new LongAdder();
    private final LongAdder pauseCount = new LongAdder();
    private final LongAdder pauseNanos = new LongAdder();

    private final AtomicLong lastPollNanos = new AtomicLong(0L);
    private final AtomicLong lastPollGapNanos = new AtomicLong(0L);
    private final AtomicLong maxPollGapNanos = new AtomicLong(0L);
    private final AtomicInteger pausedPartitions = new AtomicInteger(0);
    private volatile Map<String, Long> lagByPartition = Map.of();

    public void recordPoll(int count) {
        long now = System.nanoTime();
        long previous = lastPollNanos.getAndSet(now);
        if (previous != 0L) {
            long gap = Math.max(0L, now - previous);
            lastPollGapNanos.set(gap);
            maxPollGapNanos.accumulateAndGet(gap, Math::max);
        }
        pollCount.increment();
        recordsConsumed.add(count);
    }

    public void recordPollError() {
        pollErrors.increment();
    }

    public void recordProcessed() {
        recordsProcessed.increment();
    }

    public void recordPermanentFailure() {
        permanentFailures.increment();
    }

    public void recordProcessingFailure() {
        processingFailures.increment();
    }

    public void recordRetryPublished() {
        retryPublished.increment();
    }

    public void recordDlqPublished() {
        dlqPublished.increment();
    }

    public void recordHandoffFailure() {
        handoffFailures.increment();
    }

    public void recordInterrupted() {
        interrupted.increment();
    }

    public void recordDispatched() {
        dispatched.increment();
    }

    public void recordNoCommit() {
        noCommit.increment();
    }

    public void recordCommit(boolean success, long latencyNanos) {
        commitLatencyNanos.add(Math.max(0L, latencyNanos));
        if (success) {
            commitSuccesses.increment();
        } else {
            commitFailures.increment();
        }
    }

    public void recordAssigned(int count) {
        assignedPartitions.add(count);
    }

    public void recordRevoked(int count) {
        revokedPartitions.add(count);
    }

    public void recordLost(int count) {
        lostPartitions.add(count);
    }

    public void recordStaleCompletion() {
        staleCompletions.increment();
    }

    public void recordDuplicateSkipped() {
        duplicateSkipped.increment();
    }

    public void recordPauseStarted() {
        pauseCount.increment();
        pausedPartitions.incrementAndGet();
    }

    public void recordPauseEnded(long durationNanos) {
        pauseNanos.add(Math.max(0L, durationNanos));
        pausedPartitions.updateAndGet(value -> Math.max(0, value - 1));
    }

    public void updateLag(Map<String, Long> lag) {
        lagByPartition = lag == null ? Map.of() : Map.copyOf(lag);
    }

    public ConsumerMetricsSnapshot snapshot(int workerQueueDepth, int activeWorkers) {
        return new ConsumerMetricsSnapshot(
                recordsConsumed.sum(),
                recordsProcessed.sum(),
                permanentFailures.sum(),
                processingFailures.sum(),
                retryPublished.sum(),
                dlqPublished.sum(),
                handoffFailures.sum(),
                interrupted.sum(),
                dispatched.sum(),
                noCommit.sum(),
                commitSuccesses.sum(),
                commitFailures.sum(),
                commitLatencyNanos.sum(),
                pollCount.sum(),
                pollErrors.sum(),
                lastPollGapNanos.get(),
                maxPollGapNanos.get(),
                assignedPartitions.sum(),
                revokedPartitions.sum(),
                lostPartitions.sum(),
                staleCompletions.sum(),
                duplicateSkipped.sum(),
                pauseCount.sum(),
                pauseNanos.sum(),
                pausedPartitions.get(),
                workerQueueDepth,
                activeWorkers,
                lagByPartition);
    }
}
