package com.platform.ingestion.consumer;

import com.platform.ingestion.config.KafkaConfig;
import com.platform.ingestion.config.KafkaConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Single-owner Kafka consumer loop with bounded worker dispatch, per-partition
 * serial lanes, explicit next-offset commits, and cooperative rebalance
 * handling.
 *
 * <p>Threading contract: only the owner thread calls any
 * {@link ConsumerClient} method. Workers only process a record and put an
 * immutable {@link Completion} on the bounded completion queue. The owner
 * pauses/resumes partitions, seeks, commits, and closes the consumer.</p>
 *
 * <p>At-least-once semantics: a database success followed by a failed commit
 * can replay the record. The database primary key makes the replay harmless.
 * A retry/DLQ publish followed by a failed commit can duplicate the handoff;
 * the stable {@code x-handoff-id} lets downstream consumers deduplicate.</p>
 */
public final class KafkaConsumerLoop implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaConsumerLoop.class);

    private final ConsumerClient consumer;
    private final ConsumerRecordProcessor processor;
    private final WorkerDispatcher dispatcher;
    private final KafkaConsumerConfig config;
    private final ConsumerMetrics metrics;
    private final Duration commitTimeout;
    private final Duration rebalanceDrainTimeout;
    private final Duration shutdownTimeout;
    private final Duration closeTimeout;
    private final BlockingQueue<Completion> completions;
    private final Map<TopicPartition, PartitionState> states = new LinkedHashMap<>();
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private volatile Thread ownerThread;
    private long epochSequence;

    public KafkaConsumerLoop(
            ConsumerClient consumer,
            ConsumerRecordProcessor processor,
            WorkerDispatcher dispatcher,
            KafkaConfig kafkaConfig,
            KafkaConsumerConfig consumerConfig,
            ConsumerMetrics metrics) {
        this(
                consumer,
                processor,
                dispatcher,
                consumerConfig,
                metrics,
                Duration.ofMillis(consumerConfig.commitTimeoutMs()),
                Duration.ofMillis(consumerConfig.rebalanceDrainTimeoutMs()),
                Duration.ofMillis(consumerConfig.shutdownTimeoutMs()),
                Duration.ofMillis(kafkaConfig.closeTimeoutMs()));
    }

    KafkaConsumerLoop(
            ConsumerClient consumer,
            ConsumerRecordProcessor processor,
            WorkerDispatcher dispatcher,
            KafkaConsumerConfig config,
            ConsumerMetrics metrics,
            Duration commitTimeout,
            Duration rebalanceDrainTimeout,
            Duration shutdownTimeout,
            Duration closeTimeout) {
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
        this.processor = Objects.requireNonNull(processor, "processor must not be null");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.metrics = Objects.requireNonNull(metrics, "metrics must not be null");
        this.commitTimeout = requirePositive(commitTimeout, "commitTimeout");
        this.rebalanceDrainTimeout = requirePositive(
                rebalanceDrainTimeout, "rebalanceDrainTimeout");
        this.shutdownTimeout = requirePositive(shutdownTimeout, "shutdownTimeout");
        this.closeTimeout = requirePositive(closeTimeout, "closeTimeout");
        this.completions = new LinkedBlockingQueue<>(
                Math.max(16, config.workerCount() * 4 + config.dispatchQueueCapacity()));
    }

    public void start() {
        if (closed.get()) {
            throw new IllegalStateException("consumer loop is closed");
        }
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("consumer loop already started");
        }
        ownerThread = Thread.ofPlatform()
                .name("ingestion-consumer-owner")
                .daemon(false)
                .start(this::runOwnerLoop);
    }

    private void runOwnerLoop() {
        try {
            consumer.subscribe(List.of(config.rawTopic()), new RebalanceListener());
            while (!shutdownRequested.get()) {
                try {
                    pollAndDispatch();
                    drainCompletions();
                    updatePauses();
                    commitSafeOffsets();
                    updateLag();
                } catch (WakeupException ex) {
                    if (shutdownRequested.get()) {
                        break;
                    }
                    LOG.warn("Unexpected consumer wakeup; continuing");
                } catch (RetriableException ex) {
                    metrics.recordPollError();
                    LOG.warn("Retriable Kafka consumer failure: {}", ex.toString());
                } catch (RuntimeException ex) {
                    metrics.recordPollError();
                    LOG.error(
                            "Consumer owner loop failed; stopping without committing unsafe offsets",
                            ex);
                    break;
                }
            }
        } finally {
            shutdownLoop();
        }
    }

    void pollAndDispatch() {
        ConsumerRecords<byte[], byte[]> records = consumer.poll(
                Duration.ofMillis(config.pollTimeoutMs()));
        metrics.recordPoll(records.count());
        for (TopicPartition partition : records.partitions()) {
            PartitionState state = states.get(partition);
            if (state == null) {
                metrics.recordDuplicateSkipped();
                continue;
            }
            for (ConsumerRecord<byte[], byte[]> record : records.records(partition)) {
                if (state.frontier.isInitialized()
                        && record.offset() < state.frontier.nextOffset()) {
                    metrics.recordDuplicateSkipped();
                    continue;
                }
                if (state.pending.size() >= config.pendingPerPartitionCapacity()) {
                    LOG.warn(
                            "Consumer pending queue full; seeking back topic={} partition={} "
                                    + "offset={}",
                            partition.topic(),
                            partition.partition(),
                            record.offset());
                    try {
                        consumer.seek(partition, record.offset());
                    } catch (RuntimeException ex) {
                        LOG.warn("Seek after pending-full failed: {}", ex.toString());
                    }
                    pause(state);
                    break;
                }
                state.pending.add(record);
            }
        }
        dispatchAvailable();
    }

    void drainCompletions() {
        Completion completion;
        while ((completion = completions.poll()) != null) {
            handleCompletion(completion);
        }
        dispatchAvailable();
    }

    void commitSafeOffsets() {
        commit(safeOffsetsFor(states.keySet(), false));
    }

    void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        long epoch = ++epochSequence;
        for (TopicPartition partition : partitions) {
            OffsetAndMetadata committed = null;
            try {
                committed = consumer.committed(partition, commitTimeout);
            } catch (RuntimeException ex) {
                LOG.warn(
                        "Could not read committed offset for {}: {}",
                        partition,
                        ex.toString());
            }
            PartitionState state = new PartitionState(partition, epoch);
            if (committed != null && committed.offset() >= 0L) {
                state.committedOffset = committed.offset();
                state.frontier.initialize(committed.offset());
            }
            PartitionState previous = states.put(partition, state);
            if (previous != null) {
                releasePause(previous);
            }
            // A cooperative reassignment can retain a previous pause flag
            // inside KafkaConsumer. Explicitly clear it for the new epoch.
            try {
                consumer.resume(List.of(partition));
            } catch (RuntimeException ex) {
                LOG.warn("Could not clear pause on assignment for {}: {}",
                        partition, ex.toString());
            }
        }
        metrics.recordAssigned(partitions.size());
        LOG.info(
                "Consumer partitions assigned: {} (epoch={})",
                partitions,
                epoch);
    }

    void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        metrics.recordRevoked(partitions.size());
        Set<TopicPartition> revoked = new HashSet<>(partitions);
        for (TopicPartition partition : revoked) {
            PartitionState state = states.get(partition);
            if (state != null) {
                state.revoking = true;
                pause(state);
            }
        }
        drainUntilNoInFlight(revoked, rebalanceDrainTimeout);
        commit(safeOffsetsFor(revoked, true));
        for (TopicPartition partition : revoked) {
            PartitionState removed = states.remove(partition);
            if (removed != null) {
                releasePause(removed);
            }
        }
        LOG.info("Consumer partitions revoked: {}", partitions);
    }

    void onPartitionsLost(Collection<TopicPartition> partitions) {
        metrics.recordLost(partitions.size());
        for (TopicPartition partition : partitions) {
            PartitionState removed = states.remove(partition);
            if (removed != null) {
                releasePause(removed);
            }
        }
        LOG.warn("Consumer partitions lost; no offsets committed for {}", partitions);
    }

    public ConsumerMetricsSnapshot snapshot() {
        return metrics.snapshot(dispatcher.queuedTaskCount(), dispatcher.activeWorkerCount());
    }

    int inFlightCount() {
        int count = 0;
        for (PartitionState state : states.values()) {
            if (state.inFlightOffset != null) {
                count++;
            }
        }
        return count;
    }

    private void dispatchAvailable() {
        for (PartitionState state : states.values()) {
            if (state.blocked
                    || state.revoking
                    || state.inFlightOffset != null
                    || state.pending.isEmpty()) {
                continue;
            }
            ConsumerRecord<byte[], byte[]> record = state.pending.peek();
            if (!state.frontier.isInitialized()) {
                state.frontier.initialize(record.offset());
            } else if (record.offset() > state.frontier.nextOffset()) {
                state.frontier.advanceTo(record.offset());
            }
            if (record.offset() < state.frontier.nextOffset()) {
                state.pending.poll();
                metrics.recordDuplicateSkipped();
                continue;
            }
            if (!dispatcher.submit(() -> processRecord(state, record))) {
                pause(state);
                break;
            }
            state.pending.poll();
            state.inFlightOffset = record.offset();
            metrics.recordDispatched();
        }
    }

    private void processRecord(
            PartitionState state, ConsumerRecord<byte[], byte[]> record) {
        ConsumerOutcome outcome;
        try {
            outcome = processor.process(record);
        } catch (Exception ex) {
            LOG.error(
                    "Consumer worker failed unexpectedly topic={} partition={} offset={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    ex);
            outcome = ConsumerOutcome.handoffFailed(FailureReason.describe(ex));
        }
        try {
            completions.put(new Completion(
                    state.partition, record.offset(), state.epoch, outcome));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private void handleCompletion(Completion completion) {
        PartitionState state = states.get(completion.partition());
        if (state == null || state.epoch != completion.epoch()) {
            metrics.recordStaleCompletion();
            return;
        }
        state.inFlightOffset = null;
        if (completion.outcome().commitSource()) {
            state.frontier.complete(completion.offset());
            state.hasCompleted = true;
        } else {
            state.blocked = true;
            pause(state);
            metrics.recordNoCommit();
            LOG.warn(
                    "Consumer outcome requires no commit topic={} partition={} offset={} "
                            + "type={} detail={}",
                    completion.partition().topic(),
                    completion.partition().partition(),
                    completion.offset(),
                    completion.outcome().type(),
                    completion.outcome().detail());
        }
    }

    void updatePauses() {
        int pending = 0;
        for (PartitionState state : states.values()) {
            pending += state.pending.size();
        }
        int load = pending + dispatcher.queuedTaskCount();
        boolean high = load >= config.dispatchQueueCapacity();
        boolean low = load <= Math.max(1, config.dispatchQueueCapacity() / 2);
        for (PartitionState state : states.values()) {
            if (state.blocked || state.revoking) {
                pause(state);
            } else if (high) {
                pause(state);
            } else if (low) {
                resume(state);
            }
        }
    }

    private void pause(PartitionState state) {
        if (state.paused) {
            return;
        }
        try {
            consumer.pause(List.of(state.partition));
            state.paused = true;
            state.pausedAtNanos = System.nanoTime();
            metrics.recordPauseStarted();
        } catch (RuntimeException ex) {
            LOG.warn("Could not pause {}: {}", state.partition, ex.toString());
        }
    }

    private void resume(PartitionState state) {
        if (!state.paused || state.blocked || state.revoking) {
            return;
        }
        try {
            consumer.resume(List.of(state.partition));
            state.paused = false;
            metrics.recordPauseEnded(System.nanoTime() - state.pausedAtNanos);
        } catch (RuntimeException ex) {
            LOG.warn("Could not resume {}: {}", state.partition, ex.toString());
        }
    }

    private void releasePause(PartitionState state) {
        if (!state.paused) {
            return;
        }
        state.paused = false;
        metrics.recordPauseEnded(System.nanoTime() - state.pausedAtNanos);
    }

    private Map<TopicPartition, OffsetAndMetadata> safeOffsetsFor(
            Collection<TopicPartition> partitions, boolean includeRevoking) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (TopicPartition partition : partitions) {
            PartitionState state = states.get(partition);
            if (state == null || !state.hasCompleted) {
                continue;
            }
            if (!includeRevoking && state.revoking) {
                continue;
            }
            long next = state.frontier.nextOffset();
            if (next >= 0L && next > state.committedOffset) {
                offsets.put(partition, new OffsetAndMetadata(next));
            }
        }
        return offsets;
    }

    private void commit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        if (offsets.isEmpty()) {
            return;
        }
        long started = System.nanoTime();
        try {
            consumer.commitSync(Map.copyOf(offsets), commitTimeout);
            metrics.recordCommit(true, System.nanoTime() - started);
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
                PartitionState state = states.get(entry.getKey());
                if (state != null) {
                    state.committedOffset = entry.getValue().offset();
                }
            }
        } catch (RuntimeException ex) {
            metrics.recordCommit(false, System.nanoTime() - started);
            LOG.warn(
                    "Offset commit failed; uncommitted records will replay: {}",
                    ex.toString());
        }
    }

    private void drainUntilNoInFlight(
            Collection<TopicPartition> partitions, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (hasInFlight(partitions)) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                LOG.warn(
                        "Consumer drain deadline reached with in-flight records: {}",
                        partitions);
                break;
            }
            try {
                Completion completion = completions.poll(remaining, TimeUnit.NANOSECONDS);
                if (completion != null) {
                    handleCompletion(completion);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        dispatchAvailable();
    }

    private boolean hasInFlight(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            PartitionState state = states.get(partition);
            if (state != null && state.inFlightOffset != null) {
                return true;
            }
        }
        return false;
    }

    private void updateLag() {
        Map<String, Long> lag = new HashMap<>();
        for (TopicPartition partition : states.keySet()) {
            try {
                consumer.currentLag(partition).ifPresent(
                        value -> lag.put(partition.toString(), value));
            } catch (RuntimeException ex) {
                LOG.debug("Could not read lag for {}: {}", partition, ex.toString());
            }
        }
        metrics.updateLag(lag);
    }

    private void shutdownLoop() {
        shutdownRequested.set(true);
        long deadline = System.nanoTime() + shutdownTimeout.toNanos();
        Set<TopicPartition> owned = new HashSet<>(states.keySet());
        for (PartitionState state : states.values()) {
            state.revoking = true;
            pause(state);
        }
        drainUntilNoInFlight(owned, shutdownTimeout);
        commit(safeOffsetsFor(owned, true));
        for (PartitionState state : states.values()) {
            releasePause(state);
        }
        states.clear();
        long remaining = deadline - System.nanoTime();
        dispatcher.close(remaining > 0L ? Duration.ofNanos(remaining) : Duration.ofMillis(1));
        try {
            consumer.close(closeTimeout);
        } catch (RuntimeException ex) {
            LOG.warn("Consumer close failed: {}", ex.toString());
        }
        LOG.info("Consumer loop stopped");
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        shutdownRequested.set(true);
        Thread owner = ownerThread;
        if (owner == null) {
            try {
                dispatcher.close(shutdownTimeout);
            } finally {
                try {
                    consumer.close(closeTimeout);
                } catch (RuntimeException ex) {
                    LOG.warn("Consumer close failed: {}", ex.toString());
                }
            }
            return;
        }
        try {
            consumer.wakeup();
        } catch (RuntimeException ex) {
            LOG.debug("Consumer wakeup failed: {}", ex.toString());
        }
        if (owner != Thread.currentThread()) {
            Duration joinTimeout = shutdownTimeout
                    .plus(rebalanceDrainTimeout)
                    .plus(commitTimeout)
                    .plus(commitTimeout)
                    .plus(closeTimeout)
                    .plusSeconds(1);
            try {
                owner.join(joinTimeout.toMillis());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            if (owner.isAlive()) {
                LOG.error(
                        "Consumer owner did not stop within {} ms",
                        joinTimeout.toMillis());
            }
        }
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isNegative() || value.isZero()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private final class RebalanceListener implements ConsumerRebalanceListener {

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            KafkaConsumerLoop.this.onPartitionsAssigned(partitions);
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            KafkaConsumerLoop.this.onPartitionsRevoked(partitions);
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            KafkaConsumerLoop.this.onPartitionsLost(partitions);
        }
    }

    private record Completion(
            TopicPartition partition, long offset, long epoch, ConsumerOutcome outcome) {
    }

    private static final class PartitionState {
        private final TopicPartition partition;
        private final long epoch;
        private final PartitionOffsetFrontier frontier = new PartitionOffsetFrontier();
        private final ArrayDeque<ConsumerRecord<byte[], byte[]>> pending = new ArrayDeque<>();

        private Long inFlightOffset;
        private long committedOffset = -1L;
        private boolean hasCompleted;
        private boolean blocked;
        private boolean revoking;
        private boolean paused;
        private long pausedAtNanos;

        private PartitionState(TopicPartition partition, long epoch) {
            this.partition = partition;
            this.epoch = epoch;
        }
    }
}
