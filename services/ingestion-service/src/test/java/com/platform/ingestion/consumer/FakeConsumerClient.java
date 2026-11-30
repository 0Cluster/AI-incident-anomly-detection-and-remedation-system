package com.platform.ingestion.consumer;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

final class FakeConsumerClient implements ConsumerClient {

    private final Deque<ConsumerRecords<byte[], byte[]>> polls = new ArrayDeque<>();
    private final List<Map<TopicPartition, OffsetAndMetadata>> commits =
            new CopyOnWriteArrayList<>();
    private final Map<TopicPartition, OffsetAndMetadata> committed = new HashMap<>();
    private final Set<TopicPartition> paused = new HashSet<>();
    private final Set<TopicPartition> resumed = new HashSet<>();
    private final List<Seek> seeks = new ArrayList<>();
    private final Map<TopicPartition, Long> lag = new HashMap<>();
    private final CountDownLatch pollStarted = new CountDownLatch(1);
    private final CountDownLatch releasePoll = new CountDownLatch(1);

    private ConsumerRebalanceListener listener;
    private ConsumerRecords<byte[], byte[]> next = ConsumerRecords.empty();
    private int commitFailures;
    private boolean closed;
    private boolean blockingPoll;

    void enqueue(ConsumerRecords<byte[], byte[]> records) {
        polls.add(records);
    }

    void next(ConsumerRecords<byte[], byte[]> records) {
        next = records;
    }

    void commitFailures(int count) {
        commitFailures = count;
    }

    void blockPoll() {
        blockingPoll = true;
    }

    boolean awaitPollStarted(Duration timeout) throws InterruptedException {
        return pollStarted.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    List<Map<TopicPartition, OffsetAndMetadata>> commits() {
        return List.copyOf(commits);
    }

    Map<TopicPartition, OffsetAndMetadata> lastCommit() {
        return commits.isEmpty() ? Map.of() : commits.get(commits.size() - 1);
    }

    Set<TopicPartition> paused() {
        return Set.copyOf(paused);
    }

    Set<TopicPartition> resumed() {
        return Set.copyOf(resumed);
    }

    List<Seek> seeks() {
        return List.copyOf(seeks);
    }

    void committed(TopicPartition partition, long offset) {
        committed.put(partition, new OffsetAndMetadata(offset));
    }

    void lag(TopicPartition partition, long value) {
        lag.put(partition, value);
    }

    boolean closed() {
        return closed;
    }

    ConsumerRebalanceListener listener() {
        return listener;
    }

    @Override
    public ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
        if (blockingPoll) {
            pollStarted.countDown();
            try {
                releasePoll.await();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new WakeupException();
            }
            throw new WakeupException();
        }
        if (!polls.isEmpty()) {
            return polls.poll();
        }
        ConsumerRecords<byte[], byte[]> records = next;
        next = ConsumerRecords.empty();
        return records;
    }

    @Override
    public void subscribe(Collection<String> topics, ConsumerRebalanceListener listener) {
        this.listener = listener;
    }

    @Override
    public void pause(Collection<TopicPartition> partitions) {
        paused.addAll(partitions);
    }

    @Override
    public void resume(Collection<TopicPartition> partitions) {
        resumed.addAll(partitions);
        paused.removeAll(partitions);
    }

    @Override
    public void seek(TopicPartition partition, long offset) {
        seeks.add(new Seek(partition, offset));
    }

    @Override
    public void commitSync(
            Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
        if (commitFailures > 0) {
            commitFailures--;
            throw new KafkaException("simulated commit failure");
        }
        commits.add(Map.copyOf(offsets));
        committed.putAll(offsets);
    }

    @Override
    public OffsetAndMetadata committed(TopicPartition partition, Duration timeout) {
        return committed.get(partition);
    }

    @Override
    public OptionalLong currentLag(TopicPartition partition) {
        Long value = lag.get(partition);
        return value == null ? OptionalLong.empty() : OptionalLong.of(value);
    }

    @Override
    public void wakeup() {
        releasePoll.countDown();
    }

    @Override
    public void close(Duration timeout) {
        closed = true;
        releasePoll.countDown();
    }

    record Seek(TopicPartition partition, long offset) {
    }
}
