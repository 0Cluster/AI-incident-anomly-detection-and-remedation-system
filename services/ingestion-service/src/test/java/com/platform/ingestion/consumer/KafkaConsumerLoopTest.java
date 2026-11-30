package com.platform.ingestion.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.config.KafkaConsumerConfig;
import com.platform.ingestion.persistence.JdbcEventProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaConsumerLoopTest {

    private final ObjectMapper mapper = JsonSupport.createObjectMapper();
    private final KafkaConsumerConfig config = ConsumerTestSupport.config();
    private final ConsumerMetrics metrics = new ConsumerMetrics();
    private final RecordingEventStore store = new RecordingEventStore();
    private final CapturingHandoffPublisher handoff = new CapturingHandoffPublisher();

    @Test
    void validPayloadPersistsAndCommitsExplicitNextOffset() {
        FakeConsumerClient consumer = new FakeConsumerClient();
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;
        loop.onPartitionsAssigned(List.of(partition));
        consumer.next(ConsumerTestSupport.records(
                ConsumerTestSupport.record(partition, 0, "evt-1")));

        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(store.inserts()).isEqualTo(1);
        assertThat(consumer.lastCommit().get(partition).offset()).isEqualTo(1);
    }

    @Test
    void invalidPayloadCommitsOnlyAfterDlqAcknowledgment() {
        FakeConsumerClient consumer = new FakeConsumerClient();
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;
        loop.onPartitionsAssigned(List.of(partition));
        consumer.next(ConsumerTestSupport.records(ConsumerTestSupport.rawRecord(
                partition, 0, "not-json".getBytes(StandardCharsets.UTF_8))));

        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(handoff.last().topic()).isEqualTo("events.dlq.v1");
        assertThat(consumer.lastCommit().get(partition).offset()).isEqualTo(1);
    }

    @Test
    void transientFailureCommitsOnlyAfterRetryAcknowledgment() {
        store.failNext(new SQLTransientConnectionException("database down"));
        FakeConsumerClient consumer = new FakeConsumerClient();
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;
        loop.onPartitionsAssigned(List.of(partition));
        consumer.next(ConsumerTestSupport.records(
                ConsumerTestSupport.record(partition, 0, "evt-2")));

        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(handoff.last().topic()).isEqualTo("events.retry.v1");
        assertThat(consumer.lastCommit().get(partition).offset()).isEqualTo(1);
    }

    @Test
    void handoffFailureDoesNotCommitSourceOffset() {
        store.failNext(new SQLTransientConnectionException("database down"));
        handoff.fail(true);
        FakeConsumerClient consumer = new FakeConsumerClient();
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;
        loop.onPartitionsAssigned(List.of(partition));
        consumer.next(ConsumerTestSupport.records(
                ConsumerTestSupport.record(partition, 0, "evt-3")));

        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(consumer.commits()).isEmpty();
        assertThat(loop.snapshot().handoffFailures()).isEqualTo(1);
    }

    @Test
    void databaseSuccessThenCommitFailureReplaysWithoutDuplicateBusinessEffect() {
        FakeConsumerClient consumer = new FakeConsumerClient();
        consumer.commitFailures(1);
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;
        loop.onPartitionsAssigned(List.of(partition));
        ConsumerRecord<byte[], byte[]> record =
                ConsumerTestSupport.record(partition, 0, "evt-4");
        consumer.next(ConsumerTestSupport.records(record));

        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(store.inserts()).isEqualTo(1);
        assertThat(consumer.commits()).isEmpty();

        loop.onPartitionsLost(List.of(partition));
        loop.onPartitionsAssigned(List.of(partition));
        consumer.next(ConsumerTestSupport.records(record));
        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(store.inserts()).isEqualTo(1);
        assertThat(store.duplicateCount()).isEqualTo(1);
        assertThat(consumer.lastCommit().get(partition).offset()).isEqualTo(1);
    }

    @Test
    void ambiguousHandoffAfterCommitFailureKeepsStableIdentity() {
        store.failNext(new SQLTransientConnectionException("database down"));
        FakeConsumerClient consumer = new FakeConsumerClient();
        consumer.commitFailures(1);
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;
        loop.onPartitionsAssigned(List.of(partition));
        ConsumerRecord<byte[], byte[]> record =
                ConsumerTestSupport.record(partition, 0, "evt-5");
        consumer.next(ConsumerTestSupport.records(record));

        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        loop.onPartitionsLost(List.of(partition));
        loop.onPartitionsAssigned(List.of(partition));
        store.failNext(new SQLTransientConnectionException("database down"));
        consumer.next(ConsumerTestSupport.records(record));
        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(handoff.records()).hasSize(2);
        assertThat(header(handoff.records().get(0), HandoffRecordFactory.HEADER_HANDOFF_ID))
                .isEqualTo(header(handoff.records().get(1), HandoffRecordFactory.HEADER_HANDOFF_ID));
    }

    @Test
    void samePartitionProcessesInOffsetOrder() {
        FakeConsumerClient consumer = new FakeConsumerClient();
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;
        loop.onPartitionsAssigned(List.of(partition));
        consumer.next(ConsumerTestSupport.records(
                ConsumerTestSupport.record(partition, 0, "evt-6"),
                ConsumerTestSupport.record(partition, 1, "evt-7")));

        loop.pollAndDispatch();
        loop.drainCompletions();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(store.insertOrder()).containsExactly("evt-6", "evt-7");
        assertThat(consumer.lastCommit().get(partition).offset()).isEqualTo(2);
    }

    @Test
    void differentPartitionsCanBeDispatchedConcurrently() {
        FakeConsumerClient consumer = new FakeConsumerClient();
        ManualDispatcher dispatcher = new ManualDispatcher(4);
        KafkaConsumerLoop loop = loop(consumer, dispatcher, config);
        TopicPartition first = ConsumerTestSupport.PARTITION_0;
        TopicPartition second = ConsumerTestSupport.PARTITION_1;
        loop.onPartitionsAssigned(List.of(first, second));
        consumer.next(ConsumerTestSupport.records(
                ConsumerTestSupport.record(first, 0, "evt-8"),
                ConsumerTestSupport.record(second, 0, "evt-9")));

        loop.pollAndDispatch();

        assertThat(dispatcher.queuedTaskCount()).isEqualTo(2);
        assertThat(loop.inFlightCount()).isEqualTo(2);

        dispatcher.runAll();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(consumer.lastCommit().get(first).offset()).isEqualTo(1);
        assertThat(consumer.lastCommit().get(second).offset()).isEqualTo(1);
    }

    @Test
    void boundedQueuePausesAndThenResumesPartitions() {
        KafkaConsumerConfig oneSlot = configWithQueueCapacity(1);
        FakeConsumerClient consumer = new FakeConsumerClient();
        ManualDispatcher dispatcher = new ManualDispatcher(1);
        KafkaConsumerLoop loop = loop(consumer, dispatcher, oneSlot);
        TopicPartition first = ConsumerTestSupport.PARTITION_0;
        TopicPartition second = ConsumerTestSupport.PARTITION_1;
        loop.onPartitionsAssigned(List.of(first, second));
        consumer.next(ConsumerTestSupport.records(
                ConsumerTestSupport.record(first, 0, "evt-10"),
                ConsumerTestSupport.record(second, 0, "evt-11")));

        loop.pollAndDispatch();

        assertThat(dispatcher.queuedTaskCount()).isEqualTo(1);
        assertThat(consumer.paused()).contains(second);

        dispatcher.runNext();
        loop.drainCompletions();
        loop.updatePauses();
        dispatcher.runNext();
        loop.drainCompletions();
        loop.updatePauses();

        assertThat(consumer.resumed()).contains(second);
    }

    @Test
    void reassignmentClearsStaleConsumerPauseForNewEpoch() {
        FakeConsumerClient consumer = new FakeConsumerClient();
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;

        loop.onPartitionsAssigned(List.of(partition));
        loop.onPartitionsAssigned(List.of(partition));

        assertThat(consumer.resumed()).contains(partition);
    }

    @Test
    void revokeDrainsWithinDeadlineAndCommitsOnlySafeOffsets() {
        FakeConsumerClient consumer = new FakeConsumerClient();
        ManualDispatcher dispatcher = new ManualDispatcher(4);
        KafkaConsumerLoop loop = loop(consumer, dispatcher, config);
        TopicPartition first = ConsumerTestSupport.PARTITION_0;
        TopicPartition second = ConsumerTestSupport.PARTITION_1;
        loop.onPartitionsAssigned(List.of(first, second));
        consumer.next(ConsumerTestSupport.records(
                ConsumerTestSupport.record(first, 0, "evt-12"),
                ConsumerTestSupport.record(second, 0, "evt-13")));
        loop.pollAndDispatch();

        dispatcher.runNext();
        loop.onPartitionsRevoked(List.of(first));

        assertThat(consumer.lastCommit()).containsKey(first);
        assertThat(consumer.lastCommit()).doesNotContainKey(second);

        dispatcher.runNext();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(consumer.lastCommit().get(second).offset()).isEqualTo(1);
    }

    @Test
    void lostPartitionIsNeverCommittedAndLateCompletionIsFenced() {
        FakeConsumerClient consumer = new FakeConsumerClient();
        ManualDispatcher dispatcher = new ManualDispatcher(4);
        KafkaConsumerLoop loop = loop(consumer, dispatcher, config);
        TopicPartition partition = ConsumerTestSupport.PARTITION_0;
        loop.onPartitionsAssigned(List.of(partition));
        consumer.next(ConsumerTestSupport.records(
                ConsumerTestSupport.record(partition, 0, "evt-14")));
        loop.pollAndDispatch();

        loop.onPartitionsLost(List.of(partition));
        dispatcher.runAll();
        loop.drainCompletions();
        loop.commitSafeOffsets();

        assertThat(consumer.commits()).isEmpty();
        assertThat(loop.snapshot().staleCompletions()).isEqualTo(1);
    }

    @Test
    void shutdownWakesOwnerAndClosesConsumer() throws Exception {
        FakeConsumerClient consumer = new FakeConsumerClient();
        consumer.blockPoll();
        KafkaConsumerLoop loop = loop(consumer, new DirectDispatcher(), config);

        loop.start();
        assertThat(consumer.awaitPollStarted(Duration.ofSeconds(2))).isTrue();

        loop.close();

        assertThat(consumer.closed()).isTrue();
    }

    private KafkaConsumerLoop loop(
            FakeConsumerClient consumer,
            WorkerDispatcher dispatcher,
            KafkaConsumerConfig consumerConfig) {
        ConsumerRecordProcessor processor = new ConsumerRecordProcessor(
                new EventDecoder(mapper, 65_536, 32_768, 32),
                new JdbcEventProcessor(store, 1),
                handoff,
                new HandoffRecordFactory(mapper, consumerConfig),
                metrics,
                Duration.ofMillis(200));
        return new KafkaConsumerLoop(
                consumer,
                processor,
                dispatcher,
                consumerConfig,
                metrics,
                Duration.ofMillis(100),
                Duration.ofMillis(100),
                Duration.ofMillis(500),
                Duration.ofMillis(100));
    }

    private static KafkaConsumerConfig configWithQueueCapacity(int capacity) {
        KafkaConsumerConfig base = ConsumerTestSupport.config();
        return new KafkaConsumerConfig(
                base.enabled(),
                base.groupId(),
                base.clientId(),
                base.rawTopic(),
                base.retryTopic(),
                base.dlqTopic(),
                base.maxPollRecords(),
                base.maxPollIntervalMs(),
                base.workerCount(),
                capacity,
                base.pendingPerPartitionCapacity(),
                base.pollTimeoutMs(),
                base.commitTimeoutMs(),
                base.rebalanceDrainTimeoutMs(),
                base.shutdownTimeoutMs(),
                base.maxRecordBytes(),
                base.retryMaxAttempts());
    }

    private static String header(HandoffRecord record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
    }
}
