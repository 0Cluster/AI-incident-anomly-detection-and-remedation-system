package com.platform.ingestion.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.config.KafkaConsumerConfig;
import com.platform.ingestion.persistence.JdbcEventProcessor;
import com.platform.ingestion.support.TestEvents;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class ConsumerRecordProcessorTest {

    private final ObjectMapper mapper = JsonSupport.createObjectMapper();
    private final KafkaConsumerConfig config = ConsumerTestSupport.config();
    private final ConsumerMetrics metrics = new ConsumerMetrics();
    private final RecordingEventStore store = new RecordingEventStore();
    private final CapturingHandoffPublisher handoff = new CapturingHandoffPublisher();
    private final ConsumerRecordProcessor processor = new ConsumerRecordProcessor(
            new EventDecoder(mapper, 65_536, 32_768, 32),
            new JdbcEventProcessor(store, 1),
            handoff,
            new HandoffRecordFactory(mapper, config),
            metrics,
            Duration.ofMillis(200));

    @Test
    void validPayloadPersistsThenReportsCommitSafe() {
        ConsumerOutcome outcome = processor.process(
                ConsumerTestSupport.record(ConsumerTestSupport.PARTITION_0, 0, "evt-1"));

        assertThat(outcome.commitSource()).isTrue();
        assertThat(outcome.type()).isEqualTo(ConsumerOutcome.Type.PROCESSED);
        assertThat(store.inserts()).isEqualTo(1);
        assertThat(handoff.records()).isEmpty();
        assertThat(metrics.snapshot(0, 0).recordsProcessed()).isEqualTo(1);
    }

    @Test
    void invalidPayloadPublishesDlqAndOnlyThenReportsCommitSafe() throws Exception {
        ConsumerRecord<byte[], byte[]> record = ConsumerTestSupport.rawRecord(
                ConsumerTestSupport.PARTITION_0, 3, "not-json".getBytes(StandardCharsets.UTF_8));

        ConsumerOutcome outcome = processor.process(record);

        assertThat(outcome.commitSource()).isTrue();
        assertThat(outcome.type()).isEqualTo(ConsumerOutcome.Type.DLQ_PUBLISHED);
        assertThat(store.inserts()).isZero();
        assertThat(handoff.last().topic()).isEqualTo("events.dlq.v1");
        JsonNode envelope = mapper.readTree(handoff.last().value());
        assertThat(envelope.get("originalOffset").asLong()).isEqualTo(3);
        assertThat(envelope.get("originalValueBase64").asText())
                .isEqualTo(java.util.Base64.getEncoder().encodeToString(record.value()));
        assertThat(metrics.snapshot(0, 0).permanentFailures()).isEqualTo(1);
        assertThat(metrics.snapshot(0, 0).dlqPublished()).isEqualTo(1);
    }

    @Test
    void transientDatabaseFailurePublishesRetryAndReportsCommitSafe() {
        store.failNext(new SQLTransientConnectionException("database down"));

        ConsumerOutcome outcome = processor.process(
                ConsumerTestSupport.record(ConsumerTestSupport.PARTITION_0, 4, "evt-2"));

        assertThat(outcome.commitSource()).isTrue();
        assertThat(outcome.type()).isEqualTo(ConsumerOutcome.Type.RETRY_PUBLISHED);
        assertThat(store.inserts()).isZero();
        assertThat(handoff.last().topic()).isEqualTo("events.retry.v1");
        assertThat(header(handoff.last(), HandoffRecordFactory.HEADER_RETRY_COUNT))
                .isEqualTo("1");
        assertThat(header(handoff.last(), HandoffRecordFactory.HEADER_HANDOFF_ID))
                .isEqualTo("events.raw.v1:0:4:1");
        assertThat(metrics.snapshot(0, 0).retryPublished()).isEqualTo(1);
    }

    @Test
    void retryPublishFailureDoesNotReportCommitSafe() {
        store.failNext(new SQLTransientConnectionException("database down"));
        handoff.fail(true);

        ConsumerOutcome outcome = processor.process(
                ConsumerTestSupport.record(ConsumerTestSupport.PARTITION_0, 5, "evt-3"));

        assertThat(outcome.commitSource()).isFalse();
        assertThat(outcome.type()).isEqualTo(ConsumerOutcome.Type.HANDOFF_FAILED);
        assertThat(metrics.snapshot(0, 0).handoffFailures()).isEqualTo(1);
    }

    @Test
    void dlqPublishFailureDoesNotReportCommitSafe() {
        handoff.fail(true);

        ConsumerOutcome outcome = processor.process(ConsumerTestSupport.rawRecord(
                ConsumerTestSupport.PARTITION_0,
                6,
                "not-json".getBytes(StandardCharsets.UTF_8)));

        assertThat(outcome.commitSource()).isFalse();
        assertThat(outcome.type()).isEqualTo(ConsumerOutcome.Type.HANDOFF_FAILED);
        assertThat(metrics.snapshot(0, 0).handoffFailures()).isEqualTo(1);
    }

    @Test
    void exhaustedRetryIsRoutedToDlqWithBoundedCount() throws Exception {
        Headers headers = new RecordHeaders();
        headers.add(
                HandoffRecordFactory.HEADER_RETRY_COUNT,
                "3".getBytes(StandardCharsets.UTF_8));
        ConsumerRecord<byte[], byte[]> record = ConsumerTestSupport.record(
                ConsumerTestSupport.PARTITION_0, 7, TestEvents.body("evt-4"), headers);
        store.failNext(new SQLTransientConnectionException("database down"));

        ConsumerOutcome outcome = processor.process(record);

        assertThat(outcome.type()).isEqualTo(ConsumerOutcome.Type.DLQ_PUBLISHED);
        assertThat(handoff.last().topic()).isEqualTo("events.dlq.v1");
        JsonNode envelope = mapper.readTree(handoff.last().value());
        assertThat(envelope.get("retryCount").asInt()).isEqualTo(4);
        assertThat(header(handoff.last(), HandoffRecordFactory.HEADER_RETRY_COUNT))
                .isEqualTo("4");
    }

    @Test
    void duplicateHandoffAfterAmbiguousAckUsesSameStableIdentity() {
        ConsumerRecord<byte[], byte[]> record = ConsumerTestSupport.record(
                ConsumerTestSupport.PARTITION_0, 8, "evt-5");
        store.failNext(new SQLTransientConnectionException("database down"));
        processor.process(record);
        store.failNext(new SQLTransientConnectionException("database down"));
        processor.process(record);

        assertThat(handoff.records()).hasSize(2);
        assertThat(header(handoff.records().get(0), HandoffRecordFactory.HEADER_HANDOFF_ID))
                .isEqualTo(header(handoff.records().get(1), HandoffRecordFactory.HEADER_HANDOFF_ID));
    }

    private static String header(HandoffRecord record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
    }
}
