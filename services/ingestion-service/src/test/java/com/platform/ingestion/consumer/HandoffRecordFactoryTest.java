package com.platform.ingestion.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.support.TestEvents;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

class HandoffRecordFactoryTest {

    private final ObjectMapper mapper = JsonSupport.createObjectMapper();
    private final HandoffRecordFactory factory = new HandoffRecordFactory(
            mapper, ConsumerTestSupport.config());

    @Test
    void retryHandoffPreservesOriginalBytesAndStableIdentity() {
        ConsumerRecord<byte[], byte[]> source = sourceRecord(5, retryHeader("1"));
        HandoffRecord handoff = factory.retry(
                source, "evt-101", new SQLException("secret detail", "08S01"), 2);

        assertThat(handoff.topic()).isEqualTo("events.retry.v1");
        assertThat(handoff.key()).isEqualTo(source.key());
        assertThat(handoff.value()).isEqualTo(source.value());
        assertThat(header(handoff, HandoffRecordFactory.HEADER_HANDOFF_ID))
                .isEqualTo("events.raw.v1:0:5:2");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_HANDOFF_KIND))
                .isEqualTo("retry");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_ORIGINAL_TOPIC))
                .isEqualTo("events.raw.v1");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_ORIGINAL_PARTITION))
                .isEqualTo("0");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_ORIGINAL_OFFSET))
                .isEqualTo("5");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_TIMESTAMP))
                .isEqualTo(Instant.ofEpochMilli(ConsumerTestSupport.TIMESTAMP).toString());
        assertThat(header(handoff, HandoffRecordFactory.HEADER_ORIGINAL_TIMESTAMP))
                .isEqualTo(Long.toString(ConsumerTestSupport.TIMESTAMP));
        assertThat(header(handoff, HandoffRecordFactory.HEADER_EVENT_ID))
                .isEqualTo("evt-101");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_RETRY_COUNT))
                .isEqualTo("2");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_RETRY_MAX_ATTEMPTS))
                .isEqualTo("3");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_ERROR_CLASS))
                .isEqualTo("SQLException");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_ERROR_REASON))
                .isEqualTo("SQLException[SQLState=08S01]");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_CORRELATION_ID))
                .isEqualTo("corr-1");
    }

    @Test
    void dlqEnvelopeContainsOriginalBytesAndBoundedMetadata() throws Exception {
        ConsumerRecord<byte[], byte[]> source = sourceRecord(7, new RecordHeaders());
        HandoffRecord handoff = factory.dlq(
                source,
                "evt-101",
                "payment.failed",
                TestEvents.TIMESTAMP,
                new PermanentEventException("malformed JSON", "evt-101"),
                0);

        assertThat(handoff.topic()).isEqualTo("events.dlq.v1");
        assertThat(handoff.key()).isEqualTo(source.key());
        JsonNode envelope = mapper.readTree(handoff.value());
        assertThat(envelope.get("originalTopic").asText()).isEqualTo("events.raw.v1");
        assertThat(envelope.get("originalPartition").asInt()).isZero();
        assertThat(envelope.get("originalOffset").asLong()).isEqualTo(7);
        assertThat(envelope.get("originalTimestamp").asText())
                .isEqualTo(Instant.ofEpochMilli(ConsumerTestSupport.TIMESTAMP).toString());
        assertThat(envelope.get("originalKeyBase64").asText())
                .isEqualTo(Base64.getEncoder().encodeToString(source.key()));
        assertThat(envelope.get("originalValueBase64").asText())
                .isEqualTo(Base64.getEncoder().encodeToString(source.value()));
        assertThat(envelope.get("eventId").asText()).isEqualTo("evt-101");
        assertThat(envelope.get("eventType").asText()).isEqualTo("payment.failed");
        assertThat(envelope.get("eventTimestamp").asText()).isEqualTo(TestEvents.TIMESTAMP);
        assertThat(envelope.get("retryCount").asInt()).isZero();
        assertThat(envelope.get("errorClass").asText()).isEqualTo("PermanentEventException");
        assertThat(envelope.get("errorReason").asText()).isEqualTo("malformed JSON");
        assertThat(envelope.get("correlationId").asText()).isEqualTo("evt-101");
        assertThat(envelope.get("handoffId").asText())
                .isEqualTo("events.raw.v1:0:7:0");
        assertThat(header(handoff, HandoffRecordFactory.HEADER_ERROR_REASON))
                .isEqualTo("malformed JSON");
    }

    @Test
    void retryAttemptIsBoundedAndExhaustionIsVisible() {
        ConsumerRecord<byte[], byte[]> source = sourceRecord(9, retryHeader("3"));

        assertThat(factory.nextRetryAttempt(source)).isEqualTo(4);
        assertThat(factory.retryExhausted(4)).isTrue();
        assertThat(factory.retryExhausted(3)).isFalse();
        assertThat(factory.currentRetryCount(source)).isEqualTo(3);
    }

    @Test
    void sameOriginAndAttemptProduceStableHandoffId() {
        ConsumerRecord<byte[], byte[]> source = sourceRecord(11, new RecordHeaders());

        HandoffRecord first = factory.retry(source, "evt-101", new RuntimeException("x"), 1);
        HandoffRecord second = factory.retry(source, "evt-101", new RuntimeException("y"), 1);

        assertThat(header(first, HandoffRecordFactory.HEADER_HANDOFF_ID))
                .isEqualTo(header(second, HandoffRecordFactory.HEADER_HANDOFF_ID));
    }

    @Test
    void failureReasonIsSingleLineAndBounded() {
        String reason = FailureReason.sanitize(
                "line1\nline2\t" + "x".repeat(FailureReason.MAX_REASON_LENGTH + 50));

        assertThat(reason).doesNotContain("\n", "\t");
        assertThat(reason.length()).isLessThanOrEqualTo(FailureReason.MAX_REASON_LENGTH + 3);
        assertThat(reason).endsWith("...");
    }

    private static ConsumerRecord<byte[], byte[]> sourceRecord(long offset, Headers headers) {
        return ConsumerTestSupport.record(
                ConsumerTestSupport.PARTITION_0,
                offset,
                TestEvents.body("evt-101"),
                headers);
    }

    private static Headers retryHeader(String value) {
        Headers headers = new RecordHeaders();
        headers.add(
                HandoffRecordFactory.HEADER_RETRY_COUNT,
                value.getBytes(StandardCharsets.UTF_8));
        headers.add(
                HandoffRecordFactory.HEADER_CORRELATION_ID,
                "corr-1".getBytes(StandardCharsets.UTF_8));
        return headers;
    }

    private static String header(HandoffRecord record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
    }
}
