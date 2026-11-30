package com.platform.ingestion.consumer;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.worker.EventProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Worker-side processing policy:
 *
 * <ol>
 *   <li>decode and validate raw bytes;</li>
 *   <li>persist through the existing idempotent database processor;</li>
 *   <li>on permanent decode/validation failure, publish a DLQ envelope and
 *       wait for broker acknowledgement;</li>
 *   <li>on any dependency/processing failure, publish a retry handoff and wait
 *       for broker acknowledgement.</li>
 * </ol>
 *
 * <p>Only acknowledged outcomes return {@code commitSource=true}. A failed or
 * ambiguous handoff returns a no-commit outcome, so the owner never advances
 * the source frontier past it.</p>
 */
public final class ConsumerRecordProcessor {

    private static final Logger LOG = LoggerFactory.getLogger(ConsumerRecordProcessor.class);

    private final EventDecoder decoder;
    private final EventProcessor persistence;
    private final HandoffPublisher handoff;
    private final HandoffRecordFactory handoffFactory;
    private final ConsumerMetrics metrics;
    private final Duration acknowledgementTimeout;

    public ConsumerRecordProcessor(
            EventDecoder decoder,
            EventProcessor persistence,
            HandoffPublisher handoff,
            HandoffRecordFactory handoffFactory,
            ConsumerMetrics metrics,
            Duration acknowledgementTimeout) {
        this.decoder = Objects.requireNonNull(decoder, "decoder must not be null");
        this.persistence = Objects.requireNonNull(persistence, "persistence must not be null");
        this.handoff = Objects.requireNonNull(handoff, "handoff must not be null");
        this.handoffFactory = Objects.requireNonNull(
                handoffFactory, "handoffFactory must not be null");
        this.metrics = Objects.requireNonNull(metrics, "metrics must not be null");
        this.acknowledgementTimeout = Objects.requireNonNull(
                acknowledgementTimeout, "acknowledgementTimeout must not be null");
        if (acknowledgementTimeout.isNegative() || acknowledgementTimeout.isZero()) {
            throw new IllegalArgumentException("acknowledgementTimeout must be positive");
        }
    }

    public ConsumerOutcome process(ConsumerRecord<byte[], byte[]> record) {
        EventPayload event = null;
        try {
            event = decoder.decode(record.value());
            persistence.process(event);
            metrics.recordProcessed();
            return ConsumerOutcome.processed();
        } catch (PermanentEventException ex) {
            metrics.recordPermanentFailure();
            LOG.warn(
                    "Permanent event failure; routing to DLQ topic={} partition={} offset={} "
                            + "eventId={} reason={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    ex.eventId(),
                    ex.reason());
            return publishDlq(
                    record,
                    ex.eventId(),
                    null,
                    null,
                    ex,
                    handoffFactory.currentRetryCount(record));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            metrics.recordInterrupted();
            return ConsumerOutcome.interrupted();
        } catch (Exception ex) {
            metrics.recordProcessingFailure();
            int attempt = handoffFactory.nextRetryAttempt(record);
            String eventId = event == null ? null : event.eventId();
            String eventType = event == null ? null : event.eventType();
            String eventTimestamp = event == null ? null : event.timestamp().toString();
            if (handoffFactory.retryExhausted(attempt)) {
                LOG.warn(
                        "Retry attempts exhausted; routing to DLQ topic={} partition={} offset={} "
                                + "eventId={} attempt={} reason={}",
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        eventId,
                        attempt,
                        FailureReason.describe(ex));
                return publishDlq(
                        record, eventId, eventType, eventTimestamp, ex, attempt);
            }
            LOG.warn(
                    "Transient processing failure; routing to retry topic={} partition={} "
                            + "offset={} eventId={} attempt={} reason={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    eventId,
                    attempt,
                    FailureReason.describe(ex));
            return publishRetry(record, eventId, ex, attempt);
        }
    }

    private ConsumerOutcome publishRetry(
            ConsumerRecord<byte[], byte[]> record,
            String eventId,
            Throwable failure,
            int attempt) {
        try {
            HandoffRecord handoffRecord = handoffFactory.retry(record, eventId, failure, attempt);
            awaitAcknowledgement(handoffRecord);
            metrics.recordRetryPublished();
            return ConsumerOutcome.retryPublished();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            metrics.recordInterrupted();
            return ConsumerOutcome.interrupted();
        } catch (Exception ex) {
            metrics.recordHandoffFailure();
            LOG.warn(
                    "Retry handoff failed; source offset remains uncommitted topic={} "
                            + "partition={} offset={} reason={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    FailureReason.describe(ex));
            return ConsumerOutcome.handoffFailed(FailureReason.describe(ex));
        }
    }

    private ConsumerOutcome publishDlq(
            ConsumerRecord<byte[], byte[]> record,
            String eventId,
            String eventType,
            String eventTimestamp,
            Throwable failure,
            int retryCount) {
        try {
            HandoffRecord handoffRecord = handoffFactory.dlq(
                    record, eventId, eventType, eventTimestamp, failure, retryCount);
            awaitAcknowledgement(handoffRecord);
            metrics.recordDlqPublished();
            return ConsumerOutcome.dlqPublished();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            metrics.recordInterrupted();
            return ConsumerOutcome.interrupted();
        } catch (Exception ex) {
            metrics.recordHandoffFailure();
            LOG.warn(
                    "DLQ handoff failed; source offset remains uncommitted topic={} "
                            + "partition={} offset={} reason={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    FailureReason.describe(ex));
            return ConsumerOutcome.handoffFailed(FailureReason.describe(ex));
        }
    }

    private void awaitAcknowledgement(HandoffRecord handoffRecord) throws Exception {
        handoff.publish(handoffRecord)
                .get(acknowledgementTimeout.toMillis(), TimeUnit.MILLISECONDS);
    }
}
