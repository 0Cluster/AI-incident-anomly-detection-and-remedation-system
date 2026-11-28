package com.platform.ingestion.kafka;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.worker.EventProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Adapts the asynchronous {@link EventPublisher} to the existing blocking
 * worker contract. The worker thread waits for the broker acknowledgement, not
 * the HTTP request thread. A failed or timed-out publish throws, so the queue
 * records the event as failed rather than counting it as processed.
 */
public final class KafkaEventProcessor implements EventProcessor {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaEventProcessor.class);

    private final EventPublisher publisher;
    private final Duration ackTimeout;

    public KafkaEventProcessor(EventPublisher publisher, Duration ackTimeout) {
        this.publisher = Objects.requireNonNull(publisher, "publisher must not be null");
        this.ackTimeout = Objects.requireNonNull(ackTimeout, "ackTimeout must not be null");
        if (ackTimeout.isZero() || ackTimeout.isNegative()) {
            throw new IllegalArgumentException("ackTimeout must be > 0");
        }
    }

    @Override
    public void process(EventPayload event) throws Exception {
        Objects.requireNonNull(event, "event must not be null");
        long startedNanos = System.nanoTime();
        CompletableFuture<Void> publish;
        try {
            publish = Objects.requireNonNull(publisher.publish(event),
                    "publisher returned a null future");
        } catch (RuntimeException ex) {
            LOG.warn("kafka publish failed before completion eventId={} source={} error={}",
                    event.eventId(), event.source(), ex.toString());
            throw ex;
        }
        try {
            publish.get(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
            LOG.debug("kafka publish acknowledged eventId={} source={} elapsedMs={}",
                    event.eventId(), event.source(), elapsedMillis(startedNanos));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw ex;
        } catch (TimeoutException ex) {
            publish.cancel(true);
            LOG.warn("kafka publish timed out eventId={} source={} timeoutMs={}",
                    event.eventId(), event.source(), ackTimeout.toMillis());
            throw new KafkaPublishException(
                    "Kafka publish timed out for event " + event.eventId(), ex);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause() == null ? ex : ex.getCause();
            LOG.warn("kafka publish failed eventId={} source={} elapsedMs={} error={}",
                    event.eventId(), event.source(), elapsedMillis(startedNanos), cause.toString());
            throw new KafkaPublishException(
                    "Kafka publish failed for event " + event.eventId(), cause);
        } catch (CancellationException ex) {
            LOG.warn("kafka publish cancelled eventId={} source={}", event.eventId(), event.source());
            throw new KafkaPublishException(
                    "Kafka publish was cancelled for event " + event.eventId(), ex);
        } catch (RuntimeException ex) {
            LOG.warn("kafka publish failed before completion eventId={} source={} error={}",
                    event.eventId(), event.source(), ex.toString());
            throw ex;
        }
    }

    private static long elapsedMillis(long startedNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
    }
}
