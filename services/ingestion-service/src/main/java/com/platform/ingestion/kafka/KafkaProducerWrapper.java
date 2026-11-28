package com.platform.ingestion.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.KafkaConfig;
import com.platform.ingestion.model.EventPayload;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Owns exactly one Kafka producer for the service lifecycle and exposes an
 * asynchronous, keyed publish operation.
 *
 * <p>The producer is thread-safe and is deliberately shared by all workers.
 * The record key is the event's {@code source}; with the default partitioner,
 * records for the same source normally land on the same partition. That is not
 * a claim of global topic ordering.</p>
 *
 * <p>Idempotence deduplicates producer retries within Kafka's supported
 * producer-session semantics. It does not make arbitrary business events
 * exactly-once, and it cannot atomically include the MySQL write.</p>
 */
public final class KafkaProducerWrapper implements EventPublisher, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaProducerWrapper.class);

    private final RecordSender sender;
    private final CloseAction closeAction;
    private final ObjectMapper mapper;
    private final String topic;
    private final Duration closeTimeout;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public KafkaProducerWrapper(KafkaConfig config, ObjectMapper mapper) {
        this(createProducer(config, mapper), mapper, config.topic(),
                Duration.ofMillis(config.closeTimeoutMs()));
    }

    private KafkaProducerWrapper(
            KafkaProducer<String, String> producer,
            ObjectMapper mapper,
            String topic,
            Duration closeTimeout) {
        this(producer::send, producer::close, mapper, topic, closeTimeout);
    }

    KafkaProducerWrapper(
            RecordSender sender,
            CloseAction closeAction,
            ObjectMapper mapper,
            String topic,
            Duration closeTimeout) {
        this.sender = Objects.requireNonNull(sender, "sender must not be null");
        this.closeAction = Objects.requireNonNull(closeAction, "closeAction must not be null");
        this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
        this.topic = requireText(topic, "topic");
        this.closeTimeout = Objects.requireNonNull(closeTimeout, "closeTimeout must not be null");
        if (closeTimeout.isZero() || closeTimeout.isNegative()) {
            throw new IllegalArgumentException("closeTimeout must be > 0");
        }
    }

    /**
     * Starts the asynchronous send. The returned future completes when the
     * broker acknowledges the record, or completes exceptionally for a
     * serialization/send failure. No callback work is executed on the HTTP
     * request thread.
     */
    @Override
    public CompletableFuture<Void> publish(EventPayload event) {
        Objects.requireNonNull(event, "event must not be null");
        if (closed.get()) {
            return failedFuture(new IllegalStateException("Kafka producer is closed"));
        }

        String value;
        try {
            value = mapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            return failedFuture(new KafkaPublishException(
                    "could not serialize event " + event.eventId() + " for topic " + topic, ex));
        }

        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, event.source(), value);
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            sender.send(record, (metadata, failure) -> {
                if (failure != null) {
                    result.completeExceptionally(failure);
                } else {
                    result.complete(null);
                }
            });
        } catch (RuntimeException ex) {
            result.completeExceptionally(ex);
        }
        return result;
    }

    /**
     * Performs Kafka's bounded close, which also flushes in-flight records. A
     * separate unbounded {@code flush()} is intentionally not exposed; the
     * application shutdown path must not be able to wait forever.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            closeAction.close(closeTimeout);
            LOG.info("kafka producer closed within {} ms", closeTimeout.toMillis());
        } catch (RuntimeException ex) {
            LOG.warn("kafka producer close failed: {}", ex.toString());
            throw ex;
        }
    }

    static Properties createProducerProperties(KafkaConfig config) {
        Objects.requireNonNull(config, "config must not be null");
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        properties.setProperty(ProducerConfig.CLIENT_ID_CONFIG, config.clientId());
        properties.setProperty(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        properties.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        properties.setProperty(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        properties.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "32768");
        properties.setProperty(ProducerConfig.LINGER_MS_CONFIG, Long.toString(KafkaConfig.LINGER_MS));
        properties.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        // Bound all producer-side waits so worker drain and close can finish.
        properties.setProperty(
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Long.toString(config.publishTimeoutMs()));
        properties.setProperty(
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Long.toString(config.requestTimeoutMs()));
        properties.setProperty(
                ProducerConfig.MAX_BLOCK_MS_CONFIG, Long.toString(config.publishTimeoutMs()));
        return properties;
    }

    private static KafkaProducer<String, String> createProducer(
            KafkaConfig config, ObjectMapper mapper) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        return new KafkaProducer<>(createProducerProperties(config));
    }

    private static CompletableFuture<Void> failedFuture(Throwable failure) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        future.completeExceptionally(failure);
        return future;
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    @FunctionalInterface
    interface RecordSender {
        Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback);
    }

    @FunctionalInterface
    interface CloseAction {
        void close(Duration timeout);
    }
}
