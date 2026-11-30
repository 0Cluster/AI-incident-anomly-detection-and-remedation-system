package com.platform.ingestion.consumer;

import com.platform.ingestion.config.KafkaConfig;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One long-lived producer for retry and DLQ handoffs. It uses raw byte
 * serializers so the original key/value bytes are preserved. A returned future
 * completes only after the broker acknowledges the record; callers must not
 * commit the source offset before that completion.
 *
 * <p>This is a separate producer from the Day 5 raw-event producer because the
 * two boundaries use different value serializers. Both are bounded by the same
 * delivery/request/close timeouts.</p>
 */
public final class KafkaHandoffPublisher implements HandoffPublisher, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaHandoffPublisher.class);

    @FunctionalInterface
    interface RecordSender {
        Future<RecordMetadata> send(
                ProducerRecord<byte[], byte[]> record, Callback callback);
    }

    @FunctionalInterface
    interface CloseAction {
        void close(Duration timeout);
    }

    private final RecordSender sender;
    private final CloseAction closeAction;
    private final Duration closeTimeout;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public KafkaHandoffPublisher(KafkaConfig kafkaConfig) {
        this(
                new KafkaProducer<>(createProperties(kafkaConfig)),
                kafkaConfig.closeTimeoutMs());
    }

    private KafkaHandoffPublisher(KafkaProducer<byte[], byte[]> producer, long closeTimeoutMs) {
        this(producer::send, producer::close, Duration.ofMillis(closeTimeoutMs));
    }

    KafkaHandoffPublisher(RecordSender sender, CloseAction closeAction, Duration closeTimeout) {
        this.sender = Objects.requireNonNull(sender, "sender must not be null");
        this.closeAction = Objects.requireNonNull(closeAction, "closeAction must not be null");
        this.closeTimeout = Objects.requireNonNull(closeTimeout, "closeTimeout must not be null");
    }

    @Override
    public CompletableFuture<Void> publish(HandoffRecord record) {
        Objects.requireNonNull(record, "record must not be null");
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("handoff publisher is closed"));
        }
        ProducerRecord<byte[], byte[]> producerRecord = new ProducerRecord<>(
                record.topic(), null, record.key(), record.value(), record.headers());
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            sender.send(producerRecord, (metadata, exception) -> {
                if (exception != null) {
                    result.completeExceptionally(exception);
                } else {
                    result.complete(null);
                }
            });
        } catch (RuntimeException ex) {
            result.completeExceptionally(ex);
        }
        return result;
    }

    @Override
    public void close() {
        close(closeTimeout);
    }

    public void close(Duration timeout) {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            closeAction.close(timeout);
        } catch (RuntimeException ex) {
            LOG.warn("Handoff producer close failed: {}", ex.toString());
        }
    }

    static Properties createProperties(KafkaConfig kafkaConfig) {
        Objects.requireNonNull(kafkaConfig, "kafkaConfig must not be null");
        Properties properties = new Properties();
        properties.setProperty(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaConfig.bootstrapServers());
        properties.setProperty(
                ProducerConfig.CLIENT_ID_CONFIG, kafkaConfig.clientId() + "-handoff");
        properties.setProperty(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        properties.setProperty(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        properties.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        properties.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        properties.setProperty(
                ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        properties.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "32768");
        properties.setProperty(ProducerConfig.LINGER_MS_CONFIG, "20");
        properties.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        properties.setProperty(
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,
                Long.toString(kafkaConfig.publishTimeoutMs()));
        properties.setProperty(
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,
                Long.toString(kafkaConfig.requestTimeoutMs()));
        properties.setProperty(
                ProducerConfig.MAX_BLOCK_MS_CONFIG,
                Long.toString(kafkaConfig.publishTimeoutMs()));
        return properties;
    }
}
