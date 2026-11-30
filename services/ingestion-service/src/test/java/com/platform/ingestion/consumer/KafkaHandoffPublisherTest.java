package com.platform.ingestion.consumer;

import com.platform.ingestion.config.KafkaConfig;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaHandoffPublisherTest {

    @Test
    void handoffProducerUsesDurableBoundedByteSerializers() {
        Properties properties = KafkaHandoffPublisher.createProperties(
                KafkaConfig.fromEnvironment(Map.of()));

        assertThat(properties.getProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG))
                .isEqualTo(ByteArraySerializer.class.getName());
        assertThat(properties.getProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG))
                .isEqualTo(ByteArraySerializer.class.getName());
        assertThat(properties.getProperty(ProducerConfig.ACKS_CONFIG)).isEqualTo("all");
        assertThat(properties.getProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG))
                .isEqualTo("true");
        assertThat(properties.getProperty(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION))
                .isEqualTo("5");
        assertThat(properties.getProperty(ProducerConfig.BATCH_SIZE_CONFIG)).isEqualTo("32768");
        assertThat(properties.getProperty(ProducerConfig.LINGER_MS_CONFIG)).isEqualTo("20");
        assertThat(properties.getProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG)).isEqualTo("lz4");
        assertThat(properties.getProperty(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG))
                .isEqualTo("5000");
        assertThat(properties.getProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG))
                .isEqualTo("3000");
        assertThat(properties.getProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG)).isEqualTo("5000");
    }

    @Test
    void publishCompletesOnlyAfterBrokerCallback() {
        AtomicReference<ProducerRecord<byte[], byte[]>> captured = new AtomicReference<>();
        AtomicReference<Callback> callback = new AtomicReference<>();
        KafkaHandoffPublisher publisher = publisher(captured, callback, new AtomicInteger());
        HandoffRecord handoff = handoff();

        CompletableFuture<Void> result = publisher.publish(handoff);

        assertThat(result).isNotDone();
        assertThat(captured.get().topic()).isEqualTo("events.retry.v1");
        assertThat(captured.get().key()).isEqualTo(handoff.key());
        assertThat(captured.get().value()).isEqualTo(handoff.value());
        assertThat(captured.get().headers().lastHeader("x-handoff-id")).isNotNull();

        callback.get().onCompletion(null, null);
        assertThat(result).isCompleted();
    }

    @Test
    void brokerFailureCompletesExceptionally() {
        AtomicReference<Callback> callback = new AtomicReference<>();
        KafkaHandoffPublisher publisher = publisher(
                new AtomicReference<>(), callback, new AtomicInteger());

        CompletableFuture<Void> result = publisher.publish(handoff());
        callback.get().onCompletion(null, new KafkaException("broker rejected"));

        assertThatThrownBy(result::join)
                .hasCauseInstanceOf(KafkaException.class)
                .hasMessageContaining("broker rejected");
    }

    @Test
    void closeIsIdempotentAndPublishAfterCloseFails() {
        AtomicInteger closes = new AtomicInteger();
        KafkaHandoffPublisher publisher = publisher(
                new AtomicReference<>(), new AtomicReference<>(), closes);

        publisher.close();
        publisher.close();

        assertThat(closes).hasValue(1);
        assertThatThrownBy(() -> publisher.publish(handoff()).join())
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    private static KafkaHandoffPublisher publisher(
            AtomicReference<ProducerRecord<byte[], byte[]>> captured,
            AtomicReference<Callback> callback,
            AtomicInteger closes) {
        KafkaHandoffPublisher.RecordSender sender = (record, cb) -> {
            captured.set(record);
            callback.set(cb);
            return new CompletableFuture<RecordMetadata>();
        };
        KafkaHandoffPublisher.CloseAction closeAction = timeout -> closes.incrementAndGet();
        return new KafkaHandoffPublisher(sender, closeAction, Duration.ofMillis(100));
    }

    private static HandoffRecord handoff() {
        RecordHeaders headers = new RecordHeaders();
        headers.add("x-handoff-id", "events.raw.v1:0:1:1".getBytes());
        return new HandoffRecord(
                "events.retry.v1",
                "checkout-api".getBytes(),
                "{\"eventId\":\"evt-1\"}".getBytes(),
                headers);
    }
}
