package com.platform.ingestion.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.config.KafkaConfig;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.support.TestEvents;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaProducerWrapperTest {

    private final ObjectMapper mapper = JsonSupport.createObjectMapper();

    @Test
    void producerPropertiesMatchRequiredSettings() {
        KafkaConfig config = KafkaConfig.fromEnvironment(Map.of());

        Properties properties = KafkaProducerWrapper.createProducerProperties(config);

        assertThat(properties.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG))
                .isEqualTo("127.0.0.1:9092");
        assertThat(properties.getProperty(ProducerConfig.CLIENT_ID_CONFIG))
                .isEqualTo("ingestion-service");
        assertThat(properties.getProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG))
                .isEqualTo(StringSerializer.class.getName());
        assertThat(properties.getProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG))
                .isEqualTo(StringSerializer.class.getName());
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
    void publishesToConfiguredTopicWithSourceKeyAndJsonValue() throws Exception {
        CapturingSender sender = new CapturingSender();
        KafkaProducerWrapper wrapper = wrapper(sender, timeout -> { });

        EventPayload event = TestEvents.event("evt-kafka-1");
        CompletableFuture<Void> result = wrapper.publish(event);

        assertThat(sender.record).isNotNull();
        assertThat(sender.record.topic()).isEqualTo("events.raw.v1");
        assertThat(sender.record.key()).isEqualTo("checkout-api");
        JsonNode value = mapper.readTree(sender.record.value());
        assertThat(value.path("eventId").asText()).isEqualTo("evt-kafka-1");
        assertThat(value.path("eventType").asText()).isEqualTo("payment.failed");
        assertThat(value.path("timestamp").asText()).isEqualTo(TestEvents.TIMESTAMP);
        assertThat(value.path("source").asText()).isEqualTo("checkout-api");
        assertThat(value.path("payload").path("amount").asInt()).isEqualTo(42);
        assertThat(result.isDone()).isFalse();

        sender.complete(null);
        assertThat(result.isDone()).isTrue();
        assertThat(result.isCompletedExceptionally()).isFalse();
    }

    @Test
    void callbackFailureCompletesFutureExceptionally() {
        CapturingSender sender = new CapturingSender();
        KafkaProducerWrapper wrapper = wrapper(sender, timeout -> { });
        RuntimeException brokerFailure = new RuntimeException("broker unavailable");

        CompletableFuture<Void> result = wrapper.publish(TestEvents.event("evt-fail"));
        sender.complete(brokerFailure);

        assertThatThrownBy(result::join)
                .isInstanceOf(CompletionException.class)
                .hasCause(brokerFailure);
    }

    @Test
    void synchronousSendFailureCompletesFutureExceptionally() {
        CapturingSender sender = new CapturingSender();
        RuntimeException sendFailure = new IllegalStateException("buffer closed");
        sender.sendFailure = sendFailure;
        KafkaProducerWrapper wrapper = wrapper(sender, timeout -> { });

        CompletableFuture<Void> result = wrapper.publish(TestEvents.event("evt-send-fail"));

        assertThatThrownBy(result::join)
                .isInstanceOf(CompletionException.class)
                .hasCause(sendFailure);
    }

    @Test
    void closeIsIdempotentBoundedAndRejectsLaterPublishes() {
        CapturingSender sender = new CapturingSender();
        AtomicInteger closeCalls = new AtomicInteger();
        AtomicReference<Duration> closeTimeout = new AtomicReference<>();
        KafkaProducerWrapper wrapper = wrapper(sender, timeout -> {
            closeCalls.incrementAndGet();
            closeTimeout.set(timeout);
        });

        wrapper.close();
        wrapper.close();

        assertThat(closeCalls).hasValue(1);
        assertThat(closeTimeout.get()).isEqualTo(Duration.ofMillis(5_000));
        assertThat(sender.record).isNull();

        CompletableFuture<Void> result = wrapper.publish(TestEvents.event("evt-closed"));
        assertThatThrownBy(result::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThat(sender.record).isNull();
    }

    @Test
    void nullEventIsRejectedBeforeSend() {
        CapturingSender sender = new CapturingSender();
        KafkaProducerWrapper wrapper = wrapper(sender, timeout -> { });

        assertThatThrownBy(() -> wrapper.publish(null))
                .isInstanceOf(NullPointerException.class);
        assertThat(sender.record).isNull();
    }

    private KafkaProducerWrapper wrapper(CapturingSender sender, KafkaProducerWrapper.CloseAction closeAction) {
        return new KafkaProducerWrapper(sender, closeAction, mapper, "events.raw.v1",
                Duration.ofMillis(5_000));
    }

    private static final class CapturingSender implements KafkaProducerWrapper.RecordSender {

        private ProducerRecord<String, String> record;
        private Callback callback;
        private RuntimeException sendFailure;

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback) {
            if (sendFailure != null) {
                throw sendFailure;
            }
            this.record = record;
            this.callback = callback;
            return CompletableFuture.completedFuture(null);
        }

        private void complete(RuntimeException failure) {
            callback.onCompletion(null, failure);
        }
    }
}
