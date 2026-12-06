package com.platform.ingestion.anomaly;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Bounded Kafka consumer that turns anomaly events into incidents.
 *
 * <p>Offsets are committed explicitly only after the incident is durable (and,
 * on failure, the DLQ handoff is acknowledged). Replays are safe because
 * incident identity is deterministic. There is no infinite retry: transient
 * failures get bounded backoff, then the record goes to the DLQ.</p>
 */
public final class AnomalyConsumer implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(AnomalyConsumer.class);
    private static final int MAX_DLQ_BYTES = 16 * 1024;

    private final KafkaConsumer<String, String> consumer;
    private final KafkaProducer<String, String> dlqProducer;
    private final AnomalyIncidentProcessor processor;
    private final AnomalyIncidentConfig config;
    private final ObjectMapper mapper;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile Thread thread;

    public AnomalyConsumer(
            AnomalyIncidentConfig config,
            AnomalyIncidentProcessor processor,
            ObjectMapper mapper) {
        this.config = config;
        this.processor = processor;
        this.mapper = mapper;
        Properties consumerProperties = new Properties();
        consumerProperties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, config.groupId());
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
                Integer.toString(config.maxPollRecords()));
        consumerProperties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        this.consumer = new KafkaConsumer<>(consumerProperties);

        Properties producerProperties = new Properties();
        producerProperties.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProperties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        this.dlqProducer = new KafkaProducer<>(producerProperties);
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            throw new IllegalStateException("anomaly consumer already started");
        }
        thread = Thread.ofPlatform()
                .name("anomaly-incident-consumer")
                .daemon(false)
                .start(this::run);
    }

    private void run() {
        consumer.subscribe(List.of(config.anomalyTopic()));
        try {
            while (running.get()) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(config.pollMs()));
                Map<TopicPartition, OffsetAndMetadata> commits = new HashMap<>();
                for (ConsumerRecord<String, String> record : records) {
                    if (!handle(record)) {
                        break;
                    }
                    commits.put(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));
                }
                if (!commits.isEmpty()) {
                    consumer.commitSync(commits);
                }
            }
        } catch (WakeupException error) {
            if (running.get()) {
                LOG.warn("anomaly consumer woke unexpectedly");
            }
        } catch (RuntimeException error) {
            LOG.error("anomaly consumer stopped after a fatal error", error);
        } finally {
            try {
                consumer.close(Duration.ofSeconds(5));
            } catch (RuntimeException error) {
                LOG.warn("anomaly consumer close failed", error);
            }
        }
    }

    /** Returns true when the offset may be committed. */
    boolean handle(ConsumerRecord<String, String> record) {
        AnomalyIncidentProcessor.Outcome outcome = null;
        int attempts = 0;
        while (attempts < config.maxAttempts() && running.get()) {
            attempts++;
            outcome = processor.process(record.value());
            if (outcome.kind() == AnomalyIncidentProcessor.Kind.PROCESSED
                    || outcome.kind() == AnomalyIncidentProcessor.Kind.DUPLICATE
                    || outcome.kind() == AnomalyIncidentProcessor.Kind.PERMANENT) {
                break;
            }
            try {
                Thread.sleep(Math.min(2_000L, 200L * attempts));
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        if (outcome != null && (outcome.kind() == AnomalyIncidentProcessor.Kind.PROCESSED
                || outcome.kind() == AnomalyIncidentProcessor.Kind.DUPLICATE)) {
            return true;
        }
        String reason = outcome == null ? "not_processed" : outcome.detail();
        return publishDlq(record, reason, attempts);
    }

    private boolean publishDlq(ConsumerRecord<String, String> record, String reason, int attempts) {
        try {
            String original = record.value() == null ? "" : record.value();
            if (original.length() > MAX_DLQ_BYTES) {
                original = original.substring(0, MAX_DLQ_BYTES);
            }
            Map<String, Object> envelope = new java.util.LinkedHashMap<>();
            envelope.put("schema_version", 1);
            envelope.put("failed_at", Instant.now().toString());
            envelope.put("reason", reason == null ? "unknown" : reason.substring(0, Math.min(200, reason.length())));
            envelope.put("attempts", attempts);
            envelope.put("source_topic", record.topic());
            envelope.put("source_partition", record.partition());
            envelope.put("source_offset", record.offset());
            envelope.put("original", original);
            String body = mapper.writeValueAsString(envelope);
            dlqProducer.send(new ProducerRecord<>(config.dlqTopic(), record.key(), body))
                    .get(5, TimeUnit.SECONDS);
            LOG.warn("anomaly routed to DLQ offset={} attempts={} reason={}",
                    record.offset(), attempts, reason);
            return true;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception error) {
            LOG.error("anomaly DLQ handoff failed; offset remains uncommitted", error);
            return false;
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        running.set(false);
        consumer.wakeup();
        Thread current = thread;
        if (current != null) {
            try {
                current.join(10_000);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        }
        dlqProducer.close(Duration.ofSeconds(5));
    }
}
