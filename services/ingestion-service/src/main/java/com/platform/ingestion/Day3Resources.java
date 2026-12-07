package com.platform.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.Day3Config;
import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.config.KafkaConfig;
import com.platform.ingestion.config.KafkaConsumerConfig;
import com.platform.ingestion.consumer.BoundedWorkerDispatcher;
import com.platform.ingestion.consumer.ConsumerMetrics;
import com.platform.ingestion.consumer.ConsumerMetricsSnapshot;
import com.platform.ingestion.consumer.ConsumerRecordProcessor;
import com.platform.ingestion.consumer.EventDecoder;
import com.platform.ingestion.consumer.HandoffRecordFactory;
import com.platform.ingestion.consumer.KafkaConsumerClient;
import com.platform.ingestion.consumer.KafkaConsumerLoop;
import com.platform.ingestion.consumer.KafkaHandoffPublisher;
import com.platform.ingestion.kafka.KafkaEventProcessor;
import com.platform.ingestion.kafka.KafkaProducerWrapper;
import com.platform.ingestion.persistence.Database;
import com.platform.ingestion.persistence.IncidentCircuitBreakerSnapshot;
import com.platform.ingestion.persistence.JdbcDurableEventStore;
import com.platform.ingestion.persistence.JdbcEventProcessor;
import com.platform.ingestion.service.DurableEventStore;
import com.platform.ingestion.ratelimit.NoopRateLimiter;
import com.platform.ingestion.ratelimit.RateLimiter;
import com.platform.ingestion.ratelimit.RedisSlidingWindowRateLimiter;
import com.platform.ingestion.worker.CompositeEventProcessor;
import com.platform.ingestion.worker.EventProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Owns Day 3 dependencies, the Day 4 incident breaker snapshot, the Day 5 raw
 * Kafka producer, and the Day 6 consumer/handoff producer for one process. The
 * ingestion runtime closes this after HTTP handlers stop and workers drain, so
 * no Hikari connection, Jedis connection, consumer, or producer is closed while
 * it can still be in use.
 */
public final class Day3Resources implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(Day3Resources.class);

    private final Database database;
    private final RateLimiter rateLimiter;
    private final KafkaProducerWrapper kafkaProducer;
    private final KafkaHandoffPublisher handoffPublisher;
    private final KafkaConsumerLoop consumerLoop;
    private final EventProcessor eventProcessor;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private Day3Resources(
            Database database,
            RateLimiter rateLimiter,
            KafkaProducerWrapper kafkaProducer,
            KafkaHandoffPublisher handoffPublisher,
            KafkaConsumerLoop consumerLoop,
            EventProcessor eventProcessor) {
        this.database = database;
        this.rateLimiter = rateLimiter;
        this.kafkaProducer = kafkaProducer;
        this.handoffPublisher = handoffPublisher;
        this.consumerLoop = consumerLoop;
        this.eventProcessor = eventProcessor;
    }

    public static Day3Resources open(
            IngestionConfig ingestionConfig,
            Day3Config config,
            KafkaConfig kafkaConfig,
            KafkaConsumerConfig consumerConfig,
            ObjectMapper mapper,
            EventProcessor fallbackProcessor) {
        Objects.requireNonNull(ingestionConfig, "ingestionConfig must not be null");
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(kafkaConfig, "kafkaConfig must not be null");
        Objects.requireNonNull(consumerConfig, "consumerConfig must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        Objects.requireNonNull(fallbackProcessor, "fallbackProcessor must not be null");

        Database database = null;
        RedisSlidingWindowRateLimiter redisLimiter = null;
        KafkaProducerWrapper kafkaProducer = null;
        KafkaHandoffPublisher handoffPublisher = null;
        KafkaConsumerLoop consumerLoop = null;
        ConsumerMetrics consumerMetrics = null;
        try {
            EventProcessor persistenceProcessor = fallbackProcessor;
            EventProcessor processor = fallbackProcessor;
            boolean persistenceActive = config.persistenceEnabled();
            if (persistenceActive) {
                database = Database.connect(config, mapper);
                persistenceProcessor = new JdbcEventProcessor(
                        database.events(), config.persistenceMaxAttempts());
                processor = persistenceProcessor;
                LOG.info("event persistence enabled: maxAttempts={}", config.persistenceMaxAttempts());
            } else {
                LOG.warn("event persistence disabled; accepted events are not durable");
            }

            if (kafkaConfig.enabled()) {
                kafkaProducer = new KafkaProducerWrapper(kafkaConfig, mapper);
                EventProcessor kafkaProcessor = new KafkaEventProcessor(
                        kafkaProducer, Duration.ofMillis(kafkaConfig.publishTimeoutMs()));
                processor = persistenceActive
                        ? new CompositeEventProcessor(List.of(processor, kafkaProcessor))
                        : kafkaProcessor;
                LOG.info("kafka publishing enabled: bootstrapServers={} topic={} clientId={} "
                                + "publishTimeoutMs={} closeTimeoutMs={}",
                        kafkaConfig.bootstrapServers(), kafkaConfig.topic(),
                        kafkaConfig.clientId(), kafkaConfig.publishTimeoutMs(),
                        kafkaConfig.closeTimeoutMs());
            } else {
                LOG.warn("kafka publishing disabled; events are not sent to a broker");
            }

            RateLimiter limiter = NoopRateLimiter.INSTANCE;
            if (config.rateLimitEnabled()) {
                redisLimiter = new RedisSlidingWindowRateLimiter(
                        config.redisHost(),
                        config.redisPort(),
                        config.redisPassword(),
                        config.redisDatabase(),
                        config.redisTimeoutMs(),
                        "ingestion:ratelimit",
                        config.rateLimitWindowMs(),
                        config.rateLimitQuota(),
                        config.rateLimitFailOpen());
                limiter = redisLimiter;
                LOG.info("rate limiter enabled: host={} port={} database={} windowMs={} quota={} "
                                + "failOpen={}",
                        config.redisHost(), config.redisPort(), config.redisDatabase(),
                        config.rateLimitWindowMs(), config.rateLimitQuota(),
                        config.rateLimitFailOpen());
            } else {
                LOG.warn("rate limiter disabled; no per-source Redis quota is enforced");
            }

            if (consumerConfig.enabled()) {
                if (!persistenceActive) {
                    LOG.warn("kafka consumer disabled because persistence is disabled");
                } else if (!kafkaConfig.enabled()) {
                    LOG.warn("kafka consumer disabled because Kafka is disabled");
                } else {
                    handoffPublisher = new KafkaHandoffPublisher(kafkaConfig);
                    consumerMetrics = new ConsumerMetrics();
                    EventDecoder decoder = new EventDecoder(
                            mapper,
                            consumerConfig.maxRecordBytes(),
                            ingestionConfig.maxPayloadBytes(),
                            ingestionConfig.maxPayloadDepth());
                    HandoffRecordFactory handoffFactory = new HandoffRecordFactory(
                            mapper, consumerConfig);
                    ConsumerRecordProcessor recordProcessor = new ConsumerRecordProcessor(
                            decoder,
                            persistenceProcessor,
                            handoffPublisher,
                            handoffFactory,
                            consumerMetrics,
                            Duration.ofMillis(kafkaConfig.publishTimeoutMs()));
                    BoundedWorkerDispatcher dispatcher = new BoundedWorkerDispatcher(
                            consumerConfig.workerCount(),
                            consumerConfig.dispatchQueueCapacity());
                    KafkaConsumerClient consumerClient = new KafkaConsumerClient(
                            kafkaConfig, consumerConfig);
                    consumerLoop = new KafkaConsumerLoop(
                            consumerClient,
                            recordProcessor,
                            dispatcher,
                            kafkaConfig,
                            consumerConfig,
                            consumerMetrics);
                    consumerLoop.start();
                    LOG.info("kafka consumer enabled: bootstrapServers={} groupId={} rawTopic={} "
                                    + "retryTopic={} dlqTopic={} maxPollRecords={} "
                                    + "maxPollIntervalMs={} workers={}",
                            kafkaConfig.bootstrapServers(),
                            consumerConfig.groupId(),
                            consumerConfig.rawTopic(),
                            consumerConfig.retryTopic(),
                            consumerConfig.dlqTopic(),
                            consumerConfig.maxPollRecords(),
                            consumerConfig.maxPollIntervalMs(),
                            consumerConfig.workerCount());
                }
            } else {
                LOG.warn("kafka consumer disabled");
            }

            return new Day3Resources(
                    database,
                    limiter,
                    kafkaProducer,
                    handoffPublisher,
                    consumerLoop,
                    processor);
        } catch (RuntimeException ex) {
            if (consumerLoop != null) {
                try {
                    consumerLoop.close();
                } catch (RuntimeException closeFailure) {
                    ex.addSuppressed(closeFailure);
                }
            }
            if (handoffPublisher != null) {
                try {
                    handoffPublisher.close();
                } catch (RuntimeException closeFailure) {
                    ex.addSuppressed(closeFailure);
                }
            }
            if (redisLimiter != null) {
                redisLimiter.close();
            }
            if (kafkaProducer != null) {
                try {
                    kafkaProducer.close();
                } catch (RuntimeException closeFailure) {
                    ex.addSuppressed(closeFailure);
                }
            }
            if (database != null) {
                database.close();
            }
            throw ex;
        }
    }

    public Database database() {
        return database;
    }

    /**
     * Durable admission when persistence is configured. A 202 response then
     * means the event was written to MySQL before acknowledgement; otherwise
     * 202 is only queue admission.
     */
    public DurableEventStore durableEventStore() {
        return database == null
                ? DurableEventStore.none()
                : new JdbcDurableEventStore(database.events());
    }

    public RateLimiter rateLimiter() {
        return rateLimiter;
    }

    public EventProcessor eventProcessor() {
        return eventProcessor;
    }

    /**
     * Null when persistence is disabled. The supplier is evaluated per health
     * request so the snapshot reflects the current breaker state.
     */
    public Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreakerSnapshotSupplier() {
        return database == null ? null : database::incidentCircuitBreakerSnapshot;
    }

    /**
     * Null when the consumer is disabled. The supplier only reads cached
     * process-local metrics; it never calls a KafkaConsumer API from the health
     * request thread.
     */
    public Supplier<ConsumerMetricsSnapshot> consumerMetricsSupplier() {
        return consumerLoop == null ? null : consumerLoop::snapshot;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            if (consumerLoop != null) {
                consumerLoop.close();
                LOG.info("kafka consumer closed");
            }
        } catch (RuntimeException ex) {
            LOG.warn("kafka consumer close failed: {}", ex.toString());
        } finally {
            try {
                if (rateLimiter instanceof AutoCloseable closeable) {
                    closeable.close();
                    LOG.info("rate limiter closed");
                }
            } catch (Exception ex) {
                LOG.warn("rate limiter close failed: {}", ex.toString());
            } finally {
                try {
                    if (handoffPublisher != null) {
                        handoffPublisher.close();
                    }
                } catch (RuntimeException ex) {
                    LOG.warn("kafka handoff producer close failed: {}", ex.toString());
                } finally {
                    try {
                        if (kafkaProducer != null) {
                            kafkaProducer.close();
                        }
                    } catch (RuntimeException ex) {
                        LOG.warn("kafka producer close failed: {}", ex.toString());
                    } finally {
                        if (database != null) {
                            database.close();
                        }
                    }
                }
            }
        }
    }
}
