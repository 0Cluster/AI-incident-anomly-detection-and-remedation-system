package com.platform.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.Day3Config;
import com.platform.ingestion.config.KafkaConfig;
import com.platform.ingestion.kafka.KafkaEventProcessor;
import com.platform.ingestion.kafka.KafkaProducerWrapper;
import com.platform.ingestion.persistence.Database;
import com.platform.ingestion.persistence.IncidentCircuitBreakerSnapshot;
import com.platform.ingestion.persistence.JdbcEventProcessor;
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
 * Owns Day 3 dependencies, the Day 4 incident breaker snapshot, and the Day 5
 * Kafka producer for one process. The ingestion runtime closes this after HTTP
 * handlers stop and workers drain, so no Hikari connection, Jedis connection,
 * or producer is closed while it can still be in use.
 */
public final class Day3Resources implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(Day3Resources.class);

    private final Database database;
    private final RateLimiter rateLimiter;
    private final KafkaProducerWrapper kafkaProducer;
    private final EventProcessor eventProcessor;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private Day3Resources(
            Database database,
            RateLimiter rateLimiter,
            KafkaProducerWrapper kafkaProducer,
            EventProcessor eventProcessor) {
        this.database = database;
        this.rateLimiter = rateLimiter;
        this.kafkaProducer = kafkaProducer;
        this.eventProcessor = eventProcessor;
    }

    public static Day3Resources open(
            Day3Config config,
            KafkaConfig kafkaConfig,
            ObjectMapper mapper,
            EventProcessor fallbackProcessor) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(kafkaConfig, "kafkaConfig must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        Objects.requireNonNull(fallbackProcessor, "fallbackProcessor must not be null");

        Database database = null;
        RedisSlidingWindowRateLimiter redisLimiter = null;
        KafkaProducerWrapper kafkaProducer = null;
        try {
            EventProcessor processor = fallbackProcessor;
            boolean persistenceActive = config.persistenceEnabled();
            if (persistenceActive) {
                database = Database.connect(config, mapper);
                processor = new JdbcEventProcessor(
                        database.events(), config.persistenceMaxAttempts());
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
            return new Day3Resources(database, limiter, kafkaProducer, processor);
        } catch (RuntimeException ex) {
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

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            if (rateLimiter instanceof AutoCloseable closeable) {
                closeable.close();
                LOG.info("rate limiter closed");
            }
        } catch (Exception ex) {
            LOG.warn("rate limiter close failed: {}", ex.toString());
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
