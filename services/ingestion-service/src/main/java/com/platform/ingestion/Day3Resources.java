package com.platform.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.Day3Config;
import com.platform.ingestion.persistence.Database;
import com.platform.ingestion.persistence.IncidentCircuitBreakerSnapshot;
import com.platform.ingestion.persistence.JdbcEventProcessor;
import com.platform.ingestion.ratelimit.NoopRateLimiter;
import com.platform.ingestion.ratelimit.RateLimiter;
import com.platform.ingestion.ratelimit.RedisSlidingWindowRateLimiter;
import com.platform.ingestion.worker.EventProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Owns Day 3 dependencies and the Day 4 incident breaker snapshot for one
 * process. The ingestion runtime closes this after HTTP handlers stop and
 * workers drain, so neither a Hikari connection nor a Jedis connection is
 * closed while it can still be in use.
 */
public final class Day3Resources implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(Day3Resources.class);

    private final Database database;
    private final RateLimiter rateLimiter;
    private final EventProcessor eventProcessor;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private Day3Resources(
            Database database, RateLimiter rateLimiter, EventProcessor eventProcessor) {
        this.database = database;
        this.rateLimiter = rateLimiter;
        this.eventProcessor = eventProcessor;
    }

    public static Day3Resources open(
            Day3Config config, ObjectMapper mapper, EventProcessor fallbackProcessor) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        Objects.requireNonNull(fallbackProcessor, "fallbackProcessor must not be null");

        Database database = null;
        RedisSlidingWindowRateLimiter redisLimiter = null;
        try {
            EventProcessor processor = fallbackProcessor;
            if (config.persistenceEnabled()) {
                database = Database.connect(config, mapper);
                processor = new JdbcEventProcessor(
                        database.events(), config.persistenceMaxAttempts());
                LOG.info("event persistence enabled: maxAttempts={}", config.persistenceMaxAttempts());
            } else {
                LOG.warn("event persistence disabled; accepted events are not durable");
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
            return new Day3Resources(database, limiter, processor);
        } catch (RuntimeException ex) {
            if (redisLimiter != null) {
                redisLimiter.close();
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
            if (database != null) {
                database.close();
            }
        }
    }
}
