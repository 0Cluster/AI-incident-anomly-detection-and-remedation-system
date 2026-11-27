package com.platform.ingestion.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.Day3Config;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One owned Hikari pool and the repositories that use it. Flyway applies the
 * tracked migration before the pool is handed to the runtime. {@link #close()}
 * is idempotent and is called by the ingestion runtime after workers stop.
 */
public final class Database implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(Database.class);

    private final HikariDataSource dataSource;
    private final JdbcEventRepository events;
    private final JdbcIncidentRepository incidents;
    private final IncidentCircuitBreaker incidentCircuitBreaker;
    private final IncidentWriter incidentWriter;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private Database(HikariDataSource dataSource, ObjectMapper mapper) {
        this.dataSource = dataSource;
        this.events = new JdbcEventRepository(dataSource, mapper);
        this.incidents = new JdbcIncidentRepository(dataSource);
        this.incidentCircuitBreaker = new IncidentCircuitBreaker(
                IncidentResilienceConfig.production());
        this.incidentWriter = new ResilientIncidentWriter(
                new JdbcIncidentWriter(dataSource, incidents), incidentCircuitBreaker);
    }

    public static Database connect(Day3Config config, ObjectMapper mapper) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        if (!config.persistenceEnabled()) {
            throw new IllegalStateException("Persistence is disabled");
        }

        HikariConfig hikari = new HikariConfig();
        hikari.setPoolName("ingestion-mysql");
        hikari.setJdbcUrl(config.jdbcUrl());
        hikari.setUsername(config.jdbcUser());
        hikari.setPassword(config.jdbcPassword());
        hikari.setMaximumPoolSize(config.dbPoolSize());
        hikari.setMinimumIdle(1);
        hikari.setConnectionTimeout(config.dbConnectionTimeoutMs());
        hikari.setValidationTimeout(Math.max(250, Math.min(1_000, config.dbConnectionTimeoutMs())));
        hikari.setAutoCommit(true);
        hikari.setConnectionInitSql("SET time_zone = '+00:00'");
        hikari.setInitializationFailTimeout(1);
        hikari.addDataSourceProperty("connectTimeout", (int) config.dbConnectionTimeoutMs());

        HikariDataSource dataSource = new HikariDataSource(hikari);
        try {
            Flyway flyway = Flyway.configure()
                    .dataSource(dataSource)
                    .locations("classpath:db/migration")
                    .load();
            flyway.migrate();
            try (Connection connection = dataSource.getConnection()) {
                LOG.info("database ready: product={} version={} poolSize={} connectionTimeoutMs={}",
                        connection.getMetaData().getDatabaseProductName(),
                        connection.getMetaData().getDatabaseProductVersion(),
                        config.dbPoolSize(), config.dbConnectionTimeoutMs());
            }
            LOG.info("incident write circuit breaker: failureRate={}% slowCallMs={} "
                            + "slowRate={}% window={} minCalls={} openWaitMs={} halfOpenCalls={}",
                    IncidentResilienceConfig.PRODUCTION_FAILURE_RATE_THRESHOLD,
                    IncidentResilienceConfig.PRODUCTION_SLOW_CALL_DURATION.toMillis(),
                    IncidentResilienceConfig.PRODUCTION_SLOW_CALL_RATE_THRESHOLD,
                    IncidentResilienceConfig.PRODUCTION_SLIDING_WINDOW_SIZE,
                    IncidentResilienceConfig.PRODUCTION_MINIMUM_NUMBER_OF_CALLS,
                    IncidentResilienceConfig.PRODUCTION_WAIT_DURATION_IN_OPEN_STATE.toMillis(),
                    IncidentResilienceConfig.PRODUCTION_PERMITTED_CALLS_IN_HALF_OPEN);
            return new Database(dataSource, mapper);
        } catch (SQLException | RuntimeException ex) {
            dataSource.close();
            throw new IllegalStateException("Could not initialize MySQL", ex);
        }
    }

    public DataSource dataSource() {
        return dataSource;
    }

    public JdbcEventRepository events() {
        return events;
    }

    public JdbcIncidentRepository incidents() {
        return incidents;
    }

    /**
     * The only mutating incident path. It enforces the fencing epoch, the
     * optimistic version, and the transaction containing the audit row, and it
     * is wrapped by the Resilience4j write circuit breaker.
     */
    public IncidentWriter incidentWriter() {
        return incidentWriter;
    }

    public IncidentCircuitBreakerSnapshot incidentCircuitBreakerSnapshot() {
        return incidentCircuitBreaker.snapshot();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            dataSource.close();
            LOG.info("database pool closed");
        }
    }
}
