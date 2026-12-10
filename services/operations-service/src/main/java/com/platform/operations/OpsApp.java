package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.platform.operations.trace.OtlpHttpTraceExporter;
import com.platform.operations.trace.Tracing;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Entry point for the local operations REST facade. */
public final class OpsApp {
    private OpsApp() {}

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("OPS_API_PORT", "7444"));
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        // One bounded pool shared by the operations and V4 metadata adapters.
        DataSource dataSource = dataSource();
        OperationsRepository operations = repository(dataSource);
        OpsService service = new OpsService(mapper, operations);
        OidcAuthenticator oidc = OidcAuthenticator.fromEnvironment(mapper).orElse(null);
        Tracing tracing = tracing(mapper);
        if (tracing != null) {
            Runtime.getRuntime().addShutdownHook(new Thread(tracing::close, "trace-shutdown"));
        }
        ServiceMetadataRepository metadata = metadataRepository(dataSource);
        InvestigationClient investigations = InvestigationClient.fromEnvironment();
        int rate = Integer.parseInt(System.getenv().getOrDefault("OPS_RATE_LIMIT_PER_MINUTE", "600"));
        int burst = Integer.parseInt(System.getenv().getOrDefault("OPS_RATE_LIMIT_BURST", "60"));
        startRetention(metadata);
        startOutboxRelay(dataSource);
        OperatorSession sessions = sessions(mapper);
        IncidentClient incidents = IncidentClient.fromEnvironment();
        HttpServer server =
                new OpsHttpApi(
                                mapper,
                                service,
                                oidc,
                                tracing,
                                metadata,
                                sessions,
                                new TenantRateLimiter(
                                        new TenantRateLimiter.Config(rate, burst)),
                                new OpsMetrics(),
                                investigations,
                                incidents)
                        .createServer(port);
        server.start();
        System.out.println("operations-service listening on 127.0.0.1:" + port
                + " otlp_configured=" + (tracing != null));
    }

    /**
     * Browser login is opt-in and needs its own id-token audience (the OIDC
     * client id), so it builds a second verifier from the same issuer/JWKS.
     */
    private static OperatorSession sessions(ObjectMapper mapper) {
        if (System.getenv("OPS_OIDC_AUTHORIZATION_URL") == null) {
            return null;
        }
        String issuer = System.getenv("OPS_OIDC_ISSUER");
        String jwks = System.getenv("OPS_OIDC_JWKS_URL");
        String clientId = System.getenv("OPS_OIDC_CLIENT_ID");
        if (issuer == null || jwks == null || clientId == null) {
            throw new IllegalArgumentException(
                    "OIDC login requires OPS_OIDC_ISSUER, OPS_OIDC_JWKS_URL, and OPS_OIDC_CLIENT_ID");
        }
        OidcAuthenticator idTokens = new OidcAuthenticator(
                new OidcAuthenticator.Config(
                        issuer.trim(), clientId.trim(), jwks.trim(), "tenant_id", 30, 300, false),
                mapper,
                new OidcAuthenticator.HttpJwksTransport(),
                Clock.systemUTC());
        return OperatorSession.fromEnvironment(mapper, idTokens).orElse(null);
    }

    /**
     * Enable OTLP/HTTP trace export only when OPS_OTLP_ENDPOINT is set. The
     * exporter is bounded, retried, and failure-isolated; it never blocks a
     * request on the network.
     */
    private static Tracing tracing(ObjectMapper mapper) {
        String endpoint = System.getenv("OPS_OTLP_ENDPOINT");
        if (endpoint == null || endpoint.isBlank()) {
            return null;
        }
        return new Tracing(new OtlpHttpTraceExporter(
                mapper,
                endpoint.trim(),
                "operations-service",
                Map.of(),
                Duration.ofSeconds(2),
                2,
                50,
                32));
    }

    /** V4 metadata uses the same MySQL pool when configured, else memory. */
    private static ServiceMetadataRepository metadataRepository(DataSource dataSource) {
        return dataSource == null
                ? new InMemoryServiceMetadataRepository()
                : new JdbcServiceMetadataRepository(dataSource);
    }

    /**
     * Bounded retention: every hour remove history older than seven days, at
     * most a fixed number of rows per pass. The daemon thread never blocks JVM
     * exit and a failure is logged once per pass, not retried in a loop.
     */
    private static void startRetention(ServiceMetadataRepository repository) {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "service-metadata-retention");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                repository.pruneHistory(
                        Instant.now().minus(Duration.ofDays(7)),
                        ServiceMetadataRepository.MAX_QUERY_LIMIT);
            } catch (RuntimeException error) {
                System.err.println("service metadata retention failed: "
                        + error.getClass().getSimpleName());
            }
        }, 1, 60, TimeUnit.MINUTES);
    }

    /**
     * Opt-in publish loop for the MySQL outbox. It is disabled by default so
     * the local facade runs without a broker. Publishing is at-least-once; the
     * execution plane deduplicates on the stable job id.
     */
    private static void startOutboxRelay(DataSource dataSource) {
        if (!"1".equals(System.getenv("OPS_OUTBOX_ENABLED"))) {
            return;
        }
        if (dataSource == null) {
            throw new IllegalStateException("OPS_OUTBOX_ENABLED requires OPS_DB_URL");
        }
        String bootstrap = System.getenv("OPS_KAFKA_BOOTSTRAP");
        if (bootstrap == null || bootstrap.isBlank()) {
            throw new IllegalStateException("OPS_OUTBOX_ENABLED requires OPS_KAFKA_BOOTSTRAP");
        }
        KafkaOutboxPublisher publisher =
                new KafkaOutboxPublisher(bootstrap.trim(), "operations-outbox");
        OutboxRelay relay = new OutboxRelay(dataSource, publisher);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "operations-outbox-relay");
            thread.setDaemon(true);
            return thread;
        });
        Runtime.getRuntime().addShutdownHook(new Thread(publisher::close, "outbox-shutdown"));
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                relay.relayOnce(100);
            } catch (Exception error) {
                System.err.println("operations outbox relay failed: "
                        + error.getClass().getSimpleName());
            }
        }, 1, 1, TimeUnit.SECONDS);
    }

    private static DataSource dataSource() {
        String url = System.getenv("OPS_DB_URL");
        if (url == null || url.isBlank()) {
            return null;
        }
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(System.getenv("OPS_DB_USER"));
        config.setPassword(System.getenv("OPS_DB_PASSWORD"));
        config.setMaximumPoolSize(4);
        return new HikariDataSource(config);
    }

    /**
     * Use MySQL when OPS_DB_URL is configured; otherwise the in-memory
     * repository. The JDBC adapter runs all Flyway migrations before serving.
     */
    private static OperationsRepository repository(DataSource dataSource) {
        if (dataSource == null) {
            return new InMemoryOperationsRepository();
        }
        Flyway.configure().dataSource(dataSource)
                .locations("classpath:db/migration")
                .load().migrate();
        return new JdbcOperationsRepository(dataSource);
    }
}
