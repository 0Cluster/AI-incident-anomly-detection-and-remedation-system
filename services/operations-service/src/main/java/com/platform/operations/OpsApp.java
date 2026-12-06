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
import java.time.Duration;
import java.util.Map;

/** Entry point for the local operations REST facade. */
public final class OpsApp {
    private OpsApp() {}

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("OPS_API_PORT", "7444"));
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        OpsService service = new OpsService(mapper, repository());
        OidcAuthenticator oidc = OidcAuthenticator.fromEnvironment(mapper).orElse(null);
        Tracing tracing = tracing(mapper);
        if (tracing != null) {
            Runtime.getRuntime().addShutdownHook(new Thread(tracing::close, "trace-shutdown"));
        }
        HttpServer server = new OpsHttpApi(mapper, service, oidc, tracing).createServer(port);
        server.start();
        System.out.println("operations-service listening on 127.0.0.1:" + port
                + " otlp_configured=" + (tracing != null));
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

    /**
     * Use MySQL when OPS_DB_URL is configured; otherwise the in-memory
     * repository. The JDBC adapter runs Flyway V3 before serving.
     */
    private static OperationsRepository repository() {
        String url = System.getenv("OPS_DB_URL");
        if (url == null || url.isBlank()) {
            return new InMemoryOperationsRepository();
        }
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(System.getenv("OPS_DB_USER"));
        config.setPassword(System.getenv("OPS_DB_PASSWORD"));
        config.setMaximumPoolSize(4);
        DataSource dataSource = new HikariDataSource(config);
        Flyway.configure().dataSource(dataSource)
                .locations("classpath:db/migration")
                .load().migrate();
        return new JdbcOperationsRepository(dataSource);
    }
}
