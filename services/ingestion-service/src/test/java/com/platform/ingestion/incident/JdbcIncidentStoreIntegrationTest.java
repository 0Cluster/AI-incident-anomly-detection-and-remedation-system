package com.platform.ingestion.incident;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Real MySQL test for V3 incident lifecycle migration and JDBC store. */
class JdbcIncidentStoreIntegrationTest {
    private String serverUrl;
    private String user;
    private String password;
    private String database;
    private DataSource dataSource;
    private JdbcIncidentStore store;

    @BeforeEach
    void setUp() throws Exception {
        assumeTrue("true".equalsIgnoreCase(System.getenv("OPS_IT")), "set OPS_IT=true");
        serverUrl = System.getenv("OPS_IT_DB_URL");
        user = System.getenv("OPS_IT_DB_USER");
        password = System.getenv("OPS_IT_DB_PASSWORD");
        assumeTrue(serverUrl != null && user != null, "OPS_IT_DB_URL and OPS_IT_DB_USER required");
        database = "incident_v3_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        try (Connection connection = DriverManager.getConnection(serverUrl, user, password);
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
        }
        int query = serverUrl.indexOf('?');
        String base = query < 0 ? serverUrl : serverUrl.substring(0, query);
        String suffix = query < 0 ? "" : serverUrl.substring(query);
        base = base.substring(0, base.lastIndexOf('/') + 1);
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(base + database + suffix);
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(4);
        dataSource = new HikariDataSource(config);
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").load().migrate();
        store = new JdbcIncidentStore(dataSource);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (dataSource instanceof HikariDataSource hikari) {
            hikari.close();
        }
        if (database != null && serverUrl != null) {
            try (Connection connection = DriverManager.getConnection(serverUrl, user, password);
                 Statement statement = connection.createStatement()) {
                statement.execute("DROP DATABASE IF EXISTS " + database);
            }
        }
    }

    private IncidentView view(String id, String dedupe) {
        Instant now = Instant.now();
        return new IncidentView(
                "tenant-a", id, "checkout-api", IncidentStatus.OPEN,
                "Elevated errors", "SEV2", "system", dedupe, "metrics:1",
                0, now, now, null);
    }

    @Test
    void lifecycleDeduplicationTimelineAndTenantIsolationSurviveMysql() {
        IncidentView created = store.create(view("inc-1", "anomaly-1"));
        assertThat(created.incidentId()).isEqualTo("inc-1");
        assertThat(created.version()).isZero();

        // Same dedupe key returns the durable row, even with different content.
        IncidentView replay = store.create(new IncidentView(
                "tenant-a", "inc-other", "other", IncidentStatus.OPEN,
                "Different", "SEV4", "system", "anomaly-1", null,
                0, Instant.now(), Instant.now(), null));
        assertThat(replay.incidentId()).isEqualTo("inc-1");

        IncidentView acked = store.transition(
                "tenant-a", "inc-1", IncidentStatus.ACKNOWLEDGED, "operator-1", "ack", 0,
                Instant.now()).orElseThrow();
        assertThat(acked.version()).isEqualTo(1);
        assertThat(acked.ownerId()).isEqualTo("operator-1");

        assertThat(store.transition(
                "tenant-a", "inc-1", IncidentStatus.INVESTIGATING, "operator-1", "stale", 0,
                Instant.now())).isEmpty();

        IncidentView resolved = store.transition(
                "tenant-a", "inc-1", IncidentStatus.RESOLVED, "operator-2", "verification:1", 1,
                Instant.now()).orElseThrow();
        assertThat(resolved.status()).isEqualTo(IncidentStatus.RESOLVED);
        assertThat(resolved.resolvedAt()).isNotNull();

        IncidentView stored = store.get("tenant-a", "inc-1").orElseThrow();
        assertThat(stored.status()).isEqualTo(IncidentStatus.RESOLVED);
        assertThat(stored.version()).isEqualTo(2L);
        assertThat(stored.ownerId()).isEqualTo("operator-2");
        assertThat(store.get("tenant-b", "inc-1")).isEmpty();
        assertThat(store.list("tenant-a", IncidentStatus.RESOLVED, 10, 0)).hasSize(1);
        assertThat(store.list("tenant-b", null, 10, 0)).isEmpty();
        var events = store.timeline("tenant-a", "inc-1", 10);
        assertThat(events).extracting(com.platform.ingestion.incident.IncidentEvent::eventType)
                .contains("created", "transition");
        assertThat(events).hasSizeGreaterThanOrEqualTo(3);
    }
}
