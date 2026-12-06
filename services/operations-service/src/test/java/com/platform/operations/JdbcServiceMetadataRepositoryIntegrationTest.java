package com.platform.operations;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * MySQL integration test for V4 service metadata. Skipped unless OPS_IT=true
 * and the connection variables are present. It creates a uniquely named
 * disposable database and drops it afterwards.
 */
class JdbcServiceMetadataRepositoryIntegrationTest {
    private static final Instant NOW = Instant.parse("2026-12-06T10:00:00Z");

    private DataSource dataSource;
    private String serverUrl;
    private String user;
    private String password;
    private String database;

    @BeforeEach
    void setUp() throws Exception {
        assumeTrue("true".equalsIgnoreCase(System.getenv("OPS_IT")), "set OPS_IT=true");
        serverUrl = System.getenv("OPS_IT_DB_URL");
        user = System.getenv("OPS_IT_DB_USER");
        password = System.getenv("OPS_IT_DB_PASSWORD");
        assumeTrue(serverUrl != null && user != null, "OPS_IT_DB_URL and OPS_IT_DB_USER required");
        database = "ops_v4_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        try (Connection connection = DriverManager.getConnection(serverUrl, user, password);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
        }
        int query = serverUrl.indexOf('?');
        String base = query < 0 ? serverUrl : serverUrl.substring(0, query);
        String suffix = query < 0 ? "" : serverUrl.substring(query);
        base = base.substring(0, base.lastIndexOf('/') + 1);
        String url = base + database + suffix;
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(4);
        dataSource = new HikariDataSource(config);
        Flyway.configure().dataSource(dataSource)
                .locations("classpath:db/migration")
                .load().migrate();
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

    private static ServiceModel.ManagedService service(String tenant, String id) {
        return new ServiceModel.ManagedService(tenant, id, "host-1", "systemd",
                "Worker " + id, "running", NOW, NOW);
    }

    private static ServiceModel.AnomalyEvent anomaly(
            String tenant, String service, String id, Instant at) {
        return new ServiceModel.AnomalyEvent(id.repeat(64).substring(0, 64), tenant, service,
                "inst-1", "cpu.percent", 90.0, 2.0, 12.5, "critical", "ewma_median_mad", 32,
                "svc-anomaly-v1", at);
    }

    @Test
    void metadataRoundTripsTenantScopedAndHistoryIsPrunable() {
        JdbcServiceMetadataRepository repository = new JdbcServiceMetadataRepository(dataSource);
        repository.upsertService(service("tenant-a", "unit:worker"));
        repository.upsertService(service("tenant-b", "unit:other"));
        repository.upsertInstance(new ServiceModel.ServiceInstance("tenant-a", "unit:worker",
                "inst-1", 42, "running", NOW, NOW));
        repository.recordHealth(new ServiceModel.HealthCheck("tenant-a", "unit:worker", "tcp",
                "up", 0, "", NOW));
        repository.recordDiscoveryEvent(new ServiceModel.DiscoveryEvent("tenant-a",
                "unit:worker", "inst-1", "started", "detail", NOW));
        repository.recordAnomaly(anomaly("tenant-a", "unit:worker", "a", NOW));
        repository.recordAnomaly(anomaly("tenant-a", "unit:worker", "b", NOW.plusSeconds(5)));
        repository.upsertService(service("tenant-b", "unit:worker"));
        repository.recordAnomaly(anomaly("tenant-b", "unit:worker", "c", NOW));

        // Duplicate anomaly id is idempotent.
        repository.recordAnomaly(anomaly("tenant-a", "unit:worker", "a", NOW));

        assertThat(repository.services("tenant-a"))
                .extracting(ServiceModel.ManagedService::serviceId)
                .containsExactly("unit:worker");
        ServiceModel.ServiceDetail detail = repository.service("tenant-a", "unit:worker");
        assertThat(detail.instances()).hasSize(1);
        assertThat(detail.health()).extracting(ServiceModel.HealthCheck::checkId)
                .containsExactly("tcp");
        assertThat(detail.recentAnomalies()).extracting(ServiceModel.AnomalyEvent::anomalyId)
                .containsExactly("b".repeat(64), "a".repeat(64));
        assertThat(repository.service("tenant-b", "unit:worker").recentAnomalies())
                .extracting(ServiceModel.AnomalyEvent::anomalyId)
                .containsExactly("c".repeat(64));
        assertThat(repository.service("tenant-a", "missing")).isNull();

        // Upsert preserves created_at but advances updated_at.
        Instant later = NOW.plusSeconds(60);
        repository.upsertService(new ServiceModel.ManagedService("tenant-a", "unit:worker",
                "host-1", "systemd", "Renamed", "degraded", later, later));
        ServiceModel.ManagedService stored = repository.services("tenant-a").get(0);
        assertThat(stored.createdAt()).isEqualTo(NOW);
        assertThat(stored.updatedAt()).isEqualTo(later);

        // Rules and detector configs keep versions and read the highest.
        repository.upsertRule(new ServiceModel.DetectionRule("tenant-a", "cpu-high", 1,
                "cpu.percent", 70.0, false, NOW));
        repository.upsertRule(new ServiceModel.DetectionRule("tenant-a", "cpu-high", 2,
                "cpu.percent", 80.0, true, NOW));
        assertThat(repository.rules("tenant-a")).extracting(ServiceModel.DetectionRule::version)
                .containsExactly(1, 2);
        repository.upsertDetectorConfig(new ServiceModel.DetectorConfig("tenant-a", "svc", 1,
                32, 0.3, 4.0, 8, 300, NOW));
        repository.upsertDetectorConfig(new ServiceModel.DetectorConfig("tenant-a", "svc", 2,
                64, 0.4, 5.0, 16, 600, NOW));
        assertThat(repository.detectorConfig("tenant-a", "svc").version()).isEqualTo(2);
        assertThat(repository.detectorConfig("tenant-b", "svc")).isNull();

        // Three anomaly rows and one discovery event are older than this.
        assertThat(repository.pruneHistory(NOW.plusSeconds(10), 10)).isEqualTo(4);
        assertThat(repository.pruneHistory(NOW.plusSeconds(10), 10)).isZero();
    }

    @Test
    void perTenantBoundsEvictOldestRows() throws Exception {
        JdbcServiceMetadataRepository repository = new JdbcServiceMetadataRepository(dataSource);
        // Rules are bounded per tenant; the adapter trims after each insert.
        for (int index = 0; index < ServiceMetadataRepository.MAX_RULES + 5; index++) {
            repository.upsertRule(new ServiceModel.DetectionRule("tenant-a",
                    String.format("rule-%05d", index), 1, "cpu.percent", 1.0, true, NOW));
        }
        // Reads are capped at MAX_QUERY_LIMIT even when more rows exist.
        assertThat(repository.rules("tenant-a"))
                .hasSize(ServiceMetadataRepository.MAX_QUERY_LIMIT);
        // The oldest ids were evicted.
        assertThat(repository.rules("tenant-a").get(0).ruleId()).isEqualTo("rule-00005");
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(
                        "SELECT COUNT(*) FROM detection_rules WHERE tenant_id = 'tenant-a'")) {
            rows.next();
            assertThat(rows.getInt(1)).isEqualTo(ServiceMetadataRepository.MAX_RULES);
        }
    }
}
