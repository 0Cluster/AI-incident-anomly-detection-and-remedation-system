package com.platform.operations;

import com.platform.operations.ServiceModel.AnomalyEvent;
import com.platform.operations.ServiceModel.DetectionRule;
import com.platform.operations.ServiceModel.DetectorConfig;
import com.platform.operations.ServiceModel.DiscoveryEvent;
import com.platform.operations.ServiceModel.HealthCheck;
import com.platform.operations.ServiceModel.ManagedService;
import com.platform.operations.ServiceModel.ServiceDetail;
import com.platform.operations.ServiceModel.ServiceInstance;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * MySQL adapter for V4 service-observability metadata.
 *
 * <p>Every query is tenant-scoped and every list is bounded by an explicit
 * {@code LIMIT}. History inserts evict the oldest rows beyond the table bound in
 * the same statement pair, so the tables cannot grow without limit even if the
 * retention job is not running.</p>
 */
public final class JdbcServiceMetadataRepository implements ServiceMetadataRepository {
    private final DataSource dataSource;

    public JdbcServiceMetadataRepository(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    private <T> T query(Work<T> work) {
        try (Connection connection = dataSource.getConnection()) {
            return work.run(connection);
        } catch (SQLException error) {
            throw new IllegalStateException("service metadata query failed", error);
        }
    }

    @Override
    public void upsertService(ManagedService service) {
        query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO managed_services (tenant_id, service_id, host_id, kind, "
                            + "display_name, state, created_at, updated_at) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE host_id = VALUES(host_id), "
                            + "kind = VALUES(kind), display_name = VALUES(display_name), "
                            + "state = VALUES(state), updated_at = VALUES(updated_at)")) {
                statement.setString(1, service.tenantId());
                statement.setString(2, service.serviceId());
                statement.setString(3, service.hostId());
                statement.setString(4, service.kind());
                statement.setString(5, service.displayName());
                statement.setString(6, service.state());
                statement.setTimestamp(7, Timestamp.from(service.createdAt()));
                statement.setTimestamp(8, Timestamp.from(service.updatedAt()));
                statement.executeUpdate();
            }
            trim(connection, "managed_services", "tenant_id, service_id",
                    "tenant_id = ?", service.tenantId(), MAX_SERVICES);
            return null;
        });
    }

    @Override
    public void upsertInstance(ServiceInstance instance) {
        query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO service_instances (tenant_id, service_id, instance_id, pid, "
                            + "state, first_seen, last_seen) VALUES (?, ?, ?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE pid = VALUES(pid), state = VALUES(state), "
                            + "last_seen = VALUES(last_seen)")) {
                statement.setString(1, instance.tenantId());
                statement.setString(2, instance.serviceId());
                statement.setString(3, instance.instanceId());
                statement.setInt(4, instance.pid());
                statement.setString(5, instance.state());
                statement.setTimestamp(6, Timestamp.from(instance.firstSeen()));
                statement.setTimestamp(7, Timestamp.from(instance.lastSeen()));
                statement.executeUpdate();
            }
            trim(connection, "service_instances", "tenant_id, service_id, instance_id",
                    "tenant_id = ?", instance.tenantId(), MAX_INSTANCES);
            return null;
        });
    }

    @Override
    public void recordDiscoveryEvent(DiscoveryEvent event) {
        query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO service_discovery_events (tenant_id, service_id, instance_id, "
                            + "event_type, detail, observed_at) VALUES (?, ?, ?, ?, ?, ?)")) {
                statement.setString(1, event.tenantId());
                statement.setString(2, event.serviceId());
                statement.setString(3, event.instanceId());
                statement.setString(4, event.eventType());
                statement.setString(5, event.detail());
                statement.setTimestamp(6, Timestamp.from(event.observedAt()));
                statement.executeUpdate();
            }
            trim(connection, "service_discovery_events", "event_id",
                    "tenant_id = ?", event.tenantId(), MAX_DISCOVERY_EVENTS);
            return null;
        });
    }

    @Override
    public void recordHealth(HealthCheck check) {
        query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO service_health_checks (tenant_id, service_id, check_id, status, "
                            + "consecutive_failures, detail, observed_at) VALUES (?, ?, ?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE status = VALUES(status), "
                            + "consecutive_failures = VALUES(consecutive_failures), "
                            + "detail = VALUES(detail), observed_at = VALUES(observed_at)")) {
                statement.setString(1, check.tenantId());
                statement.setString(2, check.serviceId());
                statement.setString(3, check.checkId());
                statement.setString(4, check.status());
                statement.setInt(5, check.consecutiveFailures());
                statement.setString(6, check.detail());
                statement.setTimestamp(7, Timestamp.from(check.observedAt()));
                statement.executeUpdate();
            }
            trim(connection, "service_health_checks", "tenant_id, service_id, check_id",
                    "tenant_id = ?", check.tenantId(), MAX_HEALTH_CHECKS);
            return null;
        });
    }

    @Override
    public void recordAnomaly(AnomalyEvent anomaly) {
        query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO service_anomaly_events (anomaly_id, tenant_id, service_id, "
                            + "instance_id, metric_name, observed, baseline, score, severity, method, "
                            + "window_size, detector_version, observed_at) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE anomaly_id = anomaly_id")) {
                statement.setString(1, anomaly.anomalyId());
                statement.setString(2, anomaly.tenantId());
                statement.setString(3, anomaly.serviceId());
                statement.setString(4, anomaly.instanceId());
                statement.setString(5, anomaly.metricName());
                statement.setDouble(6, anomaly.observed());
                statement.setDouble(7, anomaly.baseline());
                statement.setDouble(8, anomaly.score());
                statement.setString(9, anomaly.severity());
                statement.setString(10, anomaly.method());
                statement.setInt(11, anomaly.windowSize());
                statement.setString(12, anomaly.detectorVersion());
                statement.setTimestamp(13, Timestamp.from(anomaly.observedAt()));
                statement.executeUpdate();
            }
            trim(connection, "service_anomaly_events", "anomaly_id",
                    "tenant_id = ?", anomaly.tenantId(), MAX_ANOMALIES);
            return null;
        });
    }

    @Override
    public List<ManagedService> services(String tenantId) {
        return query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT tenant_id, service_id, host_id, kind, display_name, state, "
                            + "created_at, updated_at FROM managed_services "
                            + "WHERE tenant_id = ? ORDER BY service_id LIMIT ?")) {
                statement.setString(1, tenantId);
                statement.setInt(2, MAX_QUERY_LIMIT);
                try (ResultSet rows = statement.executeQuery()) {
                    List<ManagedService> result = new ArrayList<>();
                    while (rows.next()) {
                        result.add(service(rows));
                    }
                    return result;
                }
            }
        });
    }

    @Override
    public ServiceDetail service(String tenantId, String serviceId) {
        return query(connection -> {
            ManagedService service;
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT tenant_id, service_id, host_id, kind, display_name, state, "
                            + "created_at, updated_at FROM managed_services "
                            + "WHERE tenant_id = ? AND service_id = ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, serviceId);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        return null;
                    }
                    service = service(rows);
                }
            }
            List<ServiceInstance> instances = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT tenant_id, service_id, instance_id, pid, state, first_seen, last_seen "
                            + "FROM service_instances WHERE tenant_id = ? AND service_id = ? "
                            + "ORDER BY instance_id LIMIT ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, serviceId);
                statement.setInt(3, MAX_QUERY_LIMIT);
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        instances.add(new ServiceInstance(
                                rows.getString(1), rows.getString(2), rows.getString(3),
                                rows.getInt(4), rows.getString(5),
                                instant(rows.getTimestamp(6)), instant(rows.getTimestamp(7))));
                    }
                }
            }
            List<HealthCheck> health = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT tenant_id, service_id, check_id, status, consecutive_failures, "
                            + "detail, observed_at FROM service_health_checks "
                            + "WHERE tenant_id = ? AND service_id = ? "
                            + "ORDER BY check_id LIMIT ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, serviceId);
                statement.setInt(3, MAX_QUERY_LIMIT);
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        health.add(new HealthCheck(
                                rows.getString(1), rows.getString(2), rows.getString(3),
                                rows.getString(4), rows.getInt(5), rows.getString(6),
                                instant(rows.getTimestamp(7))));
                    }
                }
            }
            return new ServiceDetail(service, instances, health,
                    anomalies(tenantId, serviceId, 20));
        });
    }

    @Override
    public List<AnomalyEvent> anomalies(String tenantId, String serviceId, int limit) {
        int bounded = Math.max(1, Math.min(limit, MAX_QUERY_LIMIT));
        return query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT anomaly_id, tenant_id, service_id, instance_id, metric_name, "
                            + "observed, baseline, score, severity, method, window_size, "
                            + "detector_version, observed_at FROM service_anomaly_events "
                            + "WHERE tenant_id = ? AND service_id = ? "
                            + "ORDER BY observed_at DESC LIMIT ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, serviceId);
                statement.setInt(3, bounded);
                try (ResultSet rows = statement.executeQuery()) {
                    List<AnomalyEvent> result = new ArrayList<>();
                    while (rows.next()) {
                        result.add(anomaly(rows));
                    }
                    return result;
                }
            }
        });
    }

    @Override
    public void upsertRule(DetectionRule rule) {
        query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO detection_rules (tenant_id, rule_id, version, metric_name, "
                            + "threshold, enabled, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE metric_name = VALUES(metric_name), "
                            + "threshold = VALUES(threshold), enabled = VALUES(enabled), "
                            + "updated_at = VALUES(updated_at)")) {
                statement.setString(1, rule.tenantId());
                statement.setString(2, rule.ruleId());
                statement.setInt(3, rule.version());
                statement.setString(4, rule.metricName());
                statement.setDouble(5, rule.threshold());
                statement.setBoolean(6, rule.enabled());
                statement.setTimestamp(7, Timestamp.from(rule.updatedAt()));
                statement.executeUpdate();
            }
            trim(connection, "detection_rules", "tenant_id, rule_id, version",
                    "tenant_id = ?", rule.tenantId(), MAX_RULES);
            return null;
        });
    }

    @Override
    public List<DetectionRule> rules(String tenantId) {
        return query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT tenant_id, rule_id, version, metric_name, threshold, enabled, "
                            + "updated_at FROM detection_rules WHERE tenant_id = ? "
                            + "ORDER BY rule_id, version LIMIT ?")) {
                statement.setString(1, tenantId);
                statement.setInt(2, MAX_QUERY_LIMIT);
                try (ResultSet rows = statement.executeQuery()) {
                    List<DetectionRule> result = new ArrayList<>();
                    while (rows.next()) {
                        result.add(new DetectionRule(
                                rows.getString(1), rows.getString(2), rows.getInt(3),
                                rows.getString(4), rows.getDouble(5), rows.getBoolean(6),
                                instant(rows.getTimestamp(7))));
                    }
                    return result;
                }
            }
        });
    }

    @Override
    public void upsertDetectorConfig(DetectorConfig config) {
        query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO service_detector_configs (tenant_id, detector_id, version, "
                            + "window_size, ewma_alpha, mad_threshold, min_samples, "
                            + "cooldown_seconds, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE window_size = VALUES(window_size), "
                            + "ewma_alpha = VALUES(ewma_alpha), "
                            + "mad_threshold = VALUES(mad_threshold), "
                            + "min_samples = VALUES(min_samples), "
                            + "cooldown_seconds = VALUES(cooldown_seconds), "
                            + "updated_at = VALUES(updated_at)")) {
                statement.setString(1, config.tenantId());
                statement.setString(2, config.detectorId());
                statement.setInt(3, config.version());
                statement.setInt(4, config.windowSize());
                statement.setDouble(5, config.ewmaAlpha());
                statement.setDouble(6, config.madThreshold());
                statement.setInt(7, config.minSamples());
                statement.setInt(8, config.cooldownSeconds());
                statement.setTimestamp(9, Timestamp.from(config.updatedAt()));
                statement.executeUpdate();
            }
            trim(connection, "service_detector_configs", "tenant_id, detector_id, version",
                    "tenant_id = ?", config.tenantId(), MAX_DETECTOR_CONFIGS);
            return null;
        });
    }

    @Override
    public DetectorConfig detectorConfig(String tenantId, String detectorId) {
        return query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT tenant_id, detector_id, version, window_size, ewma_alpha, "
                            + "mad_threshold, min_samples, cooldown_seconds, updated_at "
                            + "FROM service_detector_configs WHERE tenant_id = ? AND detector_id = ? "
                            + "ORDER BY version DESC LIMIT 1")) {
                statement.setString(1, tenantId);
                statement.setString(2, detectorId);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        return null;
                    }
                    return new DetectorConfig(
                            rows.getString(1), rows.getString(2), rows.getInt(3), rows.getInt(4),
                            rows.getDouble(5), rows.getDouble(6), rows.getInt(7), rows.getInt(8),
                            instant(rows.getTimestamp(9)));
                }
            }
        });
    }

    @Override
    public int pruneHistory(Instant before, int maxRows) {
        if (before == null || maxRows < 1) {
            return 0;
        }
        int limit = Math.min(maxRows, MAX_QUERY_LIMIT);
        return query(connection -> {
            int removed = deleteOldest(connection,
                    "DELETE FROM service_discovery_events WHERE observed_at < ? ORDER BY event_id LIMIT ?",
                    before, limit);
            if (removed < limit) {
                removed += deleteOldest(connection,
                        "DELETE FROM service_anomaly_events WHERE observed_at < ? "
                                + "ORDER BY observed_at LIMIT ?",
                        before, limit - removed);
            }
            return removed;
        });
    }

    private static int deleteOldest(
            Connection connection, String sql, Instant before, int limit) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setTimestamp(1, Timestamp.from(before));
            statement.setInt(2, limit);
            return statement.executeUpdate();
        }
    }

    /**
     * Keep at most {@code bound} rows for a tenant. The nested delete is
     * MySQL's supported workaround for LIMIT in a subquery.
     */
    private static void trim(
            Connection connection,
            String table,
            String keyColumns,
            String tenantPredicate,
            String tenantId,
            int bound) throws SQLException {
        String order = java.util.Arrays.stream(keyColumns.split(", "))
                .map(column -> column + " DESC")
                .collect(java.util.stream.Collectors.joining(", "));
        try (PreparedStatement statement = connection.prepareStatement(
                "DELETE FROM " + table + " WHERE " + tenantPredicate + " AND (" + keyColumns
                        + ") NOT IN (SELECT " + keyColumns + " FROM (SELECT " + keyColumns
                        + " FROM " + table + " WHERE " + tenantPredicate + " ORDER BY "
                        + order + " LIMIT ?) kept)")) {
            statement.setString(1, tenantId);
            statement.setString(2, tenantId);
            statement.setInt(3, bound);
            statement.executeUpdate();
        }
    }

    private static ManagedService service(ResultSet rows) throws SQLException {
        return new ManagedService(
                rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4),
                rows.getString(5), rows.getString(6), instant(rows.getTimestamp(7)),
                instant(rows.getTimestamp(8)));
    }

    private static AnomalyEvent anomaly(ResultSet rows) throws SQLException {
        return new AnomalyEvent(
                rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4),
                rows.getString(5), rows.getDouble(6), rows.getDouble(7), rows.getDouble(8),
                rows.getString(9), rows.getString(10), rows.getInt(11), rows.getString(12),
                instant(rows.getTimestamp(13)));
    }

    private static Instant instant(Timestamp timestamp) {
        if (timestamp == null) {
            throw new IllegalStateException("stored timestamp is null");
        }
        return timestamp.toInstant();
    }
}
