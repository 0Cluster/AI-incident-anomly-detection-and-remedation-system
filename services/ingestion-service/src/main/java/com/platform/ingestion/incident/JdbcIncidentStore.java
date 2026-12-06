package com.platform.ingestion.incident;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** MySQL-backed incident lifecycle with one transaction per transition. */
public final class JdbcIncidentStore implements IncidentStore {
    private static final String COLUMNS = """
            SELECT tenant_id, incident_id, service_name, status, title, severity, owner_id,
                   dedupe_key, evidence_ref, version, created_at, updated_at, resolved_at
            FROM incidents
            """;

    private final DataSource dataSource;

    public JdbcIncidentStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    private static String nullIfBlank(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private static String status(IncidentStatus status) {
        return status.name();
    }

    @Override
    public IncidentView create(IncidentView incident) {
        String sql = """
                INSERT INTO incidents
                    (tenant_id, incident_id, service_name, status, title, severity, owner_id,
                     dedupe_key, evidence_ref, version, created_at, updated_at, resolved_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON DUPLICATE KEY UPDATE incident_id = incident_id
                """;
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                IncidentView durable;
                boolean inserted;
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, incident.tenantId());
                    statement.setString(2, incident.incidentId());
                    statement.setString(3, incident.serviceName());
                    statement.setString(4, status(incident.status()));
                    statement.setString(5, incident.title());
                    statement.setString(6, incident.severity());
                    statement.setString(7, nullIfBlank(incident.ownerId()));
                    statement.setString(8, nullIfBlank(incident.dedupeKey()));
                    statement.setString(9, nullIfBlank(incident.evidenceRef()));
                    statement.setLong(10, incident.version());
                    statement.setTimestamp(11, Timestamp.from(incident.createdAt()));
                    statement.setTimestamp(12, Timestamp.from(incident.updatedAt()));
                    statement.setTimestamp(13, incident.resolvedAt() == null
                            ? null : Timestamp.from(incident.resolvedAt()));
                    inserted = statement.executeUpdate() == 1;
                }
                if (incident.dedupeKey() != null) {
                    String byDedupe = COLUMNS
                            + " WHERE tenant_id = ? AND dedupe_key = ?"
                            + " ORDER BY created_at DESC LIMIT 1";
                    try (PreparedStatement statement = connection.prepareStatement(byDedupe)) {
                        statement.setString(1, incident.tenantId());
                        statement.setString(2, incident.dedupeKey());
                        try (ResultSet rows = statement.executeQuery()) {
                            durable = rows.next() ? map(rows) : incident;
                        }
                    }
                } else {
                    String byId = COLUMNS + " WHERE tenant_id = ? AND incident_id = ?";
                    try (PreparedStatement statement = connection.prepareStatement(byId)) {
                        statement.setString(1, incident.tenantId());
                        statement.setString(2, incident.incidentId());
                        try (ResultSet rows = statement.executeQuery()) {
                            durable = rows.next() ? map(rows) : incident;
                        }
                    }
                }
                if (inserted) {
                    try (PreparedStatement statement = connection.prepareStatement(
                            "INSERT INTO incident_events (tenant_id, incident_id, event_type, "
                                    + "actor, from_status, to_status, version, evidence_ref, "
                                    + "recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
                        statement.setString(1, durable.tenantId());
                        statement.setString(2, durable.incidentId());
                        statement.setString(3, "created");
                        statement.setString(4, "system");
                        statement.setString(5, null);
                        statement.setString(6, status(durable.status()));
                        statement.setLong(7, durable.version());
                        statement.setString(8, nullIfBlank(durable.evidenceRef()));
                        statement.setTimestamp(9, Timestamp.from(durable.createdAt()));
                        statement.executeUpdate();
                    }
                }
                connection.commit();
                return durable;
            } catch (SQLException | RuntimeException error) {
                connection.rollback();
                throw new IllegalStateException("incident_create_failed", error);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException error) {
            throw new IllegalStateException("incident_create_failed", error);
        }
    }

    @Override
    public Optional<IncidentView> get(String tenantId, String incidentId) {
        String sql = COLUMNS + " WHERE tenant_id = ? AND incident_id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tenantId);
            statement.setString(2, incidentId);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(map(rows)) : Optional.empty();
            }
        } catch (SQLException error) {
            throw new IllegalStateException("incident_read_failed", error);
        }
    }

    @Override
    public List<IncidentView> list(
            String tenantId, IncidentStatus status, int limit, int offset) {
        int bounded = Math.max(1, Math.min(limit, MAX_PAGE_SIZE));
        int start = Math.max(0, Math.min(offset, 1_000_000));
        String sql = COLUMNS
                + " WHERE tenant_id = ?"
                + (status == null ? "" : " AND status = ?")
                + " ORDER BY created_at DESC LIMIT ? OFFSET ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tenantId);
            int index = 2;
            if (status != null) {
                statement.setString(index++, status(status));
            }
            statement.setInt(index++, bounded);
            statement.setInt(index, start);
            List<IncidentView> result = new ArrayList<>();
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    result.add(map(rows));
                }
            }
            return List.copyOf(result);
        } catch (SQLException error) {
            throw new IllegalStateException("incident_list_failed", error);
        }
    }

    @Override
    public Optional<IncidentView> transition(
            String tenantId,
            String incidentId,
            IncidentStatus target,
            String actor,
            String evidenceRef,
            long expectedVersion,
            Instant at) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                String select = COLUMNS
                        + " WHERE tenant_id = ? AND incident_id = ? FOR UPDATE";
                IncidentView current;
                try (PreparedStatement statement = connection.prepareStatement(select)) {
                    statement.setString(1, tenantId);
                    statement.setString(2, incidentId);
                    try (ResultSet rows = statement.executeQuery()) {
                        if (!rows.next()) {
                            connection.rollback();
                            return Optional.empty();
                        }
                        current = map(rows);
                    }
                }
                if (current.version() != expectedVersion) {
                    connection.rollback();
                    return Optional.empty();
                }
                long nextVersion = current.version() + 1;
                String update = """
                        UPDATE incidents
                        SET status = ?, owner_id = ?, evidence_ref = ?, version = ?,
                            updated_at = ?, resolved_at = ?
                        WHERE tenant_id = ? AND incident_id = ? AND version = ?
                        """;
                try (PreparedStatement statement = connection.prepareStatement(update)) {
                    statement.setString(1, status(target));
                    statement.setString(2, nullIfBlank(actor));
                    statement.setString(3, nullIfBlank(evidenceRef));
                    statement.setLong(4, nextVersion);
                    statement.setTimestamp(5, Timestamp.from(at));
                    statement.setTimestamp(6, target == IncidentStatus.RESOLVED
                            ? Timestamp.from(at) : null);
                    statement.setString(7, tenantId);
                    statement.setString(8, incidentId);
                    statement.setLong(9, expectedVersion);
                    if (statement.executeUpdate() != 1) {
                        connection.rollback();
                        return Optional.empty();
                    }
                }
                try (PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO incident_events (tenant_id, incident_id, event_type, "
                                + "actor, from_status, to_status, version, evidence_ref, "
                                + "recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
                    statement.setString(1, tenantId);
                    statement.setString(2, incidentId);
                    statement.setString(3, "transition");
                    statement.setString(4, actor);
                    statement.setString(5, status(current.status()));
                    statement.setString(6, status(target));
                    statement.setLong(7, nextVersion);
                    statement.setString(8, nullIfBlank(evidenceRef));
                    statement.setTimestamp(9, Timestamp.from(at));
                    statement.executeUpdate();
                }
                connection.commit();
                return Optional.of(new IncidentView(
                        current.tenantId(),
                        current.incidentId(),
                        current.serviceName(),
                        target,
                        current.title(),
                        current.severity(),
                        actor,
                        current.dedupeKey(),
                        nullIfBlank(evidenceRef) == null
                                ? current.evidenceRef() : evidenceRef,
                        nextVersion,
                        current.createdAt(),
                        at,
                        target == IncidentStatus.RESOLVED
                                ? at : current.resolvedAt()));
            } catch (SQLException | RuntimeException error) {
                connection.rollback();
                throw new IllegalStateException("incident_transition_failed", error);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException error) {
            throw new IllegalStateException("incident_transition_failed", error);
        }
    }

    @Override
    public List<IncidentEvent> timeline(String tenantId, String incidentId, int limit) {
        int bounded = Math.max(1, Math.min(limit, MAX_TIMELINE));
        String sql = """
                SELECT event_id, tenant_id, incident_id, event_type, actor, from_status,
                       to_status, version, evidence_ref, recorded_at
                FROM incident_events
                WHERE tenant_id = ? AND incident_id = ?
                ORDER BY recorded_at DESC, event_id DESC LIMIT ?
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tenantId);
            statement.setString(2, incidentId);
            statement.setInt(3, bounded);
            List<IncidentEvent> result = new ArrayList<>();
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    String from = rows.getString(6);
                    result.add(new IncidentEvent(
                            rows.getLong(1),
                            rows.getString(2),
                            rows.getString(3),
                            rows.getString(4),
                            rows.getString(5),
                            from == null ? null : IncidentStatus.parse(from),
                            IncidentStatus.parse(rows.getString(7)),
                            rows.getLong(8),
                            rows.getString(9),
                            instant(rows.getTimestamp(10))));
                }
            }
            return List.copyOf(result);
        } catch (SQLException error) {
            throw new IllegalStateException("incident_timeline_failed", error);
        }
    }

    private static IncidentView map(ResultSet rows) throws SQLException {
        return new IncidentView(
                rows.getString(1),
                rows.getString(2),
                rows.getString(3),
                IncidentStatus.parse(rows.getString(4)),
                rows.getString(5),
                rows.getString(6),
                rows.getString(7),
                rows.getString(8),
                rows.getString(9),
                rows.getLong(10),
                instant(rows.getTimestamp(11)),
                instant(rows.getTimestamp(12)),
                rows.getTimestamp(13) == null ? null : instant(rows.getTimestamp(13)));
    }

    private static Instant instant(Timestamp timestamp) throws SQLException {
        if (timestamp == null) {
            throw new SQLException("null timestamp");
        }
        LocalDateTime value = timestamp.toLocalDateTime();
        return value.toInstant(ZoneOffset.UTC);
    }
}
