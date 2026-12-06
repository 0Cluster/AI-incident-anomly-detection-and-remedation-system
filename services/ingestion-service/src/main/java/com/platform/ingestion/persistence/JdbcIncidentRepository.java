package com.platform.ingestion.persistence;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * JDBC access for the internal incident model.
 *
 * <p>Reads are public. All write primitives are package-private and are used by
 * {@link JdbcIncidentWriter}, which owns the transaction that combines a
 * fenced update with its audit row. There is deliberately no public
 * version-only update that could bypass the fencing epoch.</p>
 */
public final class JdbcIncidentRepository {

    private static final String SELECT_COLUMNS = """
            SELECT incident_id, service_name, status, title, version, epoch,
                   created_at, updated_at
            FROM incidents
            """;

    private final DataSource dataSource;

    public JdbcIncidentRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    /**
     * Inserts a new incident at epoch 0 / version 0. The writer supplies the
     * title; blank titles are rejected before touching the database.
     */
    Incident create(String incidentId, String serviceName, String status, String title)
            throws SQLException {
        return insert(incidentId, serviceName, status, title, false);
    }

    /**
     * Insert or return the existing row. Used by idempotent consumers where a
     * replay must not fail or create a duplicate.
     */
    Incident createIfAbsent(String incidentId, String serviceName, String status, String title)
            throws SQLException {
        return insert(incidentId, serviceName, status, title, true);
    }

    private Incident insert(
            String incidentId, String serviceName, String status, String title, boolean tolerate)
            throws SQLException {
        requireText(incidentId, "incidentId", 128);
        requireText(serviceName, "serviceName", 128);
        requireText(status, "status", 32);
        requireText(title, "title", 255);
        String sql = """
                INSERT INTO incidents(incident_id, service_name, status, title, version, epoch,
                                      created_at, updated_at)
                VALUES (?, ?, ?, ?, 0, 0, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
                """
                + (tolerate ? " ON DUPLICATE KEY UPDATE incident_id = incident_id" : "");
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, incidentId);
            statement.setString(2, serviceName);
            statement.setString(3, status);
            statement.setString(4, title);
            statement.executeUpdate();
            return findById(connection, incidentId)
                    .orElseThrow(() -> new SQLException(
                            "Incident insert did not produce a readable row"));
        }
    }

    public Optional<Incident> findById(String incidentId) throws SQLException {
        requireText(incidentId, "incidentId", 128);
        try (Connection connection = dataSource.getConnection()) {
            return findById(connection, incidentId);
        }
    }

    Optional<Incident> findById(Connection connection, String incidentId) throws SQLException {
        String sql = SELECT_COLUMNS + " WHERE incident_id = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, incidentId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(map(result)) : Optional.empty();
            }
        }
    }

    /**
     * Uses the service/time index declared in the migration. No other incident
     * list query exists in this increment.
     */
    public List<Incident> findRecentByService(String serviceName, int limit) throws SQLException {
        requireText(serviceName, "serviceName", 128);
        if (limit <= 0 || limit > 100) {
            throw new IllegalArgumentException("limit must be between 1 and 100");
        }
        String sql = SELECT_COLUMNS
                + " WHERE service_name = ? ORDER BY created_at DESC LIMIT ?";
        List<Incident> incidents = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, serviceName);
            statement.setInt(2, limit);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    incidents.add(map(result));
                }
            }
        }
        return List.copyOf(incidents);
    }

    /**
     * Registers a newer epoch only if it is strictly greater than the stored
     * value. The caller classifies zero rows; a lower epoch can never replace a
     * higher one.
     */
    int registerEpoch(Connection connection, String incidentId, long newEpoch)
            throws SQLException {
        String sql = """
                UPDATE incidents
                SET epoch = ?, updated_at = UTC_TIMESTAMP(6)
                WHERE incident_id = ? AND epoch < ?
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, newEpoch);
            statement.setString(2, incidentId);
            statement.setLong(3, newEpoch);
            return statement.executeUpdate();
        }
    }

    /**
     * The atomic fencing decision: both the ownership epoch and the optimistic
     * version must match. The update increments only the version; the epoch is
     * changed solely by {@link #registerEpoch(Connection, String, long)}.
     */
    int updateProtected(
            Connection connection,
            String incidentId,
            long fencingEpoch,
            long expectedVersion,
            String newStatus,
            String newTitle) throws SQLException {
        String sql = """
                UPDATE incidents
                SET status = ?, title = ?, version = version + 1,
                    updated_at = UTC_TIMESTAMP(6)
                WHERE incident_id = ? AND epoch = ? AND version = ?
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, newStatus);
            statement.setString(2, newTitle);
            statement.setString(3, incidentId);
            statement.setLong(4, fencingEpoch);
            statement.setLong(5, expectedVersion);
            return statement.executeUpdate();
        }
    }

    void insertAudit(
            Connection connection,
            String incidentId,
            long fencingEpoch,
            long fromVersion,
            long toVersion,
            String newStatus,
            String newTitle) throws SQLException {
        String sql = """
                INSERT INTO incident_audit_logs(
                        incident_id, operation, fencing_epoch, from_version, to_version,
                        new_status, new_title, recorded_at)
                VALUES (?, 'FENCED_UPDATE', ?, ?, ?, ?, ?, UTC_TIMESTAMP(6))
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, incidentId);
            statement.setLong(2, fencingEpoch);
            statement.setLong(3, fromVersion);
            statement.setLong(4, toVersion);
            statement.setString(5, newStatus);
            statement.setString(6, newTitle);
            statement.executeUpdate();
        }
    }

    private static Incident map(ResultSet result) throws SQLException {
        return new Incident(
                result.getString("incident_id"),
                result.getString("service_name"),
                result.getString("status"),
                result.getString("title"),
                result.getLong("version"),
                result.getLong("epoch"),
                result.getObject("created_at", LocalDateTime.class)
                        .toInstant(ZoneOffset.UTC),
                result.getObject("updated_at", LocalDateTime.class)
                        .toInstant(ZoneOffset.UTC));
    }

    static void requireText(String value, String field, int maxLength) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        if (value.length() > maxLength) {
            throw new IllegalArgumentException(field + " must be at most " + maxLength + " characters");
        }
    }
}
