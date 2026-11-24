package com.platform.ingestion.persistence;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
 * Durable incidents with an optimistic version token.
 *
 * <p>Every method uses try-with-resources and a single auto-commit statement.
 * The transition is one conditional update:
 * {@code WHERE incident_id = ? AND version = ?}. Zero affected rows is a
 * conflict, never success. The follow-up existence check is only used to
 * distinguish a stale version from a deleted/missing row.</p>
 */
public final class JdbcIncidentRepository {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcIncidentRepository.class);

    private static final String SELECT_COLUMNS = """
            SELECT incident_id, service_name, status, version, created_at, updated_at
            FROM incidents
            """;

    private final DataSource dataSource;

    public JdbcIncidentRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    public Incident create(String incidentId, String serviceName, String status) throws SQLException {
        requireText(incidentId, "incidentId", 128);
        requireText(serviceName, "serviceName", 128);
        requireText(status, "status", 32);
        String sql = """
                INSERT INTO incidents(incident_id, service_name, status, version, created_at, updated_at)
                VALUES (?, ?, ?, 0, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, incidentId);
            statement.setString(2, serviceName);
            statement.setString(3, status);
            statement.executeUpdate();
        }
        return findById(incidentId)
                .orElseThrow(() -> new SQLException("Incident insert did not produce a readable row"));
    }

    public Optional<Incident> findById(String incidentId) throws SQLException {
        requireText(incidentId, "incidentId", 128);
        String sql = SELECT_COLUMNS + " WHERE incident_id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, incidentId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(map(result)) : Optional.empty();
            }
        }
    }

    /**
     * Uses the service/time index declared in the migration. No other incident
     * query exists in this increment, so no additional indexes were added.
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

    public IncidentUpdateResult updateStatus(
            String incidentId, long expectedVersion, String newStatus) throws SQLException {
        requireText(incidentId, "incidentId", 128);
        requireText(newStatus, "newStatus", 32);
        if (expectedVersion < 0) {
            throw new IllegalArgumentException("expectedVersion must be >= 0");
        }
        String sql = """
                UPDATE incidents
                SET status = ?, version = version + 1, updated_at = UTC_TIMESTAMP(6)
                WHERE incident_id = ? AND version = ?
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, newStatus);
            statement.setString(2, incidentId);
            statement.setLong(3, expectedVersion);
            int affected = statement.executeUpdate();
            if (affected == 1) {
                return IncidentUpdateResult.UPDATED;
            }
            if (affected > 1) {
                throw new SQLException("Optimistic update affected " + affected + " rows");
            }
        }
        Optional<Incident> current = findById(incidentId);
        if (current.isPresent()) {
            LOG.info("incident optimistic conflict incidentId={} expectedVersion={} "
                            + "currentVersion={} status={}",
                    incidentId, expectedVersion, current.get().version(),
                    current.get().status());
            return IncidentUpdateResult.STALE_VERSION;
        }
        LOG.warn("incident transition target not found incidentId={} expectedVersion={}",
                incidentId, expectedVersion);
        return IncidentUpdateResult.NOT_FOUND;
    }

    private static Incident map(ResultSet result) throws SQLException {
        return new Incident(
                result.getString("incident_id"),
                result.getString("service_name"),
                result.getString("status"),
                result.getLong("version"),
                result.getObject("created_at", LocalDateTime.class)
                        .toInstant(ZoneOffset.UTC),
                result.getObject("updated_at", LocalDateTime.class)
                        .toInstant(ZoneOffset.UTC));
    }

    private static void requireText(String value, String field, int maxLength) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        if (value.length() > maxLength) {
            throw new IllegalArgumentException(field + " must be at most " + maxLength + " characters");
        }
    }
}
