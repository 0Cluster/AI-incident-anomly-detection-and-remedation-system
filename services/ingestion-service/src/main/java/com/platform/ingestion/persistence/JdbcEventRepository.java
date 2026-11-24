package com.platform.ingestion.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.model.EventPayload;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.Optional;

/**
 * Event rows are written one statement at a time. MySQL/InnoDB therefore makes
 * each insert atomic without holding an application transaction open across
 * any external call. The primary key on {@code event_id} is the durable
 * idempotency guard; duplicate IDs retain the first stored payload and are
 * reported as {@link EventInsertOutcome#DUPLICATE}.
 */
public final class JdbcEventRepository implements EventStore {

    private static final String INSERT = """
            INSERT INTO events(event_id, event_type, event_timestamp, source, payload, ingested_at)
            VALUES (?, ?, ?, ?, ?, UTC_TIMESTAMP(6))
            """;

    private final DataSource dataSource;
    private final ObjectMapper mapper;

    public JdbcEventRepository(DataSource dataSource, ObjectMapper mapper) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
    }

    @Override
    public EventInsertOutcome insert(EventPayload event) throws SQLException {
        Objects.requireNonNull(event, "event must not be null");
        String payload;
        try {
            payload = mapper.writeValueAsString(event.payload());
        } catch (JsonProcessingException ex) {
            throw new SQLException("Could not serialize event payload", ex);
        }

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(INSERT)) {
            statement.setString(1, event.eventId());
            statement.setString(2, event.eventType());
            statement.setObject(3, LocalDateTime.ofInstant(event.timestamp(), ZoneOffset.UTC));
            statement.setString(4, event.source());
            statement.setString(5, payload);
            statement.executeUpdate();
            return EventInsertOutcome.INSERTED;
        } catch (SQLIntegrityConstraintViolationException ex) {
            if ("23000".equals(ex.getSQLState()) && ex.getErrorCode() == 1062) {
                return EventInsertOutcome.DUPLICATE;
            }
            throw ex;
        }
    }

    public Optional<StoredEvent> findById(String eventId) throws SQLException {
        Objects.requireNonNull(eventId, "eventId must not be null");
        String sql = """
                SELECT event_id, event_type, event_timestamp, source, payload, ingested_at
                FROM events
                WHERE event_id = ?
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, eventId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                EventPayload event = new EventPayload(
                        result.getString("event_id"),
                        result.getString("event_type"),
                        result.getObject("event_timestamp", LocalDateTime.class)
                                .toInstant(ZoneOffset.UTC),
                        result.getString("source"),
                        mapper.readTree(result.getString("payload")));
                Instant ingestedAt = result.getObject("ingested_at", LocalDateTime.class)
                        .toInstant(ZoneOffset.UTC);
                return Optional.of(new StoredEvent(event, ingestedAt));
            } catch (JsonProcessingException ex) {
                throw new SQLException("Stored payload is not valid JSON", ex);
            }
        }
    }
}
