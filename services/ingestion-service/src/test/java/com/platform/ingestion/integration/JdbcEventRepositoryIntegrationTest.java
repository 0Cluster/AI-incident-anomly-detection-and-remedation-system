package com.platform.ingestion.integration;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.persistence.EventInsertOutcome;
import com.platform.ingestion.persistence.JdbcEventRepository;
import com.platform.ingestion.persistence.StoredEvent;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@EnabledIfSystemProperty(named = "day3.it", matches = "true")
class JdbcEventRepositoryIntegrationTest {

    @BeforeAll
    static void requireMySql() {
        MySqlTestSupport.requireConfigured();
    }

    @Test
    void storesExpectedValuesAndKeepsTheFirstDuplicate() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            JdbcEventRepository repository = testDatabase.database().events();
            EventPayload first = TestEvents.event("evt-store-1");

            assertThat(repository.insert(first)).isEqualTo(EventInsertOutcome.INSERTED);

            StoredEvent stored = repository.findById(first.eventId()).orElseThrow();
            assertThat(stored.event()).isEqualTo(first);
            assertThat(stored.ingestedAt()).isNotNull();

            EventPayload conflictingDuplicate = new EventPayload(
                    first.eventId(),
                    "payment.succeeded",
                    first.timestamp(),
                    first.source(),
                    first.payload());
            assertThat(repository.insert(conflictingDuplicate))
                    .isEqualTo(EventInsertOutcome.DUPLICATE);

            StoredEvent afterDuplicate = repository.findById(first.eventId()).orElseThrow();
            assertThat(afterDuplicate.event().eventType()).isEqualTo("payment.failed");
            assertThat(count(testDatabase.database().dataSource(),
                    "SELECT COUNT(*) FROM events")).isEqualTo(1);
        }
    }

    @Test
    void failedTransactionLeavesNoPartialEventRows() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            DataSource dataSource = testDatabase.database().dataSource();
            String eventId = "evt-rollback";
            EventPayload event = TestEvents.event(eventId);

            try (Connection connection = dataSource.getConnection()) {
                connection.setAutoCommit(false);
                String insert = """
                        INSERT INTO events(event_id, event_type, event_timestamp, source, payload, ingested_at)
                        VALUES (?, ?, ?, ?, ?, UTC_TIMESTAMP(6))
                        """;
                try (PreparedStatement statement = connection.prepareStatement(insert)) {
                    bind(statement, event);
                    assertThat(statement.executeUpdate()).isEqualTo(1);
                }
                assertThatThrownBy(() -> {
                    try (PreparedStatement duplicate = connection.prepareStatement(insert)) {
                        bind(duplicate, event);
                        duplicate.executeUpdate();
                    }
                }).isInstanceOf(SQLException.class);
                connection.rollback();
            }

            assertThat(testDatabase.database().events().findById(eventId)).isEmpty();
            assertThat(count(dataSource, "SELECT COUNT(*) FROM events")).isZero();
        }
    }

    private static void bind(PreparedStatement statement, EventPayload event) throws SQLException {
        statement.setString(1, event.eventId());
        statement.setString(2, event.eventType());
        statement.setObject(3, LocalDateTime.ofInstant(event.timestamp(), ZoneOffset.UTC));
        statement.setString(4, event.source());
        statement.setString(5, event.payload().toString());
    }

    private static long count(DataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            assertThat(result.next()).isTrue();
            return result.getLong(1);
        }
    }
}
