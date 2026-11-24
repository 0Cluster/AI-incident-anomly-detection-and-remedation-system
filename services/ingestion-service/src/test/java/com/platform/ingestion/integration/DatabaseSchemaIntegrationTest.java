package com.platform.ingestion.integration;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@EnabledIfSystemProperty(named = "day3.it", matches = "true")
class DatabaseSchemaIntegrationTest {

    @BeforeAll
    static void requireMySql() {
        MySqlTestSupport.requireConfigured();
    }

    @Test
    void flywayInitializesACleanDatabaseWithTheDeclaredSchema() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            DataSource dataSource = testDatabase.database().dataSource();
            try (Connection connection = dataSource.getConnection()) {
                assertThat(singleString(connection, "SELECT VERSION()")).startsWith("8.0.");

                assertThat(query(connection, """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = DATABASE()
                        ORDER BY table_name
                        """)).containsExactly("events", "flyway_schema_history", "incidents");

                assertThat(query(connection, """
                        SELECT data_type
                        FROM information_schema.columns
                        WHERE table_schema = DATABASE()
                          AND table_name = 'events'
                          AND column_name = 'payload'
                        """)).containsExactly("json");

                assertThat(query(connection, """
                        SELECT is_nullable
                        FROM information_schema.columns
                        WHERE table_schema = DATABASE()
                          AND table_name = 'incidents'
                          AND column_name = 'version'
                        """)).containsExactly("NO");

                assertThat(query(connection, """
                        SELECT index_name
                        FROM information_schema.statistics
                        WHERE table_schema = DATABASE()
                          AND table_name = 'incidents'
                        """)).contains("idx_incidents_service_created");

                assertThat(singleLong(connection, """
                        SELECT COUNT(*)
                        FROM flyway_schema_history
                        WHERE success = 1 AND version = '1'
                        """)).isEqualTo(1);

                assertThat(query(connection, """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = DATABASE()
                          AND table_name IN ('incident_events', 'audit_logs')
                        """)).isEmpty();
            }
        }
    }

    private static String singleString(Connection connection, String sql) throws Exception {
        List<String> rows = query(connection, sql);
        assertThat(rows).hasSize(1);
        return rows.get(0);
    }

    private static long singleLong(Connection connection, String sql) throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            assertThat(result.next()).isTrue();
            return result.getLong(1);
        }
    }

    private static List<String> query(Connection connection, String sql) throws Exception {
        List<String> rows = new ArrayList<>();
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            while (result.next()) {
                rows.add(result.getString(1));
            }
        }
        return rows;
    }
}
