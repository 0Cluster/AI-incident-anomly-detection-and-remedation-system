package com.platform.ingestion.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.Day3Config;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.persistence.Database;
import org.junit.jupiter.api.Assumptions;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;

/**
 * Creates and drops a uniquely named disposable MySQL database for integration
 * tests. It uses the local root credential from the untracked .env file; the
 * production application still uses the limited application user.
 */
final class MySqlTestSupport {

    private static final String HOST = env("DAY3_MYSQL_HOST", "127.0.0.1");
    private static final String PORT = env("DAY3_MYSQL_PORT", "3306");
    private static final String ROOT_USER = env("DAY3_MYSQL_ROOT_USER", "root");
    private static final String ROOT_PASSWORD = firstNonBlank(
            System.getenv("DAY3_MYSQL_ROOT_PASSWORD"),
            System.getenv("MYSQL_ROOT_PASSWORD"),
            "");

    private MySqlTestSupport() {
    }

    static void requireConfigured() {
        Assumptions.assumeTrue(!ROOT_PASSWORD.isBlank(),
                "Set MYSQL_ROOT_PASSWORD (or DAY3_MYSQL_ROOT_PASSWORD) to run MySQL integration tests");
    }

    static TestDatabase create() throws SQLException {
        String databaseName = "day3_it_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        try (Connection connection = serverConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE `" + databaseName
                    + "` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
        }

        ObjectMapper mapper = JsonSupport.createObjectMapper();
        Day3Config config = new Day3Config(
                true,
                databaseUrl(databaseName),
                ROOT_USER,
                ROOT_PASSWORD,
                2,
                2_000,
                3,
                false,
                "127.0.0.1",
                6379,
                "",
                0,
                250,
                1_000,
                100,
                false);
        try {
            return new TestDatabase(databaseName, Database.connect(config, mapper));
        } catch (RuntimeException ex) {
            drop(databaseName);
            throw ex;
        }
    }

    private static Connection serverConnection() throws SQLException {
        return DriverManager.getConnection(serverUrl(), ROOT_USER, ROOT_PASSWORD);
    }

    private static String serverUrl() {
        return "jdbc:mysql://" + HOST + ":" + PORT + "/"
                + "?sslMode=DISABLED&allowPublicKeyRetrieval=true&connectionTimeZone=UTC";
    }

    private static String databaseUrl(String databaseName) {
        return "jdbc:mysql://" + HOST + ":" + PORT + "/" + databaseName
                + "?sslMode=DISABLED&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&characterEncoding=utf8";
    }

    private static void drop(String databaseName) {
        try (Connection connection = serverConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP DATABASE IF EXISTS `" + databaseName + "`");
        } catch (SQLException ex) {
            throw new IllegalStateException("Could not drop test database " + databaseName, ex);
        }
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return "";
    }

    static final class TestDatabase implements AutoCloseable {

        private final String name;
        private final Database database;

        private TestDatabase(String name, Database database) {
            this.name = name;
            this.database = database;
        }

        Database database() {
            return database;
        }

        @Override
        public void close() {
            try {
                database.close();
            } finally {
                drop(name);
            }
        }
    }
}
