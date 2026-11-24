package com.platform.ingestion.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.IngestionRuntime;
import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.persistence.JdbcEventProcessor;
import com.platform.ingestion.ratelimit.NoopRateLimiter;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

@EnabledIfSystemProperty(named = "day3.it", matches = "true")
class PersistenceHttpIntegrationTest {

    @BeforeAll
    static void requireMySql() {
        MySqlTestSupport.requireConfigured();
    }

    @Test
    void acceptedRequestsArePersistedAndDuplicateIdsCreateOneRow() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            ObjectMapper mapper = JsonSupport.createObjectMapper();
            IngestionRuntime runtime = new IngestionRuntime(
                    config(),
                    new JdbcEventProcessor(testDatabase.database().events(), 3),
                    NoopRateLimiter.INSTANCE,
                    null);
            try {
                runtime.start();
                assertThat(post(runtime, TestEvents.validBody()).statusCode()).isEqualTo(202);
                assertThat(post(runtime, TestEvents.validBody()).statusCode()).isEqualTo(202);

                boolean processed = false;
                long deadline = System.nanoTime() + 5_000_000_000L;
                while (System.nanoTime() < deadline) {
                    if (runtime.queue().snapshot().processedCount() == 2) {
                        processed = true;
                        break;
                    }
                    Thread.sleep(25);
                }
                assertThat(processed).isTrue();
                assertThat(runtime.queue().snapshot().failedCount()).isZero();
                assertThat(testDatabase.database().events().findById("evt-101")).isPresent();
                assertThat(rowCount(testDatabase.database().dataSource(),
                        "SELECT COUNT(*) FROM events")).isEqualTo(1);
            } finally {
                runtime.shutdown();
            }
        }
    }

    private static IngestionConfig config() {
        return new IngestionConfig(
                0, 16, 10, 1, 64 * 1024, 32 * 1024, 32, 20, 0, 0, 5_000, false);
    }

    private static HttpResponse<String> post(IngestionRuntime runtime, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + runtime.port() + "/events"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static long rowCount(javax.sql.DataSource dataSource, String sql) throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            assertThat(result.next()).isTrue();
            return result.getLong(1);
        }
    }
}
