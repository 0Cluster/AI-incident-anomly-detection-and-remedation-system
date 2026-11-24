package com.platform.ingestion.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.IngestionRuntime;
import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.ratelimit.RedisSlidingWindowRateLimiter;
import com.platform.ingestion.support.RecordingProcessor;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@EnabledIfSystemProperty(named = "day3.it", matches = "true")
class RateLimitHttpIntegrationTest {

    private final String prefix = "day3test:" + UUID.randomUUID();
    private final HttpClient client = HttpClient.newHttpClient();
    private final ObjectMapper mapper = JsonSupport.createObjectMapper();
    private RedisSlidingWindowRateLimiter limiter;
    private IngestionRuntime runtime;

    @BeforeAll
    static void requireRedis() {
        RedisTestSupport.requireAvailable();
    }

    @AfterEach
    void cleanup() {
        if (runtime != null) {
            runtime.shutdown();
        }
        if (limiter != null) {
            limiter.close();
        }
        RedisTestSupport.deleteKeys(prefix, List.of("checkout-api"));
    }

    @Test
    void existingEventsRouteReturns429AfterTheRedisQuota() throws Exception {
        RecordingProcessor processor = new RecordingProcessor(2);
        limiter = RedisTestSupport.limiter(prefix, 5_000, 2, false);
        runtime = new IngestionRuntime(config(), processor, limiter, null);
        runtime.start();

        assertThat(post(TestEvents.body("evt-rate-1")).statusCode()).isEqualTo(202);
        assertThat(post(TestEvents.body("evt-rate-2")).statusCode()).isEqualTo(202);
        HttpResponse<String> denied = post(TestEvents.body("evt-rate-3"));

        assertThat(denied.statusCode()).isEqualTo(429);
        assertThat(denied.headers().firstValue("Retry-After")).isPresent();
        JsonNode problem = mapper.readTree(denied.body());
        assertThat(problem.get("type").asText())
                .isEqualTo("urn:problem:ingestion:rate-limited");
        assertThat(processor.awaitProcessed(2_000)).isTrue();

        HttpResponse<String> health = client.send(
                HttpRequest.newBuilder(URI.create(
                                "http://127.0.0.1:" + runtime.port() + "/healthz"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        JsonNode metrics = mapper.readTree(health.body()).get("requestMetrics");
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(3);
        assertThat(metrics.get("requestsAdmitted").asLong()).isEqualTo(2);
        assertThat(metrics.get("requestsRejected").asLong()).isEqualTo(1);
        assertThat(metrics.get("rejectionsByReason").get("rate_limited").asLong()).isEqualTo(1);
    }

    private HttpResponse<String> post(String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + runtime.port() + "/events"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static IngestionConfig config() {
        return new IngestionConfig(
                0, 16, 10, 2, 64 * 1024, 32 * 1024, 32, 20, 0, 0, 5_000, false);
    }
}
