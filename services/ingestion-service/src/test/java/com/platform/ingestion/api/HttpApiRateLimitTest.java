package com.platform.ingestion.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.IngestionRuntime;
import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.ratelimit.RateLimitDecision;
import com.platform.ingestion.ratelimit.RateLimiter;
import com.platform.ingestion.support.RecordingProcessor;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class HttpApiRateLimitTest {

    private final ObjectMapper mapper = JsonSupport.createObjectMapper();
    private final HttpClient client = HttpClient.newHttpClient();
    private IngestionRuntime runtime;

    @AfterEach
    void cleanup() {
        if (runtime != null) {
            runtime.shutdown();
        }
    }

    @Test
    void deniedValidatedEventReturns429WithoutQueueAdmission() throws Exception {
        start(new RecordingProcessor(0),
                (tenant, requestId) -> RateLimitDecision.denied(100, 2));

        HttpResponse<String> response = postEvents(TestEvents.validBody());

        assertProblem(response, 429, "urn:problem:ingestion:rate-limited");
        assertThat(response.headers().firstValue("Retry-After").orElse("")).isEqualTo("2");
        assertThat(runtime.queue().snapshot().acceptedCount()).isZero();
        assertThat(runtime.queue().size()).isZero();

        JsonNode metrics = requestMetrics();
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestsAdmitted").asLong()).isZero();
        assertThat(metrics.get("requestsRejected").asLong()).isEqualTo(1);
        assertThat(metrics.get("rejectionsByReason").get("rate_limited").asLong()).isEqualTo(1);
        assertThat(metrics.get("inFlightRequests").asInt()).isZero();
    }

    @Test
    void unavailableLimiterIsFailClosedAndReturns503() throws Exception {
        start(new RecordingProcessor(0),
                (tenant, requestId) -> RateLimitDecision.unavailable());

        HttpResponse<String> response = postEvents(TestEvents.validBody());

        assertProblem(response, 503, "urn:problem:ingestion:limiter-unavailable");
        assertThat(response.headers().firstValue("Retry-After").orElse("")).isEqualTo("1");
        assertThat(runtime.queue().snapshot().acceptedCount()).isZero();

        JsonNode metrics = requestMetrics();
        assertThat(metrics.get("requestsAdmitted").asLong()).isZero();
        assertThat(metrics.get("rejectionsByReason").get("limiter_unavailable").asLong())
                .isEqualTo(1);
    }

    @Test
    void explicitDegradedAllowAdmitsAndIsVisibleInMetrics() throws Exception {
        RecordingProcessor processor = new RecordingProcessor(1);
        start(processor, (tenant, requestId) -> RateLimitDecision.degradedAllow());

        HttpResponse<String> response = postEvents(TestEvents.validBody());

        assertThat(response.statusCode()).isEqualTo(202);
        assertThat(processor.awaitProcessed(2_000)).isTrue();
        JsonNode metrics = requestMetrics();
        assertThat(metrics.get("requestsAdmitted").asLong()).isEqualTo(1);
        assertThat(metrics.get("rateLimiterDegraded").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestsRejected").asLong()).isZero();
    }

    @Test
    void limiterSeesTheValidatedSourceAndEventId() throws Exception {
        AtomicReference<String> tenant = new AtomicReference<>();
        AtomicReference<String> requestId = new AtomicReference<>();
        start(new RecordingProcessor(1), (source, id) -> {
            tenant.set(source);
            requestId.set(id);
            return RateLimitDecision.allowed(1, false);
        });

        assertThat(postEvents(TestEvents.validBody()).statusCode()).isEqualTo(202);
        assertThat(tenant).hasValue("checkout-api");
        assertThat(requestId).hasValue("evt-101");
    }

    @Test
    void fieldValidationRunsBeforeTheLimiter() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        start(new RecordingProcessor(0), (tenant, requestId) -> {
            calls.incrementAndGet();
            return RateLimitDecision.allowed(0, false);
        });

        HttpResponse<String> response = postEvents("""
                {"eventId":"evt-bad","unexpected":true,"payload":{}}
                """);

        assertProblem(response, 422, "urn:problem:ingestion:validation-failed");
        assertThat(calls).hasValue(0);
    }

    private void start(RecordingProcessor processor, RateLimiter limiter) {
        IngestionConfig config = new IngestionConfig(
                0, 16, 10, 1, 64 * 1024, 32 * 1024, 32, 20, 0, 0, 5_000, false);
        runtime = new IngestionRuntime(config, processor, limiter, null);
        runtime.start();
    }

    private HttpResponse<String> postEvents(String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + runtime.port() + "/events"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode requestMetrics() throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + runtime.port() + "/healthz"))
                .GET()
                .build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        return mapper.readTree(response.body()).get("requestMetrics");
    }

    private void assertProblem(HttpResponse<String> response, int status, String type) throws Exception {
        assertThat(response.statusCode()).isEqualTo(status);
        assertThat(response.headers().firstValue("Content-Type").orElse(""))
                .startsWith("application/problem+json");
        JsonNode problem = mapper.readTree(response.body());
        assertThat(problem.get("status").asInt()).isEqualTo(status);
        assertThat(problem.get("type").asText()).isEqualTo(type);
    }
}
