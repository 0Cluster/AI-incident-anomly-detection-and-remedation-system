package com.platform.ingestion.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.IngestionRuntime;
import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.consumer.ConsumerMetrics;
import com.platform.ingestion.persistence.IncidentCircuitBreakerSnapshot;
import com.platform.ingestion.ratelimit.NoopRateLimiter;
import com.platform.ingestion.support.BlockingProcessor;
import com.platform.ingestion.support.RecordingProcessor;
import com.platform.ingestion.support.TestEvents;
import com.platform.ingestion.worker.EventProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class HttpApiIntegrationTest {

    private final ObjectMapper mapper = JsonSupport.createObjectMapper();
    private HttpClient client;
    private IngestionRuntime runtime;

    @BeforeEach
    void setUp() {
        client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build();
    }

    @AfterEach
    void tearDown() {
        if (runtime != null) {
            runtime.shutdown();
            runtime = null;
        }
    }

    @Test
    void healthzReportsRunningCountersAndCapacity() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));

        HttpResponse<String> response = get("/healthz");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type").orElse(""))
                .startsWith("application/json");
        JsonNode body = mapper.readTree(response.body());
        assertThat(body.get("status").asText()).isEqualTo("RUNNING");
        assertThat(body.get("queueSize").asInt()).isZero();
        assertThat(body.get("queueCapacity").asInt()).isEqualTo(10);
        assertThat(body.get("acceptedCount").asLong()).isZero();
        assertThat(body.has("incidentCircuitBreaker")).isFalse();

        JsonNode metrics = requestMetrics(body);
        assertThat(metrics.get("requestsReceived").asLong()).isZero();
        assertThat(metrics.get("requestsAdmitted").asLong()).isZero();
        assertThat(metrics.get("requestsRejected").asLong()).isZero();
        assertThat(metrics.get("bytesRead").asLong()).isZero();
        assertThat(metrics.get("inFlightRequests").asInt()).isZero();
        assertThat(metrics.get("requestLatency").get("count").asLong()).isZero();
        assertThat(metrics.get("rejectionsByReason").get("queue_full").asLong()).isZero();
    }

    @Test
    void healthzExposesIncidentCircuitBreakerSnapshotWhenWired() throws Exception {
        runtime = new IngestionRuntime(
                defaultConfig(10, 1),
                new RecordingProcessor(0),
                NoopRateLimiter.INSTANCE,
                null,
                () -> new IncidentCircuitBreakerSnapshot(
                        "incident-db-write", "OPEN", 50f, 0f, 10, 5, 5, 0, 4));
        runtime.start();

        JsonNode breaker = mapper.readTree(get("/healthz").body())
                .get("incidentCircuitBreaker");

        assertThat(breaker).isNotNull();
        assertThat(breaker.get("name").asText()).isEqualTo("incident-db-write");
        assertThat(breaker.get("state").asText()).isEqualTo("OPEN");
        assertThat(breaker.get("failureRate").asDouble()).isEqualTo(50.0);
        assertThat(breaker.get("failedCalls").asInt()).isEqualTo(5);
        assertThat(breaker.get("notPermittedCalls").asLong()).isEqualTo(4);
    }

    @Test
    void healthzExposesConsumerMetricsWhenWired() throws Exception {
        ConsumerMetrics consumerMetrics = new ConsumerMetrics();
        consumerMetrics.recordPoll(2);
        consumerMetrics.recordProcessed();
        consumerMetrics.recordRetryPublished();
        consumerMetrics.updateLag(java.util.Map.of("events.raw.v1-0", 7L));
        runtime = new IngestionRuntime(
                defaultConfig(10, 1),
                new RecordingProcessor(0),
                NoopRateLimiter.INSTANCE,
                null,
                null,
                () -> consumerMetrics.snapshot(3, 1));
        runtime.start();

        JsonNode consumer = mapper.readTree(get("/healthz").body())
                .get("consumerMetrics");

        assertThat(consumer).isNotNull();
        assertThat(consumer.get("recordsConsumed").asLong()).isEqualTo(2);
        assertThat(consumer.get("recordsProcessed").asLong()).isEqualTo(1);
        assertThat(consumer.get("retryPublished").asLong()).isEqualTo(1);
        assertThat(consumer.get("workerQueueDepth").asInt()).isEqualTo(3);
        assertThat(consumer.get("activeWorkers").asInt()).isEqualTo(1);
        assertThat(consumer.get("lagByPartition").get("events.raw.v1-0").asLong())
                .isEqualTo(7);
    }

    @Test
    void validEventReturns202AndIsProcessed() throws Exception {
        RecordingProcessor processor = new RecordingProcessor(1);
        start(defaultConfig(10, 1), processor);

        HttpResponse<String> response = postEvents(TestEvents.validBody(), "application/json");

        assertThat(response.statusCode()).isEqualTo(202);
        assertThat(response.headers().firstValue("Content-Type").orElse(""))
                .startsWith("application/json");
        JsonNode accepted = mapper.readTree(response.body());
        assertThat(accepted.get("eventId").asText()).isEqualTo("evt-101");
        assertThat(accepted.get("status").asText()).isEqualTo("QUEUED");
        assertThat(processor.awaitProcessed(2_000)).isTrue();

        JsonNode health = mapper.readTree(get("/healthz").body());
        assertThat(health.get("acceptedCount").asLong()).isEqualTo(1);
        assertThat(health.get("processedCount").asLong()).isEqualTo(1);
        assertThat(health.get("failedCount").asLong()).isZero();
        assertThat(health.get("queueSize").asInt()).isZero();

        JsonNode metrics = requestMetrics(health);
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestsAdmitted").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestsRejected").asLong()).isZero();
        assertThat(metrics.get("bytesRead").asLong())
                .isEqualTo(TestEvents.validBody().getBytes(StandardCharsets.UTF_8).length);
        assertThat(metrics.get("inFlightRequests").asInt()).isZero();
        assertThat(metrics.get("requestLatency").get("count").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestLatency").get("p50Micros").asLong()).isPositive();
    }

    @Test
    void malformedJsonReturns400() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));

        HttpResponse<String> response = postEvents("{\"eventId\":", "application/json");

        assertProblem(response, 400, "urn:problem:ingestion:malformed-request");
    }

    @Test
    void invalidTimestampReturns400() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));
        String body = TestEvents.validBody().replace(TestEvents.TIMESTAMP, "not-a-timestamp");

        HttpResponse<String> response = postEvents(body, "application/json");

        assertProblem(response, 400, "urn:problem:ingestion:malformed-request");
        assertThat(mapper.readTree(response.body()).get("detail").asText())
                .contains("ISO-8601");
    }

    @Test
    void emptyBodyReturns400() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));

        HttpResponse<String> response = postEvents("", "application/json");

        assertProblem(response, 400, "urn:problem:ingestion:malformed-request");
    }

    @Test
    void fieldValidationCollectsFieldErrorsAndReturns422() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));
        String body = """
                {"eventId":"evt-bad","unexpected":true,"payload":{}}
                """;

        HttpResponse<String> response = postEvents(body, "application/json");

        assertProblem(response, 422, "urn:problem:ingestion:validation-failed");
        JsonNode problem = mapper.readTree(response.body());
        assertThat(problem.get("errors")).isNotNull();
        assertThat(problem.get("errors")).hasSize(4);
        assertThat(problem.get("errors").findValuesAsText("field"))
                .contains("eventType", "timestamp", "source", "unexpected");
    }

    @Test
    void payloadOverConfiguredByteLimitReturns422() throws Exception {
        start(new IngestionConfig(0, 16, 10, 1, 64 * 1024, 10, 32, 20, 0, 0, 5_000, false),
                new RecordingProcessor(0));

        HttpResponse<String> response = postEvents(TestEvents.validBody(), "application/json");

        assertProblem(response, 422, "urn:problem:ingestion:validation-failed");
        assertThat(mapper.readTree(response.body()).get("errors").toString())
                .contains("bytes");
    }

    @Test
    void payloadOverConfiguredDepthReturns422() throws Exception {
        start(new IngestionConfig(0, 16, 10, 1, 64 * 1024, 32 * 1024, 2, 20, 0, 0, 5_000, false),
                new RecordingProcessor(0));
        String body = """
                {"eventId":"evt-deep","eventType":"type","timestamp":"2026-11-16T12:00:00Z",
                 "source":"source","payload":{"a":{"b":1}}}
                """;

        HttpResponse<String> response = postEvents(body, "application/json");

        assertProblem(response, 422, "urn:problem:ingestion:validation-failed");
        assertThat(mapper.readTree(response.body()).get("errors").toString())
                .contains("levels deep");
    }

    @Test
    void bodyAtExactLimitIsAcceptedAndOneByteOverIsRejected() throws Exception {
        int maxBody = 1_024;
        start(new IngestionConfig(0, 16, 10, 1, maxBody, maxBody, 32, 20, 0, 0, 5_000, false),
                new RecordingProcessor(2));
        String base = TestEvents.validBody();
        assertThat(base.getBytes(StandardCharsets.UTF_8).length).isLessThan(maxBody);

        String exact = base + " ".repeat(maxBody - base.getBytes(StandardCharsets.UTF_8).length);
        assertThat(exact.getBytes(StandardCharsets.UTF_8)).hasSize(maxBody);
        assertThat(postEvents(exact, "application/json").statusCode()).isEqualTo(202);

        HttpResponse<String> over = postEvents(exact + " ", "application/json");
        assertProblem(over, 413, "urn:problem:ingestion:payload-too-large");
    }

    @Test
    void requestMetricsClassifyMalformedValidationAndMediaTypeRejections() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));

        assertProblem(postEvents("{\"eventId\":", "application/json"),
                400, "urn:problem:ingestion:malformed-request");
        assertProblem(postEvents("""
                {"eventId":"evt-bad","unexpected":true,"payload":{}}
                """, "application/json"),
                422, "urn:problem:ingestion:validation-failed");
        assertProblem(postEvents(TestEvents.validBody(), "text/plain"),
                415, "urn:problem:ingestion:unsupported-media-type");

        JsonNode metrics = requestMetrics(mapper.readTree(get("/healthz").body()));
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(3);
        assertThat(metrics.get("requestsAdmitted").asLong()).isZero();
        assertThat(metrics.get("requestsRejected").asLong()).isEqualTo(3);
        assertThat(metrics.get("rejectionsByReason").get("malformed_request").asLong()).isEqualTo(1);
        assertThat(metrics.get("rejectionsByReason").get("field_validation").asLong()).isEqualTo(1);
        assertThat(metrics.get("rejectionsByReason").get("unsupported_media_type").asLong()).isEqualTo(1);
        assertThat(metrics.get("inFlightRequests").asInt()).isZero();
        assertThat(metrics.get("requestLatency").get("count").asLong()).isEqualTo(3);
    }

    @Test
    void oversizedDeclaredBodyReturns413() throws Exception {
        start(new IngestionConfig(0, 16, 10, 1, 256, 200, 32, 20, 0, 0, 5_000, false),
                new RecordingProcessor(0));
        String body = TestEvents.validBody() + " ".repeat(300);

        HttpResponse<String> response = postEvents(body, "application/json");

        assertProblem(response, 413, "urn:problem:ingestion:payload-too-large");

        JsonNode metrics = requestMetrics(mapper.readTree(get("/healthz").body()));
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestsAdmitted").asLong()).isZero();
        assertThat(metrics.get("requestsRejected").asLong()).isEqualTo(1);
        assertThat(metrics.get("bytesRead").asLong()).isZero();
        assertThat(metrics.get("rejectionsByReason").get("payload_too_large").asLong()).isEqualTo(1);
    }

    @Test
    void chunkedOversizedBodyReturns413WithoutTrustingContentLength() throws Exception {
        start(new IngestionConfig(0, 16, 10, 1, 256, 200, 32, 20, 0, 0, 5_000, false),
                new RecordingProcessor(0));
        byte[] body = (TestEvents.validBody() + " ".repeat(300)).getBytes(StandardCharsets.UTF_8);
        HttpRequest request = HttpRequest.newBuilder(uri("/events"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(body)))
                .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

        assertProblem(response, 413, "urn:problem:ingestion:payload-too-large");

        JsonNode metrics = requestMetrics(mapper.readTree(get("/healthz").body()));
        assertThat(metrics.get("bytesRead").asLong()).isGreaterThan(256);
        assertThat(metrics.get("rejectionsByReason").get("payload_too_large").asLong()).isEqualTo(1);
    }

    @Test
    void unsupportedContentTypeReturns415() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));

        HttpResponse<String> response = postEvents(TestEvents.validBody(), "text/plain");

        assertProblem(response, 415, "urn:problem:ingestion:unsupported-media-type");
    }

    @Test
    void missingContentTypeReturns415() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));

        HttpResponse<String> response = postEvents(TestEvents.validBody(), null);

        assertProblem(response, 415, "urn:problem:ingestion:unsupported-media-type");
    }

    @Test
    void unsupportedContentEncodingReturns415() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));
        HttpRequest request = HttpRequest.newBuilder(uri("/events"))
                .header("Content-Type", "application/json")
                .header("Content-Encoding", "gzip")
                .POST(HttpRequest.BodyPublishers.ofString(TestEvents.validBody()))
                .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

        assertProblem(response, 415, "urn:problem:ingestion:unsupported-media-type");
    }

    @Test
    void durableAdmissionPersistsBefore202() throws Exception {
        List<String> persisted = new ArrayList<>();
        runtime = new IngestionRuntime(
                defaultConfig(10, 1),
                new RecordingProcessor(1),
                NoopRateLimiter.INSTANCE,
                null,
                null,
                null,
                new com.platform.ingestion.incident.InMemoryIncidentStore(),
                event -> persisted.add(event.eventId()));
        runtime.start();

        HttpResponse<String> response = postEvents(TestEvents.validBody(), "application/json");

        assertThat(response.statusCode()).isEqualTo(202);
        assertThat(persisted).containsExactly("evt-101");
    }

    @Test
    void durabilityFailureReturns503WithRetryAfterOneSecond() throws Exception {
        runtime = new IngestionRuntime(
                defaultConfig(10, 1),
                new RecordingProcessor(1),
                NoopRateLimiter.INSTANCE,
                null,
                null,
                null,
                new com.platform.ingestion.incident.InMemoryIncidentStore(),
                event -> {
                    throw new com.platform.ingestion.service.DurableAdmissionException(
                            "event_store_unavailable", null);
                });
        runtime.start();

        HttpResponse<String> response = postEvents(TestEvents.validBody(), "application/json");

        assertProblem(response, 503, "urn:problem:ingestion:durability-unavailable");
        assertThat(response.headers().firstValue("Retry-After").orElse("")).isEqualTo("1");
        JsonNode metrics = requestMetrics(mapper.readTree(get("/healthz").body()));
        assertThat(metrics.get("rejectionsByReason").get("durability_unavailable").asLong())
                .isEqualTo(1);
    }

    @Test
    void queueFullReturns503WithRetryAfterOneSecond() throws Exception {
        BlockingProcessor processor = new BlockingProcessor(2);
        start(new IngestionConfig(0, 16, 1, 1, 64 * 1024, 32 * 1024, 32, 20, 0, 0, 5_000, false),
                processor);

        assertThat(postEvents(TestEvents.body("evt-1"), "application/json").statusCode())
                .isEqualTo(202);
        assertThat(processor.awaitStarted(2_000)).isTrue();
        assertThat(postEvents(TestEvents.body("evt-2"), "application/json").statusCode())
                .isEqualTo(202);

        HttpResponse<String> full = postEvents(TestEvents.body("evt-3"), "application/json");
        assertProblem(full, 503, "urn:problem:ingestion:queue-full");
        assertThat(full.headers().firstValue("Retry-After").orElse("")).isEqualTo("1");

        processor.release();
        assertThat(processor.awaitProcessed(2_000)).isTrue();
        JsonNode health = mapper.readTree(get("/healthz").body());
        assertThat(health.get("acceptedCount").asLong()).isEqualTo(2);
        assertThat(health.get("rejectedCount").asLong()).isEqualTo(1);
        assertThat(health.get("processedCount").asLong()).isEqualTo(2);

        JsonNode metrics = requestMetrics(health);
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(3);
        assertThat(metrics.get("requestsAdmitted").asLong()).isEqualTo(2);
        assertThat(metrics.get("requestsRejected").asLong()).isEqualTo(1);
        assertThat(metrics.get("rejectionsByReason").get("queue_full").asLong()).isEqualTo(1);
        assertThat(metrics.get("inFlightRequests").asInt()).isZero();
        assertThat(metrics.get("requestLatency").get("count").asLong()).isEqualTo(3);
        assertThat(metrics.get("bytesRead").asLong())
                .isEqualTo(3L * TestEvents.body("evt-1").getBytes(StandardCharsets.UTF_8).length);
    }

    @Test
    void stoppingReturns503AndHealthReflectsStop() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));
        runtime.lifecycle().beginShutdown();

        HttpResponse<String> response = postEvents(TestEvents.validBody(), "application/json");
        assertProblem(response, 503, "urn:problem:ingestion:stopping");
        assertThat(response.headers().firstValue("Retry-After").orElse("")).isEqualTo("5");

        HttpResponse<String> health = get("/healthz");
        assertThat(health.statusCode()).isEqualTo(503);
        JsonNode body = mapper.readTree(health.body());
        assertThat(body.get("status").asText()).isEqualTo("STOPPING");
        assertThat(body.get("shutdownRejectedCount").asLong()).isEqualTo(1);

        JsonNode metrics = requestMetrics(body);
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestsAdmitted").asLong()).isZero();
        assertThat(metrics.get("requestsRejected").asLong()).isEqualTo(1);
        assertThat(metrics.get("rejectionsByReason").get("stopping").asLong()).isEqualTo(1);
        assertThat(metrics.get("inFlightRequests").asInt()).isZero();
    }

    @Test
    void methodAndPathErrorsUseProblemJson() throws Exception {
        start(defaultConfig(10, 1), new RecordingProcessor(0));

        HttpResponse<String> wrongMethod = get("/events");
        assertProblem(wrongMethod, 405, "urn:problem:ingestion:method-not-allowed");
        assertThat(wrongMethod.headers().firstValue("Allow").orElse("")).isEqualTo("POST");

        HttpRequest postHealth = HttpRequest.newBuilder(uri("/healthz"))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<String> wrongHealthMethod =
                client.send(postHealth, HttpResponse.BodyHandlers.ofString());
        assertProblem(wrongHealthMethod, 405, "urn:problem:ingestion:method-not-allowed");
        assertThat(wrongHealthMethod.headers().firstValue("Allow").orElse("")).isEqualTo("GET");

        HttpResponse<String> missing = get("/missing");
        assertProblem(missing, 404, "urn:problem:ingestion:not-found");

        JsonNode metrics = requestMetrics(mapper.readTree(get("/healthz").body()));
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestsAdmitted").asLong()).isZero();
        assertThat(metrics.get("requestsRejected").asLong()).isEqualTo(1);
        assertThat(metrics.get("rejectionsByReason").get("method_not_allowed").asLong()).isEqualTo(1);
        assertThat(metrics.get("requestLatency").get("count").asLong()).isEqualTo(1);
    }

    @Test
    void concurrentRequestHandlersRemainBoundedAndMetricsBalance() throws Exception {
        int requests = 32;
        RecordingProcessor processor = new RecordingProcessor(requests);
        start(defaultConfig(128, 2), processor);
        ExecutorService callers = Executors.newFixedThreadPool(8);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();

        try {
            for (int i = 0; i < requests; i++) {
                String body = TestEvents.body("evt-concurrent-" + i);
                futures.add(callers.submit(() -> {
                    startGate.await();
                    return postEvents(body, "application/json").statusCode();
                }));
            }
            startGate.countDown();

            for (Future<Integer> future : futures) {
                assertThat(future.get(5, TimeUnit.SECONDS)).isEqualTo(202);
            }
            assertThat(processor.awaitProcessed(5_000)).isTrue();
        } finally {
            callers.shutdownNow();
        }

        JsonNode metrics = requestMetrics(mapper.readTree(get("/healthz").body()));
        assertThat(metrics.get("requestsReceived").asLong()).isEqualTo(requests);
        assertThat(metrics.get("requestsAdmitted").asLong()).isEqualTo(requests);
        assertThat(metrics.get("requestsRejected").asLong()).isZero();
        assertThat(metrics.get("inFlightRequests").asInt()).isZero();
        assertThat(metrics.get("requestLatency").get("count").asLong()).isEqualTo(requests);
    }

    @Test
    void debugHeaderProvesHttpHandlersRunOnVirtualThreads() throws Exception {
        RecordingProcessor processor = new RecordingProcessor(1);
        start(new IngestionConfig(0, 16, 10, 1, 64 * 1024, 32 * 1024, 32, 20, 0, 0,
                5_000, true), processor);

        HttpResponse<String> health = get("/healthz");
        assertThat(health.headers().firstValue("X-Request-Thread-Virtual").orElse(""))
                .isEqualTo("true");

        HttpResponse<String> accepted = postEvents(TestEvents.validBody(), "application/json");
        assertThat(accepted.statusCode()).isEqualTo(202);
        assertThat(accepted.headers().firstValue("X-Request-Thread-Virtual").orElse(""))
                .isEqualTo("true");
    }

    private void start(IngestionConfig config, EventProcessor processor) {
        runtime = new IngestionRuntime(config, processor);
        runtime.start();
    }

    private static IngestionConfig defaultConfig(int queueCapacity, int workers) {
        return new IngestionConfig(
                0,
                16,
                queueCapacity,
                workers,
                64 * 1024,
                32 * 1024,
                32,
                20,
                0,
                0,
                5_000,
                false);
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + runtime.port() + path);
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(uri(path)).GET().build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postEvents(String body, String contentType) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri("/events"))
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (contentType != null) {
            builder.header("Content-Type", contentType);
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static JsonNode requestMetrics(JsonNode health) {
        JsonNode metrics = health.get("requestMetrics");
        assertThat(metrics).as("requestMetrics").isNotNull();
        return metrics;
    }

    private void assertProblem(HttpResponse<String> response, int status, String type) throws Exception {
        assertThat(response.statusCode()).isEqualTo(status);
        assertThat(response.headers().firstValue("Content-Type").orElse(""))
                .startsWith("application/problem+json");
        JsonNode problem = mapper.readTree(response.body());
        assertThat(problem.get("status").asInt()).isEqualTo(status);
        assertThat(problem.get("type").asText()).isEqualTo(type);
        assertThat(problem.get("detail").asText()).isNotBlank();
    }
}
