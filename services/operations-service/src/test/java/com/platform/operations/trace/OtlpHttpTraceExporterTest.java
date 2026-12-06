package com.platform.operations.trace;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class OtlpHttpTraceExporterTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicInteger status = new AtomicInteger(200);
    private final AtomicInteger requests = new AtomicInteger();
    private final CopyOnWriteArrayList<String> bodies = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private String endpoint;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/traces", exchange -> {
            requests.incrementAndGet();
            bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            int response = status.get();
            exchange.sendResponseHeaders(response, -1);
            exchange.close();
        });
        server.start();
        endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private static SpanData span(String name, Map<String, String> attributes) {
        long start = System.currentTimeMillis() * 1_000_000L;
        return new SpanData(
                "4bf92f3577b34da6a3ce929d0e0e4736",
                "00f067aa0ba902b7",
                "parent",
                name,
                start,
                start + 1_000_000,
                "ok",
                attributes);
    }

    private OtlpHttpTraceExporter exporter(int retries, int batch) {
        return new OtlpHttpTraceExporter(
                mapper,
                endpoint,
                "operations-service",
                Map.of("x-scope", "test"),
                Duration.ofSeconds(2),
                retries,
                0,
                batch);
    }

    @Test
    void postsBoundedRedactedOtlpJson() throws Exception {
        OtlpHttpTraceExporter exporter = exporter(0, 8);
        exporter.export(List.of(span("HTTP GET", Map.of(
                "authorization", "Bearer secret",
                "http.status_code", "200",
                "detail", "x".repeat(5_000)))));

        assertThat(exporter.exportedSpans()).isEqualTo(1);
        assertThat(exporter.droppedSpans()).isZero();
        assertThat(requests).hasValue(1);
        JsonNode document = mapper.readTree(bodies.get(0));
        JsonNode otlpSpan = document.path("resourceSpans").get(0)
                .path("scopeSpans").get(0).path("spans").get(0);
        assertThat(otlpSpan.path("traceId").asText()).isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
        assertThat(otlpSpan.path("kind").asInt()).isEqualTo(2);
        assertThat(otlpSpan.path("status").path("code").asInt()).isEqualTo(1);
        assertThat(otlpSpan.path("startTimeUnixNano").asText()).isNotBlank();

        Map<String, String> attributes = new java.util.LinkedHashMap<>();
        for (JsonNode attribute : otlpSpan.path("attributes")) {
            attributes.put(attribute.path("key").asText(), attribute.path("value").path("stringValue").asText());
        }
        assertThat(attributes.get("authorization")).isEqualTo("[REDACTED]");
        assertThat(attributes.get("detail")).hasSize(OtlpHttpTraceExporter.MAX_ATTRIBUTE_CHARS);
        assertThat(attributes.get("http.status_code")).isEqualTo("200");

        JsonNode resourceAttributes = document.path("resourceSpans").get(0)
                .path("resource").path("attributes");
        assertThat(resourceAttributes.toString()).contains("operations-service");
    }

    @Test
    void retriesRetryableStatusThenSucceeds() {
        status.set(503);
        OtlpHttpTraceExporter exporter = new OtlpHttpTraceExporter(
                mapper,
                endpoint,
                "operations-service",
                Map.of(),
                Duration.ofSeconds(2),
                2,
                100,
                8);
        Thread flipper = new Thread(() -> {
            try {
                Thread.sleep(150);
            } catch (InterruptedException ignored) {
                return;
            }
            status.set(200);
        });
        flipper.start();
        exporter.export(List.of(span("HTTP GET", Map.of())));
        assertThat(exporter.exportedSpans()).isEqualTo(1);
        assertThat(requests.get()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void nonRetryableFailuresAreIsolatedAndCounted() {
        status.set(400);
        OtlpHttpTraceExporter exporter = exporter(2, 8);
        exporter.export(List.of(span("HTTP GET", Map.of()), span("HTTP POST", Map.of())));
        assertThat(exporter.exportedSpans()).isZero();
        assertThat(exporter.droppedSpans()).isEqualTo(2);
        assertThat(exporter.lastError()).isEqualTo("http_400");
        assertThat(requests).hasValue(1);
    }

    @Test
    void batchSizeIsCapped() {
        OtlpHttpTraceExporter exporter = exporter(0, 2);
        List<SpanData> spans = new ArrayList<>();
        for (int index = 0; index < 5; index++) {
            spans.add(span("span-" + index, Map.of()));
        }
        exporter.export(spans);
        assertThat(exporter.exportedSpans()).isEqualTo(2);
    }

    @Test
    void endpointWithTracesSuffixIsNotDoubled() {
        OtlpHttpTraceExporter exporter = new OtlpHttpTraceExporter(
                mapper,
                endpoint + "/v1/traces",
                "operations-service",
                Map.of(),
                Duration.ofSeconds(2),
                0,
                0,
                8);
        exporter.export(List.of(span("HTTP GET", Map.of())));
        assertThat(requests).hasValue(1);
    }
}
