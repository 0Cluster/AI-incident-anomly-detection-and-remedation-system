package com.platform.operations.trace;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Minimal OTLP/HTTP JSON trace exporter.
 *
 * <p>It sends at most {@code maxBatch} spans per request, retries only
 * retryable HTTP statuses a bounded number of times, and never throws into the
 * request path. Attribute keys that look sensitive are redacted. No span
 * carries request bodies, headers, credentials, or tool results.</p>
 */
public final class OtlpHttpTraceExporter implements TraceExporter {
    public static final int MAX_BATCH = 256;
    public static final int MAX_ATTRIBUTE_CHARS = 2_000;

    private static final Map<String, String> SENSITIVE = Map.of(
            "authorization", "[REDACTED]",
            "token", "[REDACTED]",
            "api_key", "[REDACTED]",
            "password", "[REDACTED]",
            "secret", "[REDACTED]",
            "prompt", "[REDACTED]",
            "content", "[REDACTED]",
            "evidence", "[REDACTED]");

    private final ObjectMapper mapper;
    private final URI uri;
    private final String serviceName;
    private final Map<String, String> headers;
    private final HttpClient client;
    private final int maxRetries;
    private final long retryDelayMs;
    private final int maxBatch;
    private long exportedSpans;
    private long droppedSpans;
    private String lastError;

    public OtlpHttpTraceExporter(
            ObjectMapper mapper,
            String endpoint,
            String serviceName,
            Map<String, String> headers,
            Duration timeout,
            int maxRetries,
            long retryDelayMs,
            int maxBatch) {
        this.mapper = mapper;
        String base = endpoint.endsWith("/") ? endpoint.substring(0, endpoint.length() - 1) : endpoint;
        this.uri = URI.create(base.endsWith("/v1/traces") ? base : base + "/v1/traces");
        this.serviceName = bound(serviceName, 128);
        this.headers = Map.copyOf(headers);
        this.client = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        this.maxRetries = Math.max(0, Math.min(maxRetries, 5));
        this.retryDelayMs = Math.max(0, Math.min(retryDelayMs, 5_000));
        this.maxBatch = Math.max(1, Math.min(maxBatch, MAX_BATCH));
        this.timeout = timeout;
    }

    private final Duration timeout;

    public synchronized long exportedSpans() {
        return exportedSpans;
    }

    public synchronized long droppedSpans() {
        return droppedSpans;
    }

    public synchronized String lastError() {
        return lastError;
    }

    @Override
    public void export(List<SpanData> spans) {
        if (spans.isEmpty()) {
            return;
        }
        List<SpanData> batch = spans.subList(0, Math.min(spans.size(), maxBatch));
        byte[] payload;
        try {
            payload = mapper.writeValueAsBytes(document(batch));
        } catch (Exception error) {
            recordDropped(batch.size(), "serialization");
            return;
        }
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                        .timeout(timeout)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(payload));
                for (Map.Entry<String, String> header : headers.entrySet()) {
                    builder.header(header.getKey(), header.getValue());
                }
                HttpResponse<String> response = client.send(
                        builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (response.statusCode() < 300) {
                    synchronized (this) {
                        exportedSpans += batch.size();
                        lastError = null;
                    }
                    return;
                }
                synchronized (this) {
                    lastError = "http_" + response.statusCode();
                }
                if (!retryable(response.statusCode()) || attempt == maxRetries) {
                    recordDropped(batch.size(), lastError);
                    return;
                }
            } catch (Exception error) {
                synchronized (this) {
                    lastError = error.getClass().getSimpleName();
                }
                if (attempt == maxRetries) {
                    recordDropped(batch.size(), lastError);
                    return;
                }
            }
            if (retryDelayMs > 0) {
                try {
                    Thread.sleep(retryDelayMs * (1L << Math.min(attempt, 5)));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    recordDropped(batch.size(), "interrupted");
                    return;
                }
            }
        }
    }

    private static boolean retryable(int status) {
        return status == 429 || status == 500 || status == 502 || status == 503 || status == 504;
    }

    private synchronized void recordDropped(int count, String reason) {
        droppedSpans += count;
        lastError = reason;
    }

    private Map<String, Object> document(List<SpanData> spans) {
        List<Map<String, Object>> otlpSpans = new ArrayList<>(spans.size());
        for (SpanData span : spans) {
            Map<String, Object> entry = new java.util.LinkedHashMap<>();
            entry.put("traceId", span.traceId());
            entry.put("spanId", span.spanId());
            if (span.parentSpanId() != null && !span.parentSpanId().isEmpty()) {
                entry.put("parentSpanId", span.parentSpanId());
            }
            entry.put("name", bound(span.name(), 512));
            entry.put("kind", 2);
            entry.put("startTimeUnixNano", Long.toUnsignedString(span.startUnixNano()));
            entry.put("endTimeUnixNano", Long.toUnsignedString(span.endUnixNano()));
            entry.put("attributes", attributes(span.attributes()));
            entry.put("status", Map.of("code", span.status().equals("error") ? 2 : 1));
            otlpSpans.add(entry);
        }
        return Map.of(
                "resourceSpans",
                List.of(Map.of(
                        "resource",
                        Map.of("attributes", attributes(Map.of(
                                "service.name", serviceName,
                                "telemetry.sdk.language", "java"))),
                        "scopeSpans",
                        List.of(Map.of("spans", otlpSpans)))));
    }

    private static List<Map<String, Object>> attributes(Map<String, String> attributes) {
        List<Map<String, Object>> result = new ArrayList<>(attributes.size());
        for (Map.Entry<String, String> attribute : attributes.entrySet()) {
            String key = bound(attribute.getKey(), 128);
            String value = SENSITIVE.getOrDefault(
                    attribute.getKey().toLowerCase(java.util.Locale.ROOT),
                    bound(attribute.getValue(), MAX_ATTRIBUTE_CHARS));
            result.add(Map.of("key", key, "value", Map.of("stringValue", value)));
        }
        return result;
    }

    private static String bound(String value, int max) {
        if (value == null) {
            return "";
        }
        return value.length() <= max ? value : value.substring(0, max);
    }

    @Override
    public void close() {
        try {
            client.close();
        } catch (Exception ignored) {
            // Shutdown is best effort.
        }
    }
}
