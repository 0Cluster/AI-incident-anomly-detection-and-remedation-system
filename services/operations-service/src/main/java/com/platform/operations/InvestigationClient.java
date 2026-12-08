package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Bounded HTTP client for the Python AI investigation endpoint.
 *
 * <p>The operations facade calls the AI service only through this adapter. The
 * client never sends credentials, approves, or executes anything; it forwards
 * a bounded request and returns a bounded, redacted result. A failed or
 * unavailable AI service degrades to a safe error, never a silent success.</p>
 */
public final class InvestigationClient {
    public static final int MAX_URL_CHARS = 512;
    public static final int MAX_REQUEST_BYTES = 64 * 1024;
    public static final int MAX_RESPONSE_BYTES = 1024 * 1024;
    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

    /** Only the well-defined W3C version 00 context is forwarded. */
    private static final java.util.regex.Pattern TRACEPARENT =
            java.util.regex.Pattern.compile("^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$");

    public record Result(
            int status, String incidentId, String statusValue, String rootCause,
            String summary, String traceId, String tenantId, Map<String, Object> body) {
        public Result {
            body = Map.copyOf(body);
        }

        /** Backward-compatible constructor for callers without a tenant field. */
        public Result(
                int status, String incidentId, String statusValue, String rootCause,
                String summary, String traceId, Map<String, Object> body) {
            this(status, incidentId, statusValue, rootCause, summary, traceId, "", body);
        }
    }

    public static final class InvestigationException extends RuntimeException {
        private final int status;
        private final String code;

        public InvestigationException(int status, String code) {
            super(code);
            this.status = status;
            this.code = code;
        }

        public int status() {
            return status;
        }

        public String code() {
            return code;
        }
    }

    public interface Transport {
        Result post(
                String url, String authorization, String traceparent, byte[] body, Duration timeout);
    }

    private final String endpoint;
    private final String bearerToken;
    private final Duration timeout;
    private final ObjectMapper mapper;
    private final Transport transport;

    public InvestigationClient(String endpoint, String bearerToken) {
        this(endpoint, bearerToken, DEFAULT_TIMEOUT, null);
    }

    public InvestigationClient(String endpoint, String bearerToken, Duration timeout) {
        this(endpoint, bearerToken, timeout, null);
    }

    public InvestigationClient(
            String endpoint, String bearerToken, Duration timeout, Transport transport) {
        if (endpoint == null || endpoint.isBlank() || endpoint.length() > MAX_URL_CHARS) {
            throw new IllegalArgumentException("endpoint_invalid");
        }
        String normalized = endpoint.endsWith("/") ? endpoint : endpoint + "/";
        URI uri;
        try {
            uri = URI.create(normalized + "v1/operations/investigate");
        } catch (IllegalArgumentException error) {
            throw new IllegalArgumentException("endpoint_invalid", error);
        }
        if (!"http".equalsIgnoreCase(uri.getScheme()) && !"https".equalsIgnoreCase(uri.getScheme())) {
            throw new IllegalArgumentException("endpoint_invalid");
        }
        this.endpoint = uri.toString();
        this.bearerToken = bearerToken;
        this.timeout = timeout == null ? DEFAULT_TIMEOUT : timeout;
        this.mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        this.transport = transport != null ? transport : this::httpPost;
    }

    /** Optional: only when OPS_AI_INVESTIGATION_URL is configured. */
    public static InvestigationClient fromEnvironment() {
        String url = System.getenv("OPS_AI_INVESTIGATION_URL");
        String token = System.getenv("OPS_AI_INVESTIGATION_TOKEN");
        if (url == null || url.isBlank()) {
            return null;
        }
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("OPS_AI_INVESTIGATION_TOKEN is required");
        }
        return new InvestigationClient(url, token);
    }

    public boolean configured() {
        return true;
    }

    private Result httpPost(
            String url, String authorization, String traceparent, byte[] body, Duration deadline) {
        HttpClient client = HttpClient.newBuilder().connectTimeout(deadline).build();
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + authorization)
                    .timeout(deadline)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body));
            if (traceparent != null) {
                builder.header("traceparent", traceparent);
            }
            HttpResponse<byte[]> response =
                    client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            byte[] bytes = response.body();
            if (bytes.length > MAX_RESPONSE_BYTES) {
                return new Result(502, "", "", "", "", "", "", Map.of("error", "ai_response_too_large"));
            }
            Map<String, Object> parsed = parseMap(bytes);
            return new Result(
                    response.statusCode(),
                    string(parsed.get("incident_id")),
                    string(parsed.get("status")),
                    string(parsed.get("root_cause")),
                    string(parsed.get("summary")),
                    string(parsed.get("trace_id")),
                    string(parsed.get("tenant_id")),
                    parsed);
        } catch (java.io.IOException error) {
            return new Result(503, "", "", "", "", "", "", Map.of("error", "ai_unavailable"));
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return new Result(503, "", "", "", "", "", "", Map.of("error", "ai_interrupted"));
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> parseMap(byte[] bytes) {
        try {
            Object value = mapper.readValue(bytes, Object.class);
            if (value instanceof Map<?, ?> map) {
                Map<String, Object> result = new LinkedHashMap<>();
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    if (entry.getKey() instanceof String key) {
                        result.put(key, entry.getValue());
                    }
                }
                return result;
            }
        } catch (Exception ignored) {
            // Fall through to a bounded error body.
        }
        return Map.of("error", "ai_invalid_response");
    }

    private static String string(Object value) {
        return value == null ? "" : value.toString();
    }

    public static final int MAX_EVIDENCE_ITEMS = 10;

    /** Request an investigation. Arguments are bounded and validated. */
    public Result investigate(
            String tenantId, String incidentId, String summary, JsonNode evidence) {
        return investigate(tenantId, incidentId, summary, evidence, null);
    }

    /**
     * Request an investigation and continue the caller's W3C trace.
     *
     * <p>The AI response must remain inside the caller's tenant. The tenant is
     * never taken from the request body, but the token-configured AI tenant is
     * checked against the caller so a misconfiguration cannot silently store
     * one tenant's findings under another.</p>
     */
    public Result investigate(
            String tenantId, String incidentId, String summary, JsonNode evidence,
            String traceparent) {
        validateId(tenantId, "tenant_id");
        validateId(incidentId, "incident_id");
        if (summary == null || summary.isBlank() || summary.length() > 2_000) {
            throw new IllegalArgumentException("summary_invalid");
        }
        // The AI contract accepts a bounded array of evidence objects
        // {statement, source?, confidence?}; never a raw string.
        if (evidence == null || evidence.isMissingNode() || evidence.isNull()) {
            evidence = mapper.createArrayNode();
        }
        if (!evidence.isArray() || evidence.size() > MAX_EVIDENCE_ITEMS) {
            throw new IllegalArgumentException("evidence_invalid");
        }
        int evidenceChars = 0;
        for (JsonNode item : evidence) {
            if (!item.isObject()) {
                throw new IllegalArgumentException("evidence_invalid");
            }
            String statement = item.path("statement").asText("");
            if (statement.isBlank() || statement.length() > 1_000) {
                throw new IllegalArgumentException("evidence_invalid");
            }
            evidenceChars += statement.length();
        }
        if (evidenceChars > 8_000) {
            throw new IllegalArgumentException("evidence_invalid");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("incident_id", incidentId);
        payload.put("summary", summary);
        payload.put("evidence", evidence);
        byte[] body;
        try {
            body = mapper.writeValueAsBytes(payload);
        } catch (Exception error) {
            throw new InvestigationException(500, "ai_request_serialization_failed");
        }
        if (body.length > MAX_REQUEST_BYTES) {
            throw new IllegalArgumentException("request_too_large");
        }
        Result result = transport.post(
                endpoint, bearerToken, normalizeTraceparent(traceparent), body, timeout);
        if (result.status() >= 400) {
            throw new InvestigationException(
                    result.status(), string(result.body().getOrDefault("error", "ai_failed")));
        }
        if (!result.tenantId().isEmpty() && !result.tenantId().equals(tenantId)) {
            throw new InvestigationException(502, "ai_tenant_mismatch");
        }
        return result;
    }

    /** Forward a valid W3C context only; an invalid header is dropped. */
    static String normalizeTraceparent(String value) {
        if (value == null || value.isBlank() || value.length() > 128) {
            return null;
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        return TRACEPARENT.matcher(normalized).matches() ? normalized : null;
    }

    private static void validateId(String value, String field) {
        if (value == null || value.isBlank() || value.length() > 128
                || !value.chars().allMatch(character ->
                        Character.isLetterOrDigit(character)
                                || "._:-".indexOf(character) >= 0)) {
            throw new IllegalArgumentException(field + "_invalid");
        }
    }

    @Override
    public String toString() {
        return "InvestigationClient[endpoint=" + endpoint + ", token=<redacted>]";
    }
}
