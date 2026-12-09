package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Bounded read-only HTTP client for the ingestion-service incident API.
 *
 * <p>The operator console talks only to the same-origin operations facade, so
 * this adapter forwards a tenant-scoped GET to the incident service. It never
 * mutates an incident, never sends a body, and never follows user-supplied
 * URLs. Credentials are read from the environment and redacted from
 * {@link #toString()}.</p>
 */
public final class IncidentClient {
    public static final int MAX_URL_CHARS = 512;
    public static final int MAX_RESPONSE_BYTES = 1024 * 1024;
    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(5);

    public record Response(int status, byte[] body) {}

    public static final class IncidentException extends RuntimeException {
        private final int status;
        private final String code;

        public IncidentException(int status, String code) {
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

    /** HTTP seam so tests do not need a listening socket. */
    public interface Transport {
        Response get(
                String url, String tenantId, String authorization, Duration timeout);
    }

    private final String endpoint;
    private final String bearerToken;
    private final Duration timeout;
    private final ObjectMapper mapper;
    private final Transport transport;

    public IncidentClient(String endpoint, String bearerToken) {
        this(endpoint, bearerToken, DEFAULT_TIMEOUT, null);
    }

    public IncidentClient(
            String endpoint, String bearerToken, Duration timeout, Transport transport) {
        if (endpoint == null || endpoint.isBlank() || endpoint.length() > MAX_URL_CHARS) {
            throw new IllegalArgumentException("endpoint_invalid");
        }
        String normalized = endpoint.endsWith("/") ? endpoint : endpoint + "/";
        URI uri;
        try {
            uri = URI.create(normalized);
        } catch (IllegalArgumentException error) {
            throw new IllegalArgumentException("endpoint_invalid", error);
        }
        if (!"http".equalsIgnoreCase(uri.getScheme())
                && !"https".equalsIgnoreCase(uri.getScheme())) {
            throw new IllegalArgumentException("endpoint_invalid");
        }
        if (uri.getQuery() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException("endpoint_invalid");
        }
        this.endpoint = uri.toString();
        this.bearerToken = bearerToken;
        this.timeout = timeout == null ? DEFAULT_TIMEOUT : timeout;
        this.mapper = new ObjectMapper();
        this.transport = transport != null ? transport : this::httpGet;
    }

    /** Optional: only when OPS_INCIDENT_URL is configured. */
    public static IncidentClient fromEnvironment() {
        String url = System.getenv("OPS_INCIDENT_URL");
        if (url == null || url.isBlank()) {
            return null;
        }
        String token = System.getenv("OPS_INCIDENT_TOKEN");
        return new IncidentClient(url, token == null || token.isBlank() ? null : token);
    }

    public JsonNode list(String tenantId) {
        return fetch(tenantId, "api/v1/incidents");
    }

    public JsonNode incident(String tenantId, String incidentId) {
        validateId(incidentId, "incident_id");
        return fetch(tenantId, "api/v1/incidents/" + incidentId);
    }

    public JsonNode timeline(String tenantId, String incidentId) {
        validateId(incidentId, "incident_id");
        return fetch(tenantId, "api/v1/incidents/" + incidentId + "/timeline");
    }

    private JsonNode fetch(String tenantId, String path) {
        validateId(tenantId, "tenant_id");
        Response response = transport.get(
                endpoint + path, tenantId, bearerToken, timeout);
        if (response.body() == null || response.body().length > MAX_RESPONSE_BYTES) {
            throw new IncidentException(502, "incident_response_too_large");
        }
        if (response.status() >= 400) {
            throw new IncidentException(
                    response.status(), errorCode(response.body(), response.status()));
        }
        JsonNode parsed;
        try {
            parsed = mapper.readTree(response.body());
        } catch (Exception error) {
            throw new IncidentException(502, "incident_invalid_response");
        }
        if (parsed == null || !parsed.isObject()) {
            throw new IncidentException(502, "incident_invalid_response");
        }
        return parsed;
    }

    private String errorCode(byte[] body, int status) {
        try {
            JsonNode parsed = mapper.readTree(body);
            String code = parsed == null ? "" : parsed.path("error").asText("");
            if (!code.isBlank() && code.length() <= 64) {
                return code;
            }
        } catch (Exception ignored) {
            // Fall through to a bounded status code.
        }
        return "incident_upstream_" + status;
    }

    private Response httpGet(
            String url, String tenantId, String authorization, Duration deadline) {
        HttpClient client = HttpClient.newBuilder().connectTimeout(deadline).build();
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                .header("X-Tenant-Id", tenantId)
                .header("Accept", "application/json")
                .timeout(deadline)
                .GET();
        if (authorization != null && !authorization.isBlank()) {
            builder.header("Authorization", "Bearer " + authorization);
        }
        try {
            HttpResponse<byte[]> response =
                    client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            byte[] bytes = response.body();
            if (bytes.length > MAX_RESPONSE_BYTES) {
                return new Response(502, null);
            }
            return new Response(response.statusCode(), bytes);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IncidentException(503, "incident_interrupted");
        } catch (java.io.IOException error) {
            throw new IncidentException(503, "incident_unavailable");
        }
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
        return "IncidentClient[endpoint=" + endpoint + ", token=<redacted>]";
    }
}
