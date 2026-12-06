package com.platform.ingestion.incident;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Versioned, tenant-scoped incident API over the JDK HttpServer. */
public final class IncidentApi {
    private static final int MAX_BODY_BYTES = 64 * 1024;

    private final ObjectMapper mapper;
    private final IncidentService service;

    public IncidentApi(ObjectMapper mapper, IncidentService service) {
        this.mapper = mapper;
        this.service = service;
    }

    public void handle(HttpExchange exchange) throws IOException {
        try {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod();
            String tenant = exchange.getRequestHeaders().getFirst("X-Tenant-Id");
            if (tenant == null || tenant.isBlank()) {
                fail(exchange, 400, "tenant_header_required");
                return;
            }
            String[] parts = path.split("/");
            // /api/v1/incidents[/id][/timeline|/transition]
            if (parts.length == 4) {
                if (method.equals("GET")) {
                    Map<String, String> query = query(exchange);
                    send(exchange, 200, Map.of("incidents", service.list(
                            tenant,
                            query.get("status"),
                            query.get("limit"),
                            query.get("offset"))));
                    return;
                }
                if (method.equals("POST")) {
                    JsonNode body = body(exchange);
                    String dedupe = text(body, "dedupe_key");
                    String incidentId = text(body, "incident_id");
                    if (incidentId == null || incidentId.isBlank()) {
                        incidentId = "inc-" + shortHash(tenant + "\u001f" + (
                                dedupe == null ? java.util.UUID.randomUUID().toString() : dedupe));
                    }
                    IncidentView created = service.create(
                            tenant,
                            incidentId,
                            text(body, "service_name"),
                            text(body, "title"),
                            text(body, "severity"),
                            dedupe,
                            text(body, "evidence_ref"));
                    send(exchange, 201, Map.of("incident", created));
                    return;
                }
                fail(exchange, 405, "method_not_allowed");
                return;
            }
            String incidentId = parts.length > 4 ? parts[4] : "";
            if (incidentId.isEmpty()) {
                fail(exchange, 404, "not_found");
                return;
            }
            String action = parts.length > 5 ? parts[5] : null;
            if (action == null) {
                requireMethod(exchange, method, "GET");
                send(exchange, 200, Map.of("incident", service.get(tenant, incidentId)));
                return;
            }
            if (action.equals("timeline") && parts.length == 6) {
                requireMethod(exchange, method, "GET");
                send(exchange, 200, Map.of("events", service.timeline(tenant, incidentId)));
                return;
            }
            if (action.equals("transition") && parts.length == 6 && method.equals("POST")) {
                JsonNode body = body(exchange);
                String actor = exchange.getRequestHeaders().getFirst("X-Operator-Id");
                if (actor == null || actor.isBlank()) {
                    actor = text(body, "actor");
                }
                long version = body.path("expected_version").asLong(-1);
                IncidentView updated = service.transition(
                        tenant,
                        incidentId,
                        text(body, "status"),
                        actor,
                        text(body, "evidence_ref"),
                        version);
                send(exchange, 200, Map.of("incident", updated));
                return;
            }
            fail(exchange, 404, "not_found");
        } catch (IncidentService.IncidentServiceException error) {
            fail(exchange, error.status(), error.code());
        } catch (IllegalArgumentException error) {
            fail(exchange, 400, error.getMessage());
        } catch (Exception error) {
            fail(exchange, 500, "internal_error");
        }
    }

    private JsonNode body(HttpExchange exchange) throws IOException {
        byte[] bytes = exchange.getRequestBody().readAllBytes();
        if (bytes.length > MAX_BODY_BYTES) {
            throw new IllegalArgumentException("body_too_large");
        }
        JsonNode node = mapper.readTree(bytes);
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("body_invalid");
        }
        return node;
    }

    private static String text(JsonNode body, String field) {
        JsonNode value = body.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }

    private static Map<String, String> query(HttpExchange exchange) {
        Map<String, String> result = new java.util.LinkedHashMap<>();
        String raw = exchange.getRequestURI().getRawQuery();
        if (raw == null || raw.length() > 4_096) {
            return result;
        }
        for (String pair : raw.split("&")) {
            String[] entry = pair.split("=", 2);
            if (entry.length == 2) {
                result.put(
                        URLDecoder.decode(entry[0], StandardCharsets.UTF_8),
                        URLDecoder.decode(entry[1], StandardCharsets.UTF_8));
            }
        }
        return result;
    }

    private static String shortHash(String value) {
        try {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(digest).substring(0, 16);
        } catch (java.security.NoSuchAlgorithmException error) {
            throw new IllegalStateException("sha256_unavailable", error);
        }
    }

    private static void requireMethod(HttpExchange exchange, String actual, String expected)
            throws IOException {
        if (!actual.equals(expected)) {
            fail(exchange, 405, "method_not_allowed");
        }
    }

    private void send(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    private static void fail(HttpExchange exchange, int status, String code) throws IOException {
        byte[] bytes = ("{\"error\":\"" + code.replace("\"", "") + "\"}")
                .getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }
}
