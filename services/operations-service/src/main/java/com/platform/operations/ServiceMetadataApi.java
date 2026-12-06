package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Tenant-scoped REST routes for V4 service-observability metadata.
 *
 * Every collection response is bounded. Writes are explicit upserts with
 * validated contracts; there is no arbitrary SQL or free-form query.
 */
final class ServiceMetadataApi {
    private static final int MAX_BODY_BYTES = 64 * 1024;

    private final ObjectMapper mapper;
    private final ServiceMetadataRepository repository;

    ServiceMetadataApi(ObjectMapper mapper, ServiceMetadataRepository repository) {
        this.mapper = mapper;
        this.repository = repository;
    }

    boolean route(HttpExchange exchange, String path, String method, String tenant)
            throws IOException {
        String[] parts = path.split("/");
        // /api/v1/services[...] or /api/v1/detection/...
        if (parts.length >= 4 && parts[3].equals("services")) {
            services(exchange, parts, method, tenant);
            return true;
        }
        if (parts.length >= 4 && parts[3].equals("detection")) {
            detection(exchange, parts, method, tenant);
            return true;
        }
        return false;
    }

    private void services(HttpExchange exchange, String[] parts, String method, String tenant)
            throws IOException {
        if (parts.length == 4) {
            if (method.equals("GET")) {
                send(exchange, 200, Map.of("services", repository.services(tenant)));
            } else if (method.equals("POST")) {
                JsonNode body = body(exchange);
                Instant now = Instant.now();
                repository.upsertService(new ServiceModel.ManagedService(
                        tenant,
                        text(body, "service_id"),
                        text(body, "host_id"),
                        text(body, "kind"),
                        text(body, "display_name"),
                        text(body, "state"),
                        now,
                        now));
                send(exchange, 201, Map.of("status", "recorded"));
            } else {
                OpsHttpApi.fail(exchange, 405, "method_not_allowed");
            }
            return;
        }
        String serviceId = parts[4];
        if (parts.length == 5) {
            if (method.equals("GET")) {
                ServiceModel.ServiceDetail detail = repository.service(tenant, serviceId);
                if (detail == null) {
                    OpsHttpApi.fail(exchange, 404, "not_found");
                    return;
                }
                send(exchange, 200, detail);
            } else {
                OpsHttpApi.fail(exchange, 405, "method_not_allowed");
            }
            return;
        }
        String action = parts[5];
        if (parts.length != 6) {
            OpsHttpApi.fail(exchange, 404, "not_found");
            return;
        }
        switch (action) {
            case "health" -> {
                OpsHttpApi.requireMethod(exchange, method, "POST");
                JsonNode body = body(exchange);
                repository.recordHealth(new ServiceModel.HealthCheck(
                        tenant,
                        serviceId,
                        text(body, "check_id"),
                        text(body, "status"),
                        integer(body, "consecutive_failures"),
                        text(body, "detail"),
                        Instant.now()));
                send(exchange, 201, Map.of("status", "recorded"));
            }
            case "instances" -> {
                OpsHttpApi.requireMethod(exchange, method, "POST");
                JsonNode body = body(exchange);
                Instant now = Instant.now();
                repository.upsertInstance(new ServiceModel.ServiceInstance(
                        tenant,
                        serviceId,
                        text(body, "instance_id"),
                        integer(body, "pid"),
                        text(body, "state"),
                        now,
                        now));
                send(exchange, 201, Map.of("status", "recorded"));
            }
            case "anomalies" -> {
                if (method.equals("GET")) {
                    send(exchange, 200, Map.of(
                            "anomalies", repository.anomalies(tenant, serviceId, 50)));
                } else if (method.equals("POST")) {
                    JsonNode body = body(exchange);
                    String id = body.path("anomaly_id").asText("");
                    if (id.isEmpty()) {
                        id = anomalyId(tenant, serviceId, body);
                    }
                    repository.recordAnomaly(new ServiceModel.AnomalyEvent(
                            id,
                            tenant,
                            serviceId,
                            text(body, "instance_id"),
                            text(body, "metric_name"),
                            decimal(body, "observed"),
                            decimal(body, "baseline"),
                            decimal(body, "score"),
                            text(body, "severity"),
                            text(body, "method"),
                            integer(body, "window_size"),
                            text(body, "detector_version"),
                            Instant.now()));
                    send(exchange, 201, Map.of("status", "recorded"));
                } else {
                    OpsHttpApi.fail(exchange, 405, "method_not_allowed");
                }
            }
            default -> OpsHttpApi.fail(exchange, 404, "not_found");
        }
    }

    private void detection(HttpExchange exchange, String[] parts, String method, String tenant)
            throws IOException {
        if (parts.length == 5 && parts[4].equals("rules")) {
            if (method.equals("GET")) {
                send(exchange, 200, Map.of("rules", repository.rules(tenant)));
            } else if (method.equals("POST")) {
                JsonNode body = body(exchange);
                repository.upsertRule(new ServiceModel.DetectionRule(
                        tenant,
                        text(body, "rule_id"),
                        integer(body, "version"),
                        text(body, "metric_name"),
                        decimal(body, "threshold"),
                        body.path("enabled").asBoolean(false),
                        Instant.now()));
                send(exchange, 201, Map.of("status", "recorded"));
            } else {
                OpsHttpApi.fail(exchange, 405, "method_not_allowed");
            }
            return;
        }
        if (parts.length == 5 && parts[4].equals("configs")) {
            OpsHttpApi.requireMethod(exchange, method, "GET");
            send(exchange, 200, Map.of("config", repository.detectorConfig(
                    tenant, queryParam(exchange, "detector_id", "default"))));
            return;
        }
        if (parts.length == 6 && parts[4].equals("configs")) {
            if (method.equals("GET")) {
                ServiceModel.DetectorConfig config =
                        repository.detectorConfig(tenant, parts[5]);
                if (config == null) {
                    OpsHttpApi.fail(exchange, 404, "not_found");
                    return;
                }
                send(exchange, 200, config);
            } else if (method.equals("POST")) {
                JsonNode body = body(exchange);
                repository.upsertDetectorConfig(new ServiceModel.DetectorConfig(
                        tenant,
                        parts[5],
                        integer(body, "version"),
                        integer(body, "window_size"),
                        decimal(body, "ewma_alpha"),
                        decimal(body, "mad_threshold"),
                        integer(body, "min_samples"),
                        integer(body, "cooldown_seconds"),
                        Instant.now()));
                send(exchange, 201, Map.of("status", "recorded"));
            } else {
                OpsHttpApi.fail(exchange, 405, "method_not_allowed");
            }
            return;
        }
        OpsHttpApi.fail(exchange, 404, "not_found");
    }

    /**
     * Deterministic id for a sample without a caller-supplied id: SHA-256 over
     * the identity fields renders exactly 64 lowercase hex characters, so a
     * repeated sample is an idempotent insert.
     */
    private String anomalyId(String tenant, String serviceId, JsonNode body) {
        String canonical = String.join("\u001f",
                tenant,
                serviceId,
                text(body, "instance_id"),
                text(body, "metric_name"),
                Long.toString(body.path("observed_at_unix_ms").asLong(0)),
                Double.toString(decimal(body, "observed")),
                text(body, "detector_version"));
        try {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            StringBuilder output = new StringBuilder(64);
            for (byte value : digest) {
                output.append(String.format("%02x", value));
            }
            return output.toString();
        } catch (java.security.NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 unavailable", error);
        }
    }

    private JsonNode body(HttpExchange exchange) throws IOException {
        byte[] bytes = exchange.getRequestBody().readAllBytes();
        if (bytes.length > MAX_BODY_BYTES) {
            throw new IllegalArgumentException("body_too_large");
        }
        return mapper.readTree(bytes);
    }

    private static String queryParam(HttpExchange exchange, String name, String fallback) {
        String query = exchange.getRequestURI().getRawQuery();
        if (query == null) {
            return fallback;
        }
        for (String pair : query.split("&")) {
            String[] entry = pair.split("=", 2);
            if (entry.length == 2 && entry[0].equals(name)) {
                return java.net.URLDecoder.decode(entry[1], java.nio.charset.StandardCharsets.UTF_8);
            }
        }
        return fallback;
    }

    private static String text(JsonNode body, String field) {
        JsonNode value = body == null ? null : body.get(field);
        return value == null || value.isNull() ? "" : value.asText();
    }

    private static int integer(JsonNode body, String field) {
        JsonNode value = body == null ? null : body.get(field);
        return value == null || value.isNull() ? 0 : value.asInt();
    }

    private static double decimal(JsonNode body, String field) {
        JsonNode value = body == null ? null : body.get(field);
        return value == null || value.isNull() ? Double.NaN : value.asDouble();
    }

    private void send(HttpExchange exchange, int status, Object body) throws IOException {
        OpsHttpApi.send(exchange, status, mapper.writeValueAsBytes(body));
    }
}
