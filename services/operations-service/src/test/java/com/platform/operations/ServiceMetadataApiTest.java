package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class ServiceMetadataApiTest {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    private HttpServer server;
    private HttpClient client;
    private String base;

    @BeforeEach
    void start() throws Exception {
        InMemoryServiceMetadataRepository metadata = new InMemoryServiceMetadataRepository();
        server = new OpsHttpApi(mapper, new OpsService(mapper), null, null, metadata)
                .createServer(0);
        server.start();
        client = HttpClient.newHttpClient();
        base = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1";
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private HttpResponse<String> request(String method, String path, String tenant, String body)
            throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(base + path))
                .header("Content-Type", "application/json");
        if (tenant != null) {
            builder.header("X-Tenant-Id", tenant);
        }
        builder.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void serviceLifecycleIsTenantScoped() throws Exception {
        String service = """
                {"service_id":"unit:worker","host_id":"host-1","kind":"systemd",
                 "display_name":"Worker","state":"running"}
                """;
        assertThat(request("POST", "/services", "tenant-a", service).statusCode()).isEqualTo(201);
        assertThat(request("POST", "/services", "tenant-b", service.replace(
                "unit:worker", "unit:other")).statusCode()).isEqualTo(201);

        JsonNode listed = mapper.readTree(request("GET", "/services", "tenant-a", null).body());
        assertThat(listed.path("services")).hasSize(1);
        assertThat(listed.path("services").get(0).path("service_id").asText())
                .isEqualTo("unit:worker");

        String health = """
                {"check_id":"tcp","status":"up","consecutive_failures":0,"detail":""}
                """;
        assertThat(request("POST", "/services/unit:worker/health", "tenant-a", health)
                .statusCode()).isEqualTo(201);
        String instance = """
                {"instance_id":"inst-1","pid":42,"state":"running"}
                """;
        assertThat(request("POST", "/services/unit:worker/instances", "tenant-a", instance)
                .statusCode()).isEqualTo(201);
        String anomaly = """
                {"instance_id":"inst-1","metric_name":"cpu.percent","observed":90.0,
                 "baseline":2.0,"score":12.5,"severity":"critical","method":"ewma_median_mad",
                 "window_size":32,"detector_version":"svc-anomaly-v1",
                 "observed_at_unix_ms":1700000000000}
                """;
        assertThat(request("POST", "/services/unit:worker/anomalies", "tenant-a", anomaly)
                .statusCode()).isEqualTo(201);
        // The same sample is idempotent.
        assertThat(request("POST", "/services/unit:worker/anomalies", "tenant-a", anomaly)
                .statusCode()).isEqualTo(201);

        JsonNode detail = mapper.readTree(
                request("GET", "/services/unit:worker", "tenant-a", null).body());
        assertThat(detail.path("service").path("service_id").asText()).isEqualTo("unit:worker");
        assertThat(detail.path("instances")).hasSize(1);
        assertThat(detail.path("health")).hasSize(1);
        assertThat(detail.path("recent_anomalies")).hasSize(1);
        assertThat(detail.path("recent_anomalies").get(0).path("anomaly_id").asText())
                .matches("[0-9a-f]{64}");

        JsonNode anomalies = mapper.readTree(
                request("GET", "/services/unit:worker/anomalies", "tenant-a", null).body());
        assertThat(anomalies.path("anomalies")).hasSize(1);

        // Cross-tenant reads never see another tenant's service.
        assertThat(request("GET", "/services/unit:worker", "tenant-b", null).statusCode())
                .isEqualTo(404);
    }

    @Test
    void invalidInputsAreRejected() throws Exception {
        assertThat(request("GET", "/services", null, null).statusCode()).isEqualTo(400);
        assertThat(request("POST", "/services", "tenant-a", "{\"service_id\":\"bad id\"}")
                .statusCode()).isEqualTo(400);
        assertThat(request("POST", "/services/unit:x/health", "tenant-a",
                "{\"check_id\":\"tcp\",\"status\":\"broken\"}").statusCode()).isEqualTo(400);
        assertThat(request("POST", "/services/unit:x/anomalies", "tenant-a",
                "{\"instance_id\":\"i\",\"metric_name\":\"cpu.percent\",\"observed\":1,"
                        + "\"baseline\":1,\"score\":-1,\"severity\":\"critical\","
                        + "\"method\":\"m\",\"window_size\":8,\"detector_version\":\"v\"}")
                .statusCode()).isEqualTo(400);
        assertThat(request("DELETE", "/services", "tenant-a", null).statusCode()).isEqualTo(405);
        assertThat(request("GET", "/services/unit:x/unknown", "tenant-a", null).statusCode())
                .isEqualTo(404);
    }

    @Test
    void detectionRulesAndConfigsRoundTrip() throws Exception {
        String rule = """
                {"rule_id":"cpu-high","version":2,"metric_name":"cpu.percent",
                 "threshold":80.0,"enabled":true}
                """;
        assertThat(request("POST", "/detection/rules", "tenant-a", rule).statusCode())
                .isEqualTo(201);
        JsonNode rules = mapper.readTree(
                request("GET", "/detection/rules", "tenant-a", null).body());
        assertThat(rules.path("rules")).hasSize(1);
        assertThat(rules.path("rules").get(0).path("version").asInt()).isEqualTo(2);

        String config = """
                {"version":1,"window_size":32,"ewma_alpha":0.3,"mad_threshold":4.0,
                 "min_samples":8,"cooldown_seconds":300}
                """;
        assertThat(request("POST", "/detection/configs/svc-anomaly", "tenant-a", config)
                .statusCode()).isEqualTo(201);
        JsonNode read = mapper.readTree(
                request("GET", "/detection/configs/svc-anomaly", "tenant-a", null).body());
        assertThat(read.path("window_size").asInt()).isEqualTo(32);
        assertThat(request("GET", "/detection/configs/missing", "tenant-a", null).statusCode())
                .isEqualTo(404);
    }

    @Test
    void metadataRoutesAreAbsentWithoutARepository() throws Exception {
        HttpServer plain = new OpsHttpApi(mapper, new OpsService(mapper)).createServer(0);
        plain.start();
        try (HttpClient local = HttpClient.newHttpClient()) {
            String root = "http://127.0.0.1:" + plain.getAddress().getPort() + "/api/v1";
            HttpRequest request = HttpRequest.newBuilder(URI.create(root + "/services"))
                    .header("X-Tenant-Id", "tenant-a").GET().build();
            assertThat(local.send(request, HttpResponse.BodyHandlers.ofString()).statusCode())
                    .isEqualTo(404);
        } finally {
            plain.stop(0);
        }
    }
}
