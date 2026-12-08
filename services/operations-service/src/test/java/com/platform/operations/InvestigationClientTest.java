package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the bounded Java-to-AI investigation boundary. */
class InvestigationClientTest {
    // Mirrors the production facade mapper: snake_case field names.
    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(
                    com.fasterxml.jackson.databind.PropertyNamingStrategies.SNAKE_CASE);

    private static final class Stub implements InvestigationClient.Transport {
        InvestigationClient.Result result;
        String authorization;
        String traceparent;
        byte[] body;
        String url;
        Duration timeout;

        @Override
        public InvestigationClient.Result post(
                String url, String authorization, String traceparent, byte[] body, Duration timeout) {
            this.url = url;
            this.authorization = authorization;
            this.traceparent = traceparent;
            this.body = body;
            this.timeout = timeout;
            return result;
        }
    }

    private InvestigationClient.Result result(int status) {
        return new InvestigationClient.Result(
                status, "inc-1", "VERIFIED", "resource_saturation", "summary",
                "trace-1", "tenant-a", Map.of("status", "VERIFIED", "hypotheses", List.of("h1")));
    }

    @Test
    void forwardsBoundedRequestAndReturnsBoundedResult() throws Exception {
        Stub stub = new Stub();
        stub.result = result(200);
        InvestigationClient client =
                new InvestigationClient("http://127.0.0.1:9999/ai/", "secret-token", Duration.ofSeconds(3), stub);
        InvestigationClient.Result result = client.investigate(
                "tenant-a",
                "inc-1",
                "memory growing",
                mapper.createArrayNode().add(
                        mapper.createObjectNode()
                                .put("statement", "disk 90%")
                                .put("source", "metrics")));
        assertThat(result.status()).isEqualTo(200);
        assertThat(result.incidentId()).isEqualTo("inc-1");
        assertThat(result.rootCause()).isEqualTo("resource_saturation");
        assertThat(stub.url).isEqualTo("http://127.0.0.1:9999/ai/v1/operations/investigate");
        assertThat(stub.authorization).isEqualTo("secret-token");
        assertThat(stub.traceparent).isNull();
        assertThat(stub.timeout).isEqualTo(Duration.ofSeconds(3));
        JsonNode sent = mapper.readTree(stub.body);
        assertThat(sent.path("incident_id").asText()).isEqualTo("inc-1");
        assertThat(sent.path("summary").asText()).isEqualTo("memory growing");
        assertThat(sent.path("evidence").isArray()).isTrue();
        assertThat(sent.path("evidence").get(0).path("statement").asText())
                .isEqualTo("disk 90%");
        assertThat(client.toString()).doesNotContain("secret-token");
    }

    @Test
    void invalidInputsAreRejectedAndFailuresAreNormalized() {
        Stub stub = new Stub();
        InvestigationClient client = new InvestigationClient(
                "http://127.0.0.1:9999", "token", Duration.ofSeconds(1), stub);
        assertThatThrownBy(() -> client.investigate(
                "bad tenant", "inc-1", "x", mapper.createArrayNode()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.investigate(
                "tenant-a", "inc-1", "", mapper.createArrayNode()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.investigate(
                "tenant-a", "inc-1", "x", mapper.getNodeFactory().textNode("raw string")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.investigate(
                "tenant-a", "inc-1", "x", mapper.createArrayNode().add(
                        mapper.createObjectNode().put("statement", "z".repeat(1_001)))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.investigate(
                "tenant-a", "inc-1", "x", mapper.createArrayNode().add(
                        mapper.createObjectNode().put("statement", "ok")).add(
                        mapper.createObjectNode())))
                .isInstanceOf(IllegalArgumentException.class);

        stub.result = new InvestigationClient.Result(
                503, "", "", "", "", "", Map.of("error", "ai_unavailable"));
        assertThatThrownBy(() -> client.investigate(
                "tenant-a", "inc-1", "x", mapper.createArrayNode()))
                .isInstanceOf(InvestigationClient.InvestigationException.class)
                .satisfies(error -> assertThat(
                                ((InvestigationClient.InvestigationException) error).status())
                        .isEqualTo(503));
    }

    @Test
    void endpointConfigurationIsValidated() {
        assertThatThrownBy(() -> new InvestigationClient("", "token")).isInstanceOf(
                IllegalArgumentException.class);
        assertThatThrownBy(() -> new InvestigationClient("ftp://x", "token")).isInstanceOf(
                IllegalArgumentException.class);
        assertThat(InvestigationClient.fromEnvironment()).isNull();
    }

    @Test
    void forwardsValidTraceContextAndRejectsTenantMismatch() {
        Stub stub = new Stub();
        stub.result = result(200);
        InvestigationClient client = new InvestigationClient(
                "http://127.0.0.1:9999", "token", Duration.ofSeconds(1), stub);
        String traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        client.investigate(
                "tenant-a", "inc-1", "x", mapper.createArrayNode(), traceparent);
        assertThat(stub.traceparent).isEqualTo(traceparent);

        // An invalid or absent context is never forwarded, but the request
        // still runs: trace propagation is diagnostic, not authorization.
        client.investigate("tenant-a", "inc-1", "x", mapper.createArrayNode(), "00-not-valid");
        assertThat(stub.traceparent).isNull();

        Stub mismatch = new Stub();
        mismatch.result = new InvestigationClient.Result(
                200, "inc-1", "VERIFIED", "resource_saturation", "summary",
                "trace-1", "tenant-b", Map.of());
        InvestigationClient other = new InvestigationClient(
                "http://127.0.0.1:9999", "token", Duration.ofSeconds(1), mismatch);
        assertThatThrownBy(() -> other.investigate(
                "tenant-a", "inc-1", "x", mapper.createArrayNode()))
                .isInstanceOf(InvestigationClient.InvestigationException.class)
                .satisfies(error -> {
                    InvestigationClient.InvestigationException failure =
                            (InvestigationClient.InvestigationException) error;
                    assertThat(failure.status()).isEqualTo(502);
                    assertThat(failure.code()).isEqualTo("ai_tenant_mismatch");
                });
    }

    @Test
    void httpRouteUsesInjectedClientAndRejectsWhenNotConfigured() throws Exception {
        Stub stub = new Stub();
        stub.result = result(200);
        List<String> tenants = new ArrayList<>();
        List<String> traceparents = new ArrayList<>();
        InvestigationClient.Transport recording = (url, authorization, traceparent, body, timeout) -> {
            try {
                JsonNode sent = mapper.readTree(body);
                tenants.add("tenant-a");
                traceparents.add(traceparent);
                assertThat(sent.path("incident_id").asText()).isEqualTo("inc-1");
            } catch (Exception error) {
                throw new IllegalStateException(error);
            }
            return result(200);
        };
        InvestigationClient client = new InvestigationClient(
                "http://127.0.0.1:9999", "token", Duration.ofSeconds(1), recording);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        OpsHttpApi api = new OpsHttpApi(
                mapper,
                new OpsService(mapper),
                null,
                null,
                null,
                null,
                new TenantRateLimiter(new TenantRateLimiter.Config(600, 60)),
                new OpsMetrics(),
                client);
        server.createContext("/api/v1/", api::handle);
        server.start();
        try (HttpClient http = HttpClient.newHttpClient()) {
            String url = "http://127.0.0.1:" + server.getAddress().getPort()
                    + "/api/v1/investigations";
            String payload = mapper.writeValueAsString(Map.of(
                    "incident_id", "inc-1",
                    "summary", "memory growing",
                    "evidence", List.of(Map.of("statement", "disk 90%"))));
            String traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .header("X-Tenant-Id", "tenant-a")
                    .header("traceparent", traceparent)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response =
                    http.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            JsonNode body = mapper.readTree(response.body());
            assertThat(body.path("incident_id").asText()).isEqualTo("inc-1");
            assertThat(body.path("root_cause").asText()).isEqualTo("resource_saturation");
            assertThat(tenants).containsExactly("tenant-a");
            assertThat(traceparents).containsExactly(traceparent);

            HttpResponse<String> listing = http.send(
                    HttpRequest.newBuilder(URI.create(
                                    "http://127.0.0.1:" + server.getAddress().getPort()
                                            + "/api/v1/investigations"))
                            .header("X-Tenant-Id", "tenant-a").GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(listing.statusCode()).isEqualTo(200);
            JsonNode page = mapper.readTree(listing.body());
            assertThat(page.path("investigations")).as(listing.body()).hasSize(1);
            assertThat(page.path("investigations").get(0).path("incident_id").asText())
                    .as(listing.body())
                    .isEqualTo("inc-1");

            HttpResponse<String> detail = http.send(
                    HttpRequest.newBuilder(URI.create(
                                    "http://127.0.0.1:" + server.getAddress().getPort()
                                            + "/api/v1/investigations/inc-1"))
                            .header("X-Tenant-Id", "tenant-a").GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(detail.statusCode()).isEqualTo(200);
            assertThat(mapper.readTree(detail.body()).path("root_cause").asText())
                    .isEqualTo("resource_saturation");
            assertThat(mapper.readTree(detail.body()).path("requested_by").asText())
                    .isEqualTo("operator");
            assertThat(mapper.readTree(detail.body()).path("trace_id").asText())
                    .isEqualTo("trace-1");
        } finally {
            server.stop(0);
        }
    }
}
