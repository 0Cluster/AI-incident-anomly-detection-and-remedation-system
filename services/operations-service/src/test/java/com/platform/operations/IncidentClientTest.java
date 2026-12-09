package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpServer;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the bounded read-only incident boundary used by the console. */
class IncidentClientTest {
    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

    private static final class Stub implements IncidentClient.Transport {
        IncidentClient.Response response;
        final List<String> urls = new ArrayList<>();
        final List<String> tenants = new ArrayList<>();
        final List<String> authorizations = new ArrayList<>();
        Duration timeout;

        @Override
        public IncidentClient.Response get(
                String url, String tenantId, String authorization, Duration deadline) {
            urls.add(url);
            tenants.add(tenantId);
            authorizations.add(authorization);
            timeout = deadline;
            return response;
        }
    }

    private JsonNode json(String value) throws Exception {
        return mapper.readTree(value);
    }

    @Test
    void forwardsTenantScopedReadPathsWithoutAMutation() throws Exception {        Stub stub = new Stub();
        stub.response = new IncidentClient.Response(
                200, "{\"incidents\":[]}".getBytes(StandardCharsets.UTF_8));
        IncidentClient client = new IncidentClient(
                "http://127.0.0.1:8080/", "secret-token", Duration.ofSeconds(3), stub);

        assertThat(client.list("tenant-a").path("incidents").isArray()).isTrue();
        assertThat(client.incident("tenant-a", "inc-1").isObject()).isTrue();
        assertThat(client.timeline("tenant-a", "inc-1").isObject()).isTrue();
        assertThat(stub.urls).containsExactly(
                "http://127.0.0.1:8080/api/v1/incidents",
                "http://127.0.0.1:8080/api/v1/incidents/inc-1",
                "http://127.0.0.1:8080/api/v1/incidents/inc-1/timeline");
        assertThat(stub.tenants).containsOnly("tenant-a");
        assertThat(stub.authorizations).containsOnly("secret-token");
        assertThat(stub.timeout).isEqualTo(Duration.ofSeconds(3));
        assertThat(client.toString()).doesNotContain("secret-token");
    }

    @Test
    void invalidIdentifiersAndUnknownPathsAreRejected() {
        Stub stub = new Stub();
        IncidentClient client = new IncidentClient(
                "http://127.0.0.1:8080", "token", Duration.ofSeconds(1), stub);
        assertThatThrownBy(() -> client.list("bad tenant"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.incident("tenant-a", "../etc/passwd"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.timeline("tenant-a", "x".repeat(129)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IncidentClient("", "token"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IncidentClient("ftp://x", "token"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IncidentClient("http://x/?q=1", "token"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(IncidentClient.fromEnvironment()).isNull();
        assertThat(stub.urls).isEmpty();
    }

    @Test
    void upstreamFailuresAndOversizedBodiesAreBounded() {
        Stub stub = new Stub();
        IncidentClient client = new IncidentClient(
                "http://127.0.0.1:8080", "token", Duration.ofSeconds(1), stub);

        stub.response = new IncidentClient.Response(
                404, "{\"error\":\"not_found\"}".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> client.incident("tenant-a", "missing"))
                .isInstanceOf(IncidentClient.IncidentException.class)
                .satisfies(error -> {
                    IncidentClient.IncidentException failure =
                            (IncidentClient.IncidentException) error;
                    assertThat(failure.status()).isEqualTo(404);
                    assertThat(failure.code()).isEqualTo("not_found");
                });

        stub.response = new IncidentClient.Response(500, new byte[0]);
        assertThatThrownBy(() -> client.list("tenant-a"))
                .isInstanceOf(IncidentClient.IncidentException.class)
                .satisfies(error -> assertThat(
                                ((IncidentClient.IncidentException) error).code())
                        .isEqualTo("incident_upstream_500"));

        stub.response = new IncidentClient.Response(
                200, "x".repeat(IncidentClient.MAX_RESPONSE_BYTES + 1)
                        .getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> client.list("tenant-a"))
                .isInstanceOf(IncidentClient.IncidentException.class)
                .satisfies(error -> assertThat(
                                ((IncidentClient.IncidentException) error).status())
                        .isEqualTo(502));

        stub.response = new IncidentClient.Response(
                200, "not json".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> client.list("tenant-a"))
                .isInstanceOf(IncidentClient.IncidentException.class)
                .satisfies(error -> assertThat(
                                ((IncidentClient.IncidentException) error).code())
                        .isEqualTo("incident_invalid_response"));
    }

    @Test
    void httpRouteUsesInjectedClientAndRejectsWhenNotConfigured() throws Exception {
        Stub stub = new Stub();
        List<String> tenants = new ArrayList<>();
        IncidentClient.Transport recording = (url, tenantId, authorization, deadline) -> {
            tenants.add(tenantId);
            if (url.endsWith("/timeline")) {
                return new IncidentClient.Response(
                        200, "{\"events\":[]}".getBytes(StandardCharsets.UTF_8));
            }
            if (url.endsWith("/inc-1")) {
                return new IncidentClient.Response(
                        200, "{\"incident\":{\"incident_id\":\"inc-1\"}}"
                                .getBytes(StandardCharsets.UTF_8));
            }
            return new IncidentClient.Response(
                    200, "{\"incidents\":[]}".getBytes(StandardCharsets.UTF_8));
        };
        IncidentClient injected = new IncidentClient(
                "http://127.0.0.1:9999", null, Duration.ofSeconds(1), recording);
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
                null,
                injected);
        server.createContext("/api/v1/", api::handle);
        server.start();
        try (HttpClient http = HttpClient.newHttpClient()) {
            String root = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1";
            HttpResponse<String> list = http.send(
                    HttpRequest.newBuilder(URI.create(root + "/incidents"))
                            .header("X-Tenant-Id", "tenant-a").GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(list.statusCode()).isEqualTo(200);
            assertThat(mapper.readTree(list.body()).path("incidents").isArray()).isTrue();

            HttpResponse<String> timeline = http.send(
                    HttpRequest.newBuilder(URI.create(root + "/incidents/inc-1/timeline"))
                            .header("X-Tenant-Id", "tenant-a").GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(timeline.statusCode()).isEqualTo(200);
            assertThat(mapper.readTree(timeline.body()).path("events").isArray()).isTrue();
            assertThat(tenants).containsOnly("tenant-a");

            HttpResponse<String> missing = http.send(
                    HttpRequest.newBuilder(URI.create(root + "/incidents/inc-1/other"))
                            .header("X-Tenant-Id", "tenant-a").GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(missing.statusCode()).isEqualTo(404);
        } finally {
            server.stop(0);
        }

        HttpServer unconfigured = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        OpsHttpApi without = new OpsHttpApi(
                mapper,
                new OpsService(mapper),
                null,
                null,
                null,
                null,
                new TenantRateLimiter(new TenantRateLimiter.Config(600, 60)),
                new OpsMetrics(),
                null,
                null);
        unconfigured.createContext("/api/v1/", without::handle);
        unconfigured.start();
        try (HttpClient http = HttpClient.newHttpClient()) {
            HttpResponse<String> response = http.send(
                    HttpRequest.newBuilder(URI.create(
                                    "http://127.0.0.1:" + unconfigured.getAddress().getPort()
                                            + "/api/v1/incidents"))
                            .header("X-Tenant-Id", "tenant-a").GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(404);
            assertThat(mapper.readTree(response.body()).path("error").asText())
                    .isEqualTo("incidents_not_configured");
        } finally {
            unconfigured.stop(0);
        }
    }
}
