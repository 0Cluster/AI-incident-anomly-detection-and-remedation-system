package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class OpsReadApiTest {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    private final HttpClient client = HttpClient.newHttpClient();
    private HttpServer server;

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    private String start(TenantRateLimiter.Config rateConfig, OpsMetrics metrics) throws Exception {
        OpsService service = new OpsService(mapper);
        server = new OpsHttpApi(
                mapper,
                service,
                null,
                null,
                null,
                null,
                new TenantRateLimiter(rateConfig),
                metrics).createServer(0);
        server.start();
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private HttpResponse<String> request(String method, String url, String body) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                .header("X-Tenant-Id", "tenant-a")
                .header("Content-Type", "application/json");
        builder.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String jobBody(String operation) throws Exception {
        return mapper.writeValueAsString(Map.of(
                "host_id", "host-1",
                "agent_id", "agent-1",
                "operation_id", operation,
                "operation_version", 1,
                "parameter_hash",
                "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
                "playbook_version", 1,
                "proposer", "operator-console"));
    }

    @Test
    void collectionsArePaginatedWithBoundedParameters() throws Exception {
        String base = start(new TenantRateLimiter.Config(0, 1), new OpsMetrics());
        for (String operation : new String[] {
                "host.cpu.inspect", "host.memory.inspect", "host.uptime.inspect"}) {
            assertThat(request("POST", base + "/api/v1/jobs", jobBody(operation)).statusCode())
                    .isEqualTo(201);
        }

        JsonNode first = mapper.readTree(request("GET", base + "/api/v1/jobs?limit=2&offset=0", null).body());
        assertThat(first.path("jobs")).hasSize(2);
        assertThat(first.path("limit").asInt()).isEqualTo(2);
        assertThat(first.path("offset").asInt()).isZero();
        assertThat(first.path("total").asInt()).isEqualTo(3);
        assertThat(first.path("next_offset").asInt()).isEqualTo(2);

        JsonNode last = mapper.readTree(request("GET", base + "/api/v1/jobs?limit=2&offset=2", null).body());
        assertThat(last.path("jobs")).hasSize(1);
        assertThat(last.path("next_offset").isNull()).isTrue();

        JsonNode beyond = mapper.readTree(request("GET", base + "/api/v1/jobs?offset=100", null).body());
        assertThat(beyond.path("jobs")).isEmpty();
        assertThat(beyond.path("next_offset").isNull()).isTrue();

        JsonNode defaults = mapper.readTree(request("GET", base + "/api/v1/approvals", null).body());
        assertThat(defaults.path("limit").asInt()).isEqualTo(Pagination.DEFAULT_LIMIT);
        JsonNode audit = mapper.readTree(request("GET", base + "/api/v1/audit", null).body());
        assertThat(audit.has("events")).isTrue();

        assertThat(request("GET", base + "/api/v1/jobs?limit=0", null).statusCode()).isEqualTo(400);
        assertThat(request("GET", base + "/api/v1/jobs?limit=201", null).statusCode()).isEqualTo(400);
        assertThat(request("GET", base + "/api/v1/jobs?limit=abc", null).statusCode()).isEqualTo(400);
        assertThat(request("GET", base + "/api/v1/jobs?offset=-1", null).statusCode()).isEqualTo(400);
    }

    @Test
    void rateLimitReturns429WithRetryAfterAndIsCounted() throws Exception {
        OpsMetrics metrics = new OpsMetrics();
        String base = start(new TenantRateLimiter.Config(1, 1), metrics);
        assertThat(request("GET", base + "/api/v1/policies", null).statusCode()).isEqualTo(200);
        HttpResponse<String> limited = request("GET", base + "/api/v1/policies", null);
        assertThat(limited.statusCode()).isEqualTo(429);
        assertThat(limited.body()).contains("rate_limited");
        assertThat(limited.headers().firstValue("retry-after")).isPresent();
        assertThat(metrics.rejected()).isEqualTo(1);
    }

    @Test
    void metricsEndpointIsUnauthenticatedBoundedAndHasNoTenantLabels() throws Exception {
        OpsMetrics metrics = new OpsMetrics();
        String base = start(new TenantRateLimiter.Config(0, 1), metrics);
        request("GET", base + "/api/v1/policies", null);
        request("GET", base + "/api/v1/jobs/missing", null);
        request("GET", base + "/api/v1/unknown", null);

        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create(base + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("content-type").orElse(""))
                .startsWith("text/plain");
        String text = response.body();
        assertThat(text).contains("# TYPE ops_http_requests_total counter");
        assertThat(text).contains("route=\"policies\"");
        assertThat(text).contains("route=\"other\"");
        assertThat(text).doesNotContain("tenant-a");
        assertThat(text).doesNotContain("missing");

        // Cardinality is fixed: one line per route/status class.
        long lines = text.lines().filter(line -> line.startsWith("ops_http_responses_total")).count();
        assertThat(lines).isLessThanOrEqualTo((long) OpsMetrics.routeNames().size() * 4);
    }

    @Test
    void rateLimiterRefillsAndEvictsByLru() {
        TenantRateLimiter limiter = new TenantRateLimiter(new TenantRateLimiter.Config(60, 2));
        assertThat(limiter.acquire("tenant-a", 0).allowed()).isTrue();
        assertThat(limiter.acquire("tenant-a", 0).allowed()).isTrue();
        assertThat(limiter.acquire("tenant-a", 0).allowed()).isFalse();
        assertThat(limiter.acquire("tenant-a", 1_000).allowed()).isTrue();

        TenantRateLimiter bounded = new TenantRateLimiter(new TenantRateLimiter.Config(60, 1));
        for (int index = 0; index <= TenantRateLimiter.MAX_TENANTS; index++) {
            bounded.acquire("tenant-" + index, index);
        }
        assertThat(bounded.trackedTenants()).isEqualTo(TenantRateLimiter.MAX_TENANTS);
        assertThat(bounded.snapshot()).doesNotContainKey("tenant-0");
        assertThat(bounded.snapshot()).containsKey("tenant-" + TenantRateLimiter.MAX_TENANTS);

        TenantRateLimiter disabled = new TenantRateLimiter(new TenantRateLimiter.Config(0, 1));
        assertThat(disabled.acquire("tenant-a", 0).allowed()).isTrue();
        assertThat(disabled.acquire("tenant-a", 0).allowed()).isTrue();
    }
}
