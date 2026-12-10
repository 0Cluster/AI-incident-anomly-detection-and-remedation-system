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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MultiPartyApprovalTest {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    private HttpServer server;
    private HttpClient client;
    private String base;
    private OpsService service;

    @BeforeEach
    void start() throws Exception {
        service = new OpsService(
                mapper,
                new InMemoryOperationsRepository(),
                new ApprovalThresholds(1, 1, 2));
        server = new OpsHttpApi(mapper, service).createServer(0);
        server.start();
        client = HttpClient.newHttpClient();
        base = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1";
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private HttpResponse<String> request(String method, String path, String operator, String body)
            throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(base + path))
                .header("X-Tenant-Id", "tenant-a")
                .header("Content-Type", "application/json");
        if (operator != null) {
            builder.header("X-Operator-Id", operator);
        }
        builder.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String jobBody() throws Exception {
        return mapper.writeValueAsString(Map.of(
                "host_id", "host-1",
                "agent_id", "agent-1",
                "operation_id", "service.restart",
                "operation_version", 1,
                "parameter_hash",
                "5c92edd0a948498c3297e16c3ac07080cacd99a84d8ac8cad52612d2ddb630b5",
                "playbook_version", 1,
                "proposer", "agent-ai",
                "arguments", Map.of("unit", "capstone-demo.service")));
    }

    @Test
    void twoDistinctApproversAreRequiredForR3() throws Exception {
        JsonNode submitted = mapper.readTree(request("POST", "/jobs", null, jobBody()).body());
        String jobId = submitted.path("job").path("job_id").asText();
        String digest = submitted.path("request_digest").asText();
        String decision = mapper.writeValueAsString(Map.of(
                "approved", true, "reason", "checked", "expected_digest", digest));

        JsonNode first = mapper.readTree(
                request("POST", "/jobs/" + jobId + "/approve", "operator-1", decision).body());
        assertThat(first.path("state").asText()).isEqualTo("AWAITING_APPROVAL");
        assertThat(first.path("grant_id").isNull()).isTrue();
        assertThat(service.approvals("tenant-a")).hasSize(1);

        // The same approver cannot count twice.
        assertThat(request("POST", "/jobs/" + jobId + "/approve", "operator-1", decision)
                .statusCode()).isEqualTo(400);

        JsonNode second = mapper.readTree(
                request("POST", "/jobs/" + jobId + "/approve", "operator-2", decision).body());
        assertThat(second.path("state").asText()).isEqualTo("AUTHORIZED");
        assertThat(second.path("grant_id").asText()).startsWith("grant-");
        assertThat(service.approvals("tenant-a")).hasSize(2);
        assertThat(service.audit("tenant-a"))
                .extracting(Model.AuditEvent::detail)
                .anyMatch(detail -> detail.contains("approved:operator-2:2/2"));
    }

    @Test
    void oneRejectionVetoesEvenAfterAnotherApproval() throws Exception {
        JsonNode submitted = mapper.readTree(request("POST", "/jobs", null, jobBody()).body());
        String jobId = submitted.path("job").path("job_id").asText();
        String digest = submitted.path("request_digest").asText();

        request("POST", "/jobs/" + jobId + "/approve", "operator-1",
                mapper.writeValueAsString(Map.of(
                        "approved", true, "expected_digest", digest)));
        JsonNode rejected = mapper.readTree(request("POST", "/jobs/" + jobId + "/reject",
                "operator-2", mapper.writeValueAsString(Map.of(
                        "approved", false, "reason", "unsafe", "expected_digest", digest))).body());
        assertThat(rejected.path("state").asText()).isEqualTo("DENIED");
        assertThat(rejected.path("grant_id").isNull()).isTrue();

        // Further approvals cannot revive a vetoed job.
        assertThat(request("POST", "/jobs/" + jobId + "/approve", "operator-3",
                mapper.writeValueAsString(Map.of(
                        "approved", true, "expected_digest", digest))).statusCode())
                .isEqualTo(409);
    }

    @Test
    void thresholdsAreValidatedAndDefaultsAreSingleApproval() {
        assertThat(new ApprovalThresholds(1, 1, 1).required("R3")).isEqualTo(1);
        assertThat(new ApprovalThresholds(1, 2, 3).required("R2")).isEqualTo(2);
        assertThat(new ApprovalThresholds(1, 2, 3).required("R0")).isEqualTo(1);
        assertThat(new ApprovalThresholds(1, 2, 3).required("unknown")).isEqualTo(1);
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> new ApprovalThresholds(0, 1, 1))
                .isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> new ApprovalThresholds(1, 1, ApprovalThresholds.MAX + 1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
