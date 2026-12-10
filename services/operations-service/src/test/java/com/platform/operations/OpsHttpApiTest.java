package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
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

class OpsHttpApiTest {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    private OpsService service;
    private HttpServer server;
    private HttpClient client;
    private String base;

    @BeforeEach
    void start() throws Exception {
        service = new OpsService(mapper);
        server = new OpsHttpApi(mapper, service).createServer(0);
        server.start();
        client = HttpClient.newHttpClient();
        base = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1";
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private HttpResponse<String> request(String method, String path, String tenant, String operator, String body)
            throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(base + path))
                .header("Content-Type", "application/json");
        if (tenant != null) {
            builder.header("X-Tenant-Id", tenant);
        }
        if (operator != null) {
            builder.header("X-Operator-Id", operator);
        }
        builder.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String jobBody(String operation, String jobSuffix, String proposer) throws Exception {
        Map<String, Object> body = new java.util.LinkedHashMap<>();
        body.put("host_id", "host-1");
        body.put("agent_id", "agent-1");
        body.put("operation_id", operation);
        body.put("operation_version", 1);
        body.put("parameter_hash",
                "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a");
        body.put("playbook_version", 3);
        body.put("proposer", proposer);
        if ("service.restart".equals(operation)) {
            body.put("arguments", Map.of("unit", "capstone-demo.service"));
            body.put("parameter_hash",
                    "5c92edd0a948498c3297e16c3ac07080cacd99a84d8ac8cad52612d2ddb630b5");
        }
        return mapper.writeValueAsString(body);
    }

    private HttpResponse<String> staticRequest(String method, String path) throws Exception {
        String root = base.substring(0, base.length() - "/api/v1".length());
        HttpRequest request = HttpRequest.newBuilder(URI.create(root + path))
                .method(method, HttpRequest.BodyPublishers.noBody()).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void operatorConsoleAssetsAreAllowlistedAndHardened() throws Exception {
        HttpResponse<String> index = staticRequest("GET", "/");
        assertThat(index.statusCode()).isEqualTo(200);
        assertThat(index.headers().firstValue("content-type").orElse(""))
                .startsWith("text/html");
        assertThat(index.headers().firstValue("content-security-policy").orElse(""))
                .contains("frame-ancestors 'none'");
        assertThat(index.body()).contains("Operations Console");
        assertThat(index.body()).contains("data-view=\"services\"");
        assertThat(index.body()).contains("data-view=\"incidents\"");
        assertThat(index.body()).contains("data-view=\"investigations\"");

        HttpResponse<String> script = staticRequest("GET", "/app.js");
        assertThat(script.statusCode()).isEqualTo(200);
        assertThat(script.body()).contains("async function loadServices");
        assertThat(script.body()).contains("async function loadInvestigations");
        assertThat(script.body()).contains("async function loadIncidents");
        assertThat(staticRequest("GET", "/styles.css").statusCode()).isEqualTo(200);

        // Exact allowlist: traversal and unknown assets are not served.
        assertThat(staticRequest("GET", "/../pom.xml").statusCode()).isEqualTo(404);
        assertThat(staticRequest("GET", "/web/index.html").statusCode()).isEqualTo(404);
        assertThat(staticRequest("GET", "/missing.js").statusCode()).isEqualTo(404);

        assertThat(staticRequest("POST", "/app.js").statusCode()).isEqualTo(405);
    }

    @Test
    void operations_and_policies_are_versioned() throws Exception {
        JsonNode operations = mapper.readTree(request("GET", "/operations", "tenant-a", null, null).body());
        assertThat(operations.path("operations")).hasSize(8);
        JsonNode policies = mapper.readTree(request("GET", "/policies", "tenant-a", null, null).body());
        assertThat(policies.path("policy_version").asText()).isEqualTo(OpsService.POLICY_VERSION);
        JsonNode playbooks = mapper.readTree(request("GET", "/playbooks", "tenant-a", null, null).body());
        assertThat(playbooks.path("status").asText()).isEqualTo("not_implemented");
    }

    @Test
    void tenant_header_is_required_and_body_tenant_cannot_override_it() throws Exception {
        assertThat(request("GET", "/jobs", null, null, null).statusCode()).isEqualTo(400);
        assertThat(request("POST", "/jobs", "tenant-a", null,
                "{\"tenant_id\":\"tenant-b\"}").statusCode()).isEqualTo(403);
    }

    @Test
    void r0_submission_is_automatic_and_idempotent() throws Exception {
        HttpResponse<String> first = request("POST", "/jobs", "tenant-a", null,
                jobBody("host.cpu.inspect", "1", "agent-ai"));
        assertThat(first.statusCode()).isEqualTo(201);
        JsonNode body = mapper.readTree(first.body());
        assertThat(body.path("job").path("state").asText()).isEqualTo("AUTHORIZED");
        assertThat(body.path("job").path("grant_id").asText()).startsWith("grant-");
        String jobId = body.path("job").path("job_id").asText();

        HttpResponse<String> second = request("POST", "/jobs", "tenant-a", null,
                jobBody("host.cpu.inspect", "1", "agent-ai"));
        assertThat(mapper.readTree(second.body()).path("job").path("job_id").asText()).isEqualTo(jobId);
        assertThat(service.jobs("tenant-a")).hasSize(1);
    }

    @Test
    void risky_operations_require_a_distinct_human_approver_with_exact_digest() throws Exception {
        HttpResponse<String> submitted = request("POST", "/jobs", "tenant-a", null,
                jobBody("service.restart", "1", "agent-ai"));
        JsonNode body = mapper.readTree(submitted.body());
        assertThat(body.path("job").path("state").asText()).isEqualTo("AWAITING_APPROVAL");
        assertThat(body.path("job").path("grant_id").isNull()).isTrue();
        String jobId = body.path("job").path("job_id").asText();
        String digest = body.path("request_digest").asText();

        String approval = mapper.writeValueAsString(Map.of(
                "approved", true, "reason", "verified", "expected_digest", digest));
        assertThat(request("POST", "/jobs/" + jobId + "/approve", "tenant-a", "agent-ai", approval)
                .statusCode()).isEqualTo(400);
        assertThat(request("POST", "/jobs/" + jobId + "/approve", "tenant-a", "operator-1",
                mapper.writeValueAsString(Map.of("approved", true, "expected_digest", "b".repeat(64))))
                .statusCode()).isEqualTo(400);

        HttpResponse<String> approved = request("POST", "/jobs/" + jobId + "/approve",
                "tenant-a", "operator-1", approval);
        assertThat(approved.statusCode()).isEqualTo(200);
        JsonNode approvedBody = mapper.readTree(approved.body());
        assertThat(approvedBody.path("state").asText()).isEqualTo("AUTHORIZED");
        assertThat(approvedBody.path("grant_id").asText()).startsWith("grant-");
        assertThat(service.approval("tenant-a", approvedBody.path("approval_id").asText()).approver())
                .isEqualTo("operator-1");

        String root = base.substring(0, base.length() - "/api/v1".length());
        HttpResponse<String> metrics = client.send(
                HttpRequest.newBuilder(URI.create(root + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(metrics.statusCode()).isEqualTo(200);
        assertThat(metrics.body()).contains("ops_approval_latency_seconds_count 1");
        assertThat(metrics.body()).contains("ops_approval_latency_seconds_sum");
        assertThat(metrics.body()).contains("ops_http_responses_total{route=\"job\"");
    }

    @Test
    void service_restart_requires_exact_bounded_arguments_and_matching_hash() throws Exception {
        String missing = mapper.writeValueAsString(Map.of(
                "host_id", "host-1",
                "agent_id", "agent-1",
                "operation_id", "service.restart",
                "operation_version", 1,
                "parameter_hash",
                "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
                "playbook_version", 1,
                "proposer", "agent-ai"));
        assertThat(request("POST", "/jobs", "tenant-a", null, missing).statusCode())
                .isEqualTo(400);

        String mismatch = missing.replace(
                "\"parameter_hash\":\"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a\"",
                "\"parameter_hash\":\"" + "a".repeat(64) + "\"")
                .replace("}", ",\"arguments\":{\"unit\":\"capstone-demo.service\"}}");
        assertThat(request("POST", "/jobs", "tenant-a", null, mismatch).statusCode())
                .isEqualTo(400);

        String invalidUnit = mapper.writeValueAsString(Map.of(
                "host_id", "host-1",
                "agent_id", "agent-1",
                "operation_id", "service.restart",
                "operation_version", 1,
                "playbook_version", 1,
                "proposer", "agent-ai",
                "arguments", Map.of("unit", "bad unit")));
        assertThat(request("POST", "/jobs", "tenant-a", null, invalidUnit).statusCode())
                .isEqualTo(400);

        HttpResponse<String> accepted = request("POST", "/jobs", "tenant-a", null,
                jobBody("service.restart", "args", "agent-ai"));
        assertThat(accepted.statusCode()).isEqualTo(201);
        assertThat(mapper.readTree(accepted.body()).path("job").path("request")
                .path("arguments").path("unit").asText()).isEqualTo("capstone-demo.service");
    }

    @Test
    void an_approved_job_can_be_revoked_before_execution() throws Exception {
        HttpResponse<String> submitted = request("POST", "/jobs", "tenant-a", null,
                jobBody("service.restart", "9", "agent-ai"));
        JsonNode body = mapper.readTree(submitted.body());
        String jobId = body.path("job").path("job_id").asText();
        String digest = body.path("request_digest").asText();

        HttpResponse<String> approved = request("POST", "/jobs/" + jobId + "/approve",
                "tenant-a", "operator-1",
                mapper.writeValueAsString(Map.of(
                        "approved", true, "reason", "verified", "expected_digest", digest)));
        assertThat(approved.statusCode()).isEqualTo(200);
        JsonNode approvedBody = mapper.readTree(approved.body());
        String approvalId = approvedBody.path("approval_id").asText();
        assertThat(approvedBody.path("grant_id").asText()).startsWith("grant-");

        // The proposer cannot revoke its own proposal's approval.
        assertThat(request("POST", "/approvals/" + approvalId + "/revoke", "tenant-a",
                "agent-ai", "{\"reason\":\"self\"}").statusCode()).isEqualTo(400);
        // Another tenant cannot see it.
        assertThat(request("POST", "/approvals/" + approvalId + "/revoke", "tenant-b",
                "operator-2", "{\"reason\":\"x\"}").statusCode()).isEqualTo(404);

        HttpResponse<String> revoked = request("POST", "/approvals/" + approvalId + "/revoke",
                "tenant-a", "operator-2", "{\"reason\":\"incident closed\"}");
        assertThat(revoked.statusCode()).isEqualTo(200);
        JsonNode revokedBody = mapper.readTree(revoked.body());
        assertThat(revokedBody.path("state").asText()).isEqualTo("CANCELLED");
        assertThat(revokedBody.path("grant_id").isNull()).isTrue();
        Model.Approval stored = service.approval("tenant-a", approvalId);
        assertThat(stored.revoked()).isTrue();
        assertThat(stored.revokedBy()).isEqualTo("operator-2");
        assertThat(stored.revocationReason()).isEqualTo("incident closed");
        assertThat(service.audit("tenant-a"))
                .extracting(Model.AuditEvent::type)
                .contains("approval_revoked", "job_cancelled");

        // Idempotent second revocation.
        assertThat(request("POST", "/approvals/" + approvalId + "/revoke", "tenant-a",
                "operator-2", "{\"reason\":\"again\"}").statusCode()).isEqualTo(200);

        // A rejected decision cannot be revoked.
        // The proposer is not part of the intent digest, so vary the playbook
        // version to avoid idempotent-intent reuse of the first job.
        HttpResponse<String> second = request("POST", "/jobs", "tenant-a", null,
                jobBody("service.restart", "10", "agent-ai")
                        .replace("\"playbook_version\":3", "\"playbook_version\":4"));
        JsonNode secondBody = mapper.readTree(second.body());
        String secondJob = secondBody.path("job").path("job_id").asText();
        String secondDigest = secondBody.path("request_digest").asText();
        // The path decides approve vs reject; the body only carries the digest.
        HttpResponse<String> rejected = request("POST", "/jobs/" + secondJob + "/reject",
                "tenant-a", "operator-1",
                mapper.writeValueAsString(Map.of(
                        "approved", false, "reason", "no",
                        "expected_digest", secondDigest)));
        assertThat(rejected.statusCode()).as(rejected.body()).isEqualTo(200);
        JsonNode rejectedBody = mapper.readTree(rejected.body());
        assertThat(rejectedBody.path("state").asText()).isEqualTo("DENIED");
        String rejectedId = rejectedBody.path("approval_id").asText();
        assertThat(rejectedId).startsWith("appr-").isNotEqualTo(approvalId);
        assertThat(request("POST", "/approvals/" + rejectedId + "/revoke", "tenant-a",
                "operator-2", "{\"reason\":\"x\"}").statusCode()).isEqualTo(409);
    }

    @Test
    void high_risk_operations_are_denied_without_creating_a_job() throws Exception {
        HttpResponse<String> denied = request("POST", "/jobs", "tenant-a", null,
                jobBody("config.apply", "1", "agent-ai"));
        assertThat(denied.statusCode()).isEqualTo(403);
        assertThat(mapper.readTree(denied.body()).path("error").asText()).isEqualTo("policy_denied");
        assertThat(service.jobs("tenant-a")).isEmpty();
    }

    @Test
    void jobs_can_be_read_and_cancelled_and_audit_is_tenant_scoped() throws Exception {
        HttpResponse<String> submitted = request("POST", "/jobs", "tenant-a", null,
                jobBody("host.memory.inspect", "2", "agent-ai"));
        String jobId = mapper.readTree(submitted.body()).path("job").path("job_id").asText();
        assertThat(request("GET", "/jobs/" + jobId, "tenant-b", null, null).statusCode()).isEqualTo(404);
        assertThat(mapper.readTree(request("GET", "/jobs/" + jobId, "tenant-a", null, null).body())
                .path("job").path("state").asText()).isEqualTo("AUTHORIZED");
        assertThat(request("POST", "/jobs/" + jobId + "/cancel", "tenant-a", null,
                "{\"reason\":\"operator_cancelled\"}").statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(request("GET", "/jobs/" + jobId, "tenant-a", null, null).body())
                .path("job").path("state").asText()).isEqualTo("CANCELLED");
        JsonNode audit = mapper.readTree(request("GET", "/audit", "tenant-a", null, null).body());
        assertThat(audit.path("events")).isNotEmpty();
        assertThat(audit.path("events").toString()).contains("grant_issued", "job_cancelled");
    }

    @Test
    void job_timeline_is_bounded_and_tenant_scoped() throws Exception {
        HttpResponse<String> submitted = request("POST", "/jobs", "tenant-a", null,
                jobBody("host.cpu.inspect", "3", "agent-ai"));
        String jobId = mapper.readTree(submitted.body()).path("job").path("job_id").asText();

        HttpResponse<String> timeline = request(
                "GET", "/jobs/" + jobId + "/timeline?limit=10", "tenant-a", null, null);
        assertThat(timeline.statusCode()).isEqualTo(200);
        JsonNode body = mapper.readTree(timeline.body());
        assertThat(body.path("events")).isNotEmpty();
        assertThat(body.path("limit").asInt()).isEqualTo(10);
        assertThat(body.path("total").asInt()).isEqualTo(body.path("events").size());
        for (JsonNode event : body.path("events")) {
            assertThat(event.path("job_id").asText()).isEqualTo(jobId);
        }
        assertThat(body.path("events").toString()).contains("job_created", "grant_issued");

        // A job belongs to one tenant; its timeline is not readable elsewhere.
        assertThat(request("GET", "/jobs/" + jobId + "/timeline", "tenant-b", null, null)
                .statusCode()).isEqualTo(404);
        // Pagination is bounded and validated.
        assertThat(request("GET", "/jobs/" + jobId + "/timeline?limit=0", "tenant-a", null, null)
                .statusCode()).isEqualTo(400);
        assertThat(request("GET", "/jobs/" + jobId + "/timeline?limit=201", "tenant-a", null, null)
                .statusCode()).isEqualTo(400);
        assertThat(request("POST", "/jobs/" + jobId + "/timeline", "tenant-a", null, "{}")
                .statusCode()).isEqualTo(405);
    }
}
