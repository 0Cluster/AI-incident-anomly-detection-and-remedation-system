package com.platform.ingestion.incident;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.JsonSupport;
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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IncidentApiTest {
    private final ObjectMapper mapper = JsonSupport.createObjectMapper();
    private HttpServer server;
    private HttpClient client;
    private String base;

    @BeforeEach
    void start() throws Exception {
        IncidentStore store = new InMemoryIncidentStore();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/incidents",
                new IncidentApi(mapper, new IncidentService(store))::handle);
        server.start();
        client = HttpClient.newHttpClient();
        base = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1/incidents";
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private HttpResponse<String> request(
            String method, String path, String tenant, String actor, String body)
            throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(base + path))
                .header("Content-Type", "application/json");
        if (tenant != null) {
            builder.header("X-Tenant-Id", tenant);
        }
        if (actor != null) {
            builder.header("X-Operator-Id", actor);
        }
        builder.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String createBody(String dedupe, String service, String title, String severity)
            throws Exception {
        return mapper.writeValueAsString(Map.of(
                "dedupe_key", dedupe,
                "service_name", service,
                "title", title,
                "severity", severity));
    }

    @Test
    void createIsIdempotentAndListIsTenantScopedAndPaginated() throws Exception {
        HttpResponse<String> first = request("POST", "", "tenant-a", null,
                createBody("dedupe-1", "checkout-api", "Elevated errors", "SEV2"));
        assertThat(first.statusCode()).isEqualTo(201);
        JsonNode created = mapper.readTree(first.body()).path("incident");
        String id = created.path("incident_id").asText();
        assertThat(created.path("status").asText()).isEqualTo("OPEN");
        assertThat(created.path("version").asLong()).isZero();
        assertThat(created.path("dedupe_key").asText()).isEqualTo("dedupe-1");

        HttpResponse<String> replay = request("POST", "", "tenant-a", null,
                createBody("dedupe-1", "checkout-api", "Different title", "SEV4"));
        assertThat(replay.statusCode()).isEqualTo(201);
        assertThat(mapper.readTree(replay.body()).path("incident").path("incident_id").asText())
                .isEqualTo(id);

        request("POST", "", "tenant-b", null,
                createBody("dedupe-2", "other", "Other tenant", "SEV3"));

        HttpResponse<String> list = request("GET", "?limit=1&offset=0", "tenant-a", null, null);
        JsonNode page = mapper.readTree(list.body());
        assertThat(page.path("incidents")).hasSize(1);
        assertThat(page.path("incidents").get(0).path("tenant_id").asText())
                .isEqualTo("tenant-a");

        assertThat(request("GET", "/" + id, "tenant-b", null, null).statusCode())
                .isEqualTo(404);
        assertThat(request("GET", "?limit=0", "tenant-a", null, null).statusCode())
                .isEqualTo(400);
        assertThat(request("GET", "?offset=1000001", "tenant-a", null, null).statusCode())
                .isEqualTo(400);
        assertThat(request("GET", "", null, null, null).statusCode()).isEqualTo(400);
        assertThat(request("POST", "", "tenant-a", null, "{}").statusCode()).isEqualTo(400);
        assertThat(request("POST", "", "tenant-a", null,
                createBody("d", "svc", "t", "BOGUS")).statusCode()).isEqualTo(400);
    }

    @Test
    void transitionsAreTypedVersionedAndRequireResolutionEvidence() throws Exception {
        HttpResponse<String> created = request("POST", "", "tenant-a", null,
                createBody("dedupe-lifecycle", "worker", "Memory growth", "SEV2"));
        String id = mapper.readTree(created.body()).path("incident").path("incident_id").asText();

        HttpResponse<String> ack = request("POST", "/" + id + "/transition", "tenant-a",
                "operator-1", transition("ACKNOWLEDGED", 0, "ack"));
        assertThat(ack.statusCode()).isEqualTo(200);
        JsonNode acked = mapper.readTree(ack.body()).path("incident");
        assertThat(acked.path("status").asText()).isEqualTo("ACKNOWLEDGED");
        assertThat(acked.path("version").asLong()).isEqualTo(1);
        assertThat(acked.path("owner_id").asText()).isEqualTo("operator-1");

        // Stale version is rejected and the state is unchanged.
        HttpResponse<String> stale = request("POST", "/" + id + "/transition", "tenant-a",
                "operator-1", transition("INVESTIGATING", 0, "stale"));
        assertThat(stale.statusCode()).isEqualTo(409);
        assertThat(mapper.readTree(stale.body()).path("error").asText())
                .isEqualTo("version_conflict");

        // REOPENED is not reachable from ACKNOWLEDGED.
        assertThat(request("POST", "/" + id + "/transition", "tenant-a", "operator-1",
                transition("REOPENED", 1, "bad")).statusCode()).isEqualTo(409);

        HttpResponse<String> investigating = request("POST", "/" + id + "/transition",
                "tenant-a", "operator-2", transition("INVESTIGATING", 1, "logs reviewed"));
        assertThat(investigating.statusCode()).isEqualTo(200);

        // Resolving without evidence is refused.
        HttpResponse<String> noEvidence = request("POST", "/" + id + "/transition", "tenant-a",
                "operator-2", transition("RESOLVED", 2, null));
        assertThat(noEvidence.statusCode()).isEqualTo(422);
        assertThat(mapper.readTree(noEvidence.body()).path("error").asText())
                .isEqualTo("resolution_evidence_required");

        HttpResponse<String> resolved = request("POST", "/" + id + "/transition", "tenant-a",
                "operator-2", transition("RESOLVED", 2, "verification:worker"));
        assertThat(resolved.statusCode()).isEqualTo(200);
        JsonNode done = mapper.readTree(resolved.body()).path("incident");
        assertThat(done.path("status").asText()).isEqualTo("RESOLVED");
        assertThat(done.path("evidence_ref").asText()).isEqualTo("verification:worker");
        assertThat(done.path("resolved_at").asText()).isNotBlank();

        // A resolved incident can only be reopened.
        assertThat(request("POST", "/" + id + "/transition", "tenant-a", "operator-3",
                transition("MITIGATING", 3, "x")).statusCode()).isEqualTo(409);
        assertThat(request("POST", "/" + id + "/transition", "tenant-a", "operator-3",
                transition("REOPENED", 3, "recurrence")).statusCode()).isEqualTo(200);

        HttpResponse<String> timeline = request("GET", "/" + id + "/timeline", "tenant-a",
                null, null);
        assertThat(timeline.statusCode()).isEqualTo(200);
        JsonNode events = mapper.readTree(timeline.body()).path("events");
        assertThat(events).hasSizeGreaterThanOrEqualTo(5);
        assertThat(events.get(0).path("event_type").asText()).isEqualTo("transition");
        assertThat(events.get(0).path("to_status").asText()).isEqualTo("REOPENED");
    }

    @Test
    void invalidStatusesAndMissingActorsAreRejected() throws Exception {
        HttpResponse<String> created = request("POST", "", "tenant-a", null,
                createBody("d3", "worker", "Disk pressure", "SEV3"));
        String id = mapper.readTree(created.body()).path("incident").path("incident_id").asText();

        assertThat(request("POST", "/" + id + "/transition", "tenant-a", null,
                "{\"status\":\"ACKNOWLEDGED\",\"expected_version\":0}").statusCode())
                .isEqualTo(400);
        assertThat(request("POST", "/" + id + "/transition", "tenant-a", "operator",
                "{\"status\":\"NOPE\",\"expected_version\":0}").statusCode()).isEqualTo(400);
        assertThat(request("POST", "/" + id + "/transition", "tenant-b", "operator",
                transition("ACKNOWLEDGED", 0, "x")).statusCode()).isEqualTo(404);
    }

    private String transition(String status, long version, String evidence) throws Exception {
        return mapper.writeValueAsString(Map.of(
                "status", status,
                "expected_version", version,
                "evidence_ref", evidence == null ? "" : evidence));
    }
}
