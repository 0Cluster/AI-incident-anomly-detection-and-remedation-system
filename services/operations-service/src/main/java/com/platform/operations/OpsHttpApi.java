package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.operations.Model.ApprovalRequest;
import com.platform.operations.Model.Job;
import com.platform.operations.Model.JobRequest;
import com.platform.operations.trace.TraceContext;
import com.platform.operations.trace.Tracing;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Versioned REST boundary using the established JDK HttpServer pattern.
 *
 * <p>Tenant and operator identity are taken from X-Tenant-Id and X-Operator-Id
 * headers in this local facade. That is a test seam, not production
 * authentication; a deployment must derive both from verified credentials.</p>
 */
public final class OpsHttpApi {
    private static final Logger LOG = LoggerFactory.getLogger(OpsHttpApi.class);
    private static final int MAX_BODY_BYTES = 64 * 1024;
    private static final Map<String, String[]> STATIC_ASSETS = Map.of(
            "/", new String[] {"web/index.html", "text/html; charset=utf-8"},
            "/index.html", new String[] {"web/index.html", "text/html; charset=utf-8"},
            "/app.js", new String[] {"web/app.js", "text/javascript; charset=utf-8"},
            "/styles.css", new String[] {"web/styles.css", "text/css; charset=utf-8"});
    private final ObjectMapper mapper;
    private final OpsService service;
    private final OidcAuthenticator oidc;
    private final Tracing tracing;
    private final ServiceMetadataApi metadata;

    public OpsHttpApi(ObjectMapper mapper, OpsService service) {
        this(mapper, service, null, null, null);
    }

    public OpsHttpApi(ObjectMapper mapper, OpsService service, OidcAuthenticator oidc) {
        this(mapper, service, oidc, null, null);
    }

    public OpsHttpApi(
            ObjectMapper mapper, OpsService service, OidcAuthenticator oidc, Tracing tracing) {
        this(mapper, service, oidc, tracing, null);
    }

    public OpsHttpApi(
            ObjectMapper mapper,
            OpsService service,
            OidcAuthenticator oidc,
            Tracing tracing,
            ServiceMetadataRepository metadataRepository) {
        this.mapper = mapper;
        this.service = service;
        this.oidc = oidc;
        this.tracing = tracing;
        this.metadata = metadataRepository == null
                ? null
                : new ServiceMetadataApi(mapper, metadataRepository);
    }

    public HttpServer createServer(int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.createContext("/api/v1/", this::handle);
        server.createContext("/", this::staticAsset);
        server.setExecutor(null);
        return server;
    }

    public void handle(HttpExchange exchange) throws IOException {
        Tracing.Span span = tracing == null
                ? null
                : tracing.start(
                        TraceContext.parse(exchange.getRequestHeaders().getFirst("traceparent")),
                        "HTTP " + exchange.getRequestMethod(),
                        Map.of("http.method", exchange.getRequestMethod()));
        if (span != null) {
            exchange.getResponseHeaders().add("traceparent", span.context().traceparent());
        }
        try {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod();
            String tenant;
            String operator = null;
            if (oidc != null) {
                try {
                    OidcAuthenticator.Principal principal = oidc.authenticate(
                            exchange.getRequestHeaders().getFirst("Authorization"));
                    tenant = principal.tenantId();
                    operator = principal.subject();
                } catch (OidcAuthenticator.OidcException error) {
                    fail(exchange, 401, error.code());
                    return;
                }
            } else {
                tenant = exchange.getRequestHeaders().getFirst("X-Tenant-Id");
                operator = exchange.getRequestHeaders().getFirst("X-Operator-Id");
                if (tenant == null || tenant.isBlank()) {
                    fail(exchange, 400, "tenant_header_required");
                    return;
                }
            }
            switch (path) {
                case "/api/v1/operations" -> {
                    requireMethod(exchange, method, "GET");
                    send(exchange, 200, mapper.writeValueAsBytes(Map.of("operations", service.operations())));
                }
                case "/api/v1/jobs" -> {
                    if (method.equals("GET")) {
                        send(exchange, 200, mapper.writeValueAsBytes(Map.of("jobs", service.jobs(tenant))));
                    } else if (method.equals("POST")) {
                        submit(exchange, tenant);
                    } else {
                        fail(exchange, 405, "method_not_allowed");
                    }
                }
                case "/api/v1/approvals" -> {
                    requireMethod(exchange, method, "GET");
                    send(exchange, 200, mapper.writeValueAsBytes(Map.of("approvals", service.approvals(tenant))));
                }
                case "/api/v1/policies" -> {
                    requireMethod(exchange, method, "GET");
                    send(exchange, 200, mapper.writeValueAsBytes(Map.of("policy_version", OpsService.POLICY_VERSION)));
                }
                case "/api/v1/playbooks" -> {
                    requireMethod(exchange, method, "GET");
                    send(exchange, 200, mapper.writeValueAsBytes(Map.of(
                            "status", "not_implemented", "playbooks", java.util.List.of())));
                }
                case "/api/v1/audit" -> {
                    requireMethod(exchange, method, "GET");
                    send(exchange, 200, mapper.writeValueAsBytes(Map.of("events", service.audit(tenant))));
                }
                default -> {
                    if (metadata == null || !metadata.route(exchange, path, method, tenant)) {
                        routeById(exchange, path, method, tenant, operator);
                    }
                }
            }
        } catch (IllegalArgumentException error) {
            fail(exchange, 400, error.getMessage());
        } catch (IllegalStateException error) {
            fail(exchange, 409, error.getMessage());
        } catch (OpsService.PolicyDeniedException error) {
            send(exchange, 403, mapper.writeValueAsBytes(Map.of(
                    "error", "policy_denied", "decision", error.decision())));
        } catch (Exception error) {
            LOG.error("operations request failed", error);
            fail(exchange, 500, "internal_error");
        } finally {
            if (span != null) {
                Object status = exchange.getAttribute("ops.http.status");
                span.finish(status instanceof Integer value ? value : 500);
            }
        }
    }

    private void routeById(
            HttpExchange exchange, String path, String method, String tenant, String operator)
            throws IOException {
        String[] parts = path.split("/");
        if (parts.length < 5 || !parts[3].equals("jobs") && !parts[3].equals("approvals")) {
            fail(exchange, 404, "not_found");
            return;
        }
        String id = parts[4];
        boolean isApproval = parts[3].equals("approvals");
        boolean action = parts.length == 6;
        if (isApproval) {
            Model.Approval approval = service.approval(tenant, id);
            if (approval == null) {
                fail(exchange, 404, "not_found");
                return;
            }
            if (action && method.equals("POST") && (parts[5].equals("approve") || parts[5].equals("reject"))) {
                decideApproval(exchange, tenant, operator, id, parts[5].equals("approve"));
                return;
            }
            requireMethod(exchange, method, "GET");
            send(exchange, 200, mapper.writeValueAsBytes(approval));
            return;
        }

        Job job = service.job(tenant, id);
        if (job == null) {
            fail(exchange, 404, "not_found");
            return;
        }
        if (action && method.equals("POST")
                && (parts[5].equals("approve") || parts[5].equals("reject"))) {
            decideApproval(exchange, tenant, operator, id, parts[5].equals("approve"));
            return;
        }
        if (action && parts[5].equals("cancel")) {
            requireMethod(exchange, method, "POST");
            JsonNode body = readBody(exchange);
            String reason = body.path("reason").asText("");
            send(exchange, 200, mapper.writeValueAsBytes(service.cancel(tenant, id, reason)));
            return;
        }
        requireMethod(exchange, method, "GET");
        String digest = service.digestFor(tenant, id);
        send(exchange, 200, mapper.writeValueAsBytes(Map.of("job", job, "request_digest", digest == null ? "" : digest)));
    }

    /**
     * Serve the allowlisted operator console assets. Exact path matching means
     * no traversal, no directory listing, and no arbitrary classpath reads.
     */
    private void staticAsset(HttpExchange exchange) throws IOException {
        if (!exchange.getRequestMethod().equals("GET")) {
            exchange.getResponseHeaders().add("Allow", "GET");
            exchange.sendResponseHeaders(405, -1);
            exchange.close();
            return;
        }
        String[] asset = STATIC_ASSETS.get(exchange.getRequestURI().getPath());
        if (asset == null) {
            byte[] body = "not_found".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(404, body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
            return;
        }
        try (InputStream input = OpsHttpApi.class.getClassLoader().getResourceAsStream(asset[0])) {
            if (input == null) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            byte[] body = input.readAllBytes();
            exchange.getResponseHeaders().add("Content-Type", asset[1]);
            exchange.getResponseHeaders().add("Cache-Control", "no-store");
            exchange.getResponseHeaders().add("X-Content-Type-Options", "nosniff");
            exchange.getResponseHeaders().add(
                    "Content-Security-Policy",
                    "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
        }
    }

    private void submit(HttpExchange exchange, String tenant) throws IOException {
        JsonNode body = readBody(exchange);
        if (body.hasNonNull("tenant_id") && !body.get("tenant_id").asText().equals(tenant)) {
            fail(exchange, 403, "tenant_mismatch");
            return;
        }
        JobRequest request = new JobRequest(
                tenant,
                text(body, "host_id"),
                text(body, "agent_id"),
                text(body, "operation_id"),
                number(body, "operation_version"),
                text(body, "parameter_hash"),
                number(body, "playbook_version"),
                text(body, "proposer"));
        Job job = service.submit(request);
        send(exchange, 201, mapper.writeValueAsBytes(Map.of(
                "job", job, "request_digest", service.digestFor(tenant, job.jobId()))));
    }

    private void decideApproval(
            HttpExchange exchange, String tenant, String operator, String id, boolean approved)
            throws IOException {
        if (operator == null || operator.isBlank()) {
            fail(exchange, 400, "operator_header_required");
            return;
        }
        JsonNode body = readBody(exchange);
        ApprovalRequest request = new ApprovalRequest(
                approved,
                body.path("reason").asText(""),
                text(body, "expected_digest"));
        Job job = service.approve(tenant, id, operator, request);
        send(exchange, 200, mapper.writeValueAsBytes(job));
    }

    private JsonNode readBody(HttpExchange exchange) throws IOException {
        byte[] bytes = exchange.getRequestBody().readAllBytes();
        if (bytes.length > MAX_BODY_BYTES) {
            throw new IllegalArgumentException("body_too_large");
        }
        return mapper.readTree(bytes);
    }

    private static String text(JsonNode body, String field) {
        JsonNode value = body.get(field);
        return value == null || value.isNull() ? "" : value.asText();
    }

    private static int number(JsonNode body, String field) {
        JsonNode value = body.get(field);
        return value == null || value.isNull() ? 0 : value.asInt();
    }

    static void requireMethod(HttpExchange exchange, String actual, String expected) throws IOException {
        if (!actual.equals(expected)) {
            fail(exchange, 405, "method_not_allowed");
        }
    }

    static void fail(HttpExchange exchange, int status, String code) throws IOException {
        byte[] body = ("{\"error\":\"" + code.replace("\"", "") + "\"}").getBytes(StandardCharsets.UTF_8);
        send(exchange, status, body);
    }

    static void send(HttpExchange exchange, int status, byte[] body) throws IOException {
        exchange.setAttribute("ops.http.status", status);
        exchange.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, body.length);
        try (var output = exchange.getResponseBody()) {
            output.write(body);
        }
    }
}
