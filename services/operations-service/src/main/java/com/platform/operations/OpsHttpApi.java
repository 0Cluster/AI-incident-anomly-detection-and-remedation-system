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

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        try {
            return value == null || value.isBlank() ? fallback : Integer.parseInt(value.trim());
        } catch (NumberFormatException error) {
            return fallback;
        }
    }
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
    private final OperatorSession sessions;
    private final TenantRateLimiter rateLimiter;
    private final OpsMetrics metrics;
    private final InvestigationClient investigations;
    private final IncidentClient incidents;

    public OpsHttpApi(ObjectMapper mapper, OpsService service) {
        this(mapper, service, null, null, null, null);
    }

    public OpsHttpApi(ObjectMapper mapper, OpsService service, OidcAuthenticator oidc) {
        this(mapper, service, oidc, null, null, null);
    }

    public OpsHttpApi(
            ObjectMapper mapper, OpsService service, OidcAuthenticator oidc, Tracing tracing) {
        this(mapper, service, oidc, tracing, null, null);
    }

    public OpsHttpApi(
            ObjectMapper mapper,
            OpsService service,
            OidcAuthenticator oidc,
            Tracing tracing,
            ServiceMetadataRepository metadataRepository) {
        this(mapper, service, oidc, tracing, metadataRepository, null);
    }

    public OpsHttpApi(
            ObjectMapper mapper,
            OpsService service,
            OidcAuthenticator oidc,
            Tracing tracing,
            ServiceMetadataRepository metadataRepository,
            OperatorSession sessions) {
        this(mapper, service, oidc, tracing, metadataRepository, sessions,
                new TenantRateLimiter(new TenantRateLimiter.Config(
                        intEnv("OPS_RATE_LIMIT_PER_MINUTE", 600),
                        intEnv("OPS_RATE_LIMIT_BURST", 60))),
                new OpsMetrics());
    }

    OpsHttpApi(
            ObjectMapper mapper,
            OpsService service,
            OidcAuthenticator oidc,
            Tracing tracing,
            ServiceMetadataRepository metadataRepository,
            OperatorSession sessions,
            TenantRateLimiter rateLimiter,
            OpsMetrics metrics) {
        this(mapper, service, oidc, tracing, metadataRepository, sessions, rateLimiter, metrics,
                null);
    }

    OpsHttpApi(
            ObjectMapper mapper,
            OpsService service,
            OidcAuthenticator oidc,
            Tracing tracing,
            ServiceMetadataRepository metadataRepository,
            OperatorSession sessions,
            TenantRateLimiter rateLimiter,
            OpsMetrics metrics,
            InvestigationClient investigations) {
        this(mapper, service, oidc, tracing, metadataRepository, sessions, rateLimiter, metrics,
                investigations, null);
    }

    OpsHttpApi(
            ObjectMapper mapper,
            OpsService service,
            OidcAuthenticator oidc,
            Tracing tracing,
            ServiceMetadataRepository metadataRepository,
            OperatorSession sessions,
            TenantRateLimiter rateLimiter,
            OpsMetrics metrics,
            InvestigationClient investigations,
            IncidentClient incidents) {
        this.incidents = incidents;
        this.investigations = investigations;
        this.rateLimiter = rateLimiter;
        this.metrics = metrics;
        this.mapper = mapper;
        this.service = service;
        this.oidc = oidc;
        this.tracing = tracing;
        this.sessions = sessions;
        this.metadata = metadataRepository == null
                ? null
                : new ServiceMetadataApi(mapper, metadataRepository);
    }

    public HttpServer createServer(int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.createContext("/api/v1/", this::handle);
        if (sessions != null) {
            server.createContext("/login", this::handle);
            server.createContext("/oidc/", this::handle);
        }
        server.createContext("/", this::staticAsset);
        server.setExecutor(null);
        return server;
    }

    public void handle(HttpExchange exchange) throws IOException {
        String route = OpsMetrics.route(
                exchange.getRequestURI().getPath(), exchange.getRequestMethod());
        long startedNanos = System.nanoTime();
        metrics.begin();
        TraceContext inbound = TraceContext.parse(
                exchange.getRequestHeaders().getFirst("traceparent"));
        Tracing.Span span = tracing == null
                ? null
                : tracing.start(
                        inbound,
                        "HTTP " + exchange.getRequestMethod(),
                        Map.of("http.method", exchange.getRequestMethod()));
        if (span != null) {
            exchange.getResponseHeaders().add("traceparent", span.context().traceparent());
        }
        try {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod();
            if (sessions != null && loginRoute(exchange, path, method)) {
                return;
            }
            String authorization = exchange.getRequestHeaders().getFirst("Authorization");
            String tenant;
            String operator = null;
            OperatorSession.Identity identity = null;
            if (oidc != null && authorization != null) {
                try {
                    OidcAuthenticator.Principal principal = oidc.authenticate(authorization);
                    tenant = principal.tenantId();
                    operator = principal.subject();
                } catch (OidcAuthenticator.OidcException error) {
                    fail(exchange, 401, error.code());
                    return;
                }
            } else if (sessions != null) {
                java.util.Optional<OperatorSession.Identity> resolved =
                        sessions.lookup(exchange.getRequestHeaders().getFirst("Cookie"));
                if (resolved.isEmpty()) {
                    fail(exchange, 401, "session_required");
                    return;
                }
                identity = resolved.get();
                tenant = identity.tenantId();
                operator = identity.subject();
                boolean mutation = !method.equals("GET") && !method.equals("HEAD");
                if (mutation && !path.equals("/api/v1/logout")
                        && !OperatorSession.csrfMatches(
                                identity,
                                exchange.getRequestHeaders().getFirst(
                                        OperatorSession.CSRF_HEADER))) {
                    fail(exchange, 403, "csrf_invalid");
                    return;
                }
            } else if (oidc != null) {
                fail(exchange, 401, "token_required");
                return;
            } else {
                tenant = exchange.getRequestHeaders().getFirst("X-Tenant-Id");
                operator = exchange.getRequestHeaders().getFirst("X-Operator-Id");
                if (tenant == null || tenant.isBlank()) {
                    fail(exchange, 400, "tenant_header_required");
                    return;
                }
            }
            TenantRateLimiter.Decision decision =
                    rateLimiter.acquire(tenant, System.currentTimeMillis());
            if (!decision.allowed()) {
                exchange.getResponseHeaders().add(
                        "Retry-After", Long.toString(decision.retryAfterSeconds()));
                fail(exchange, 429, "rate_limited");
                return;
            }
            if (path.equals("/api/v1/session") && identity != null) {
                requireMethod(exchange, method, "GET");
                send(exchange, 200, mapper.writeValueAsBytes(Map.of(
                        "tenant_id", identity.tenantId(),
                        "subject", identity.subject(),
                        "csrf_token", identity.csrfToken())));
                return;
            }
            if (path.equals("/api/v1/logout") && sessions != null) {
                requireMethod(exchange, method, "POST");
                sessions.logout(exchange.getRequestHeaders().getFirst("Cookie"));
                exchange.getResponseHeaders().add("Set-Cookie", sessions.clearCookie());
                send(exchange, 200, mapper.writeValueAsBytes(Map.of("status", "logged_out")));
                return;
            }
            switch (path) {
                case "/api/v1/operations" -> {
                    requireMethod(exchange, method, "GET");
                    send(exchange, 200, mapper.writeValueAsBytes(Map.of("operations", service.operations())));
                }
                case "/api/v1/jobs" -> {
                    if (method.equals("GET")) {
                        send(exchange, 200, mapper.writeValueAsBytes(
                                Pagination.from(exchange).page(service.jobs(tenant), "jobs")));
                    } else if (method.equals("POST")) {
                        submit(exchange, tenant);
                    } else {
                        fail(exchange, 405, "method_not_allowed");
                    }
                }
                case "/api/v1/approvals" -> {
                    requireMethod(exchange, method, "GET");
                    send(exchange, 200, mapper.writeValueAsBytes(
                            Pagination.from(exchange).page(
                                    service.approvals(tenant), "approvals")));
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
                case "/api/v1/investigations" -> {
                    if (method.equals("GET")) {
                        Pagination page = Pagination.from(exchange);
                        send(exchange, 200, mapper.writeValueAsBytes(page.page(
                                service.investigations(tenant, page.limit(), page.offset()),
                                "investigations")));
                        return;
                    }
                    requireMethod(exchange, method, "POST");
                    if (investigations == null) {
                        fail(exchange, 404, "ai_not_configured");
                        return;
                    }
                    JsonNode body = readBody(exchange);
                    String incidentId = text(body, "incident_id");
                    String summary = text(body, "summary");
                    JsonNode evidence = body.path("evidence");
                    java.time.Instant now = java.time.Instant.now();
                    InvestigationClient.Result result;
                    try {
                        result = investigations.investigate(
                                tenant,
                                incidentId,
                                summary,
                                evidence,
                                span != null
                                        ? span.context().traceparent()
                                        : inbound == null ? null : inbound.traceparent());
                    } catch (InvestigationClient.InvestigationException error) {
                        service.recordInvestigation(new Model.InvestigationRecord(
                                tenant, incidentId, "FAILED", "unavailable",
                                Map.of("error", error.code()), null, operator == null
                                        ? "operator" : operator, now, java.time.Instant.now()));
                        throw error;
                    }
                    Map<String, Object> storedSummary = new java.util.LinkedHashMap<>();
                    storedSummary.put("status", result.statusValue());
                    storedSummary.put("root_cause", result.rootCause());
                    storedSummary.put("summary", result.summary());
                    storedSummary.put("ai_body", result.body());
                    service.recordInvestigation(new Model.InvestigationRecord(
                            tenant,
                            result.incidentId().isEmpty() ? incidentId : result.incidentId(),
                            result.statusValue().isEmpty() ? "COMPLETED" : result.statusValue(),
                            result.rootCause().isEmpty() ? "unknown" : result.rootCause(),
                            storedSummary,
                            result.traceId().isEmpty() ? null : result.traceId(),
                            operator == null ? "operator" : operator,
                            now,
                            java.time.Instant.now()));
                    send(exchange, 200, mapper.writeValueAsBytes(Map.of(
                            "incident_id", result.incidentId(),
                            "status", result.statusValue(),
                            "root_cause", result.rootCause(),
                            "summary", result.summary(),
                            "ai_body", result.body())));
                }
                case "/api/v1/audit" -> {
                    requireMethod(exchange, method, "GET");
                    send(exchange, 200, mapper.writeValueAsBytes(
                            Pagination.from(exchange).page(service.audit(tenant), "events")));
                }
                case "/api/v1/incidents" -> {
                    requireMethod(exchange, method, "GET");
                    if (incidents == null) {
                        fail(exchange, 404, "incidents_not_configured");
                        return;
                    }
                    try {
                        send(exchange, 200, mapper.writeValueAsBytes(incidents.list(tenant)));
                    } catch (IncidentClient.IncidentException error) {
                        incidentFailure(exchange, error);
                    }
                }
                default -> {
                    if (path.startsWith("/api/v1/incidents/")) {
                        requireMethod(exchange, method, "GET");
                        if (incidents == null) {
                            fail(exchange, 404, "incidents_not_configured");
                            return;
                        }
                        String rest = path.substring("/api/v1/incidents/".length());
                        int slash = rest.indexOf('/');
                        String incidentId = slash < 0 ? rest : rest.substring(0, slash);
                        String action = slash < 0 ? "" : rest.substring(slash + 1);
                        try {
                            if (action.isEmpty()) {
                                send(exchange, 200, mapper.writeValueAsBytes(
                                        incidents.incident(tenant, incidentId)));
                            } else if (action.equals("timeline")) {
                                send(exchange, 200, mapper.writeValueAsBytes(
                                        incidents.timeline(tenant, incidentId)));
                            } else {
                                fail(exchange, 404, "not_found");
                            }
                        } catch (IncidentClient.IncidentException error) {
                            incidentFailure(exchange, error);
                        }
                        return;
                    }
                    if (path.startsWith("/api/v1/investigations/")) {
                        requireMethod(exchange, method, "GET");
                        String incidentId = path.substring("/api/v1/investigations/".length());
                        Model.InvestigationRecord record =
                                service.investigation(tenant, incidentId);
                        if (record == null) {
                            fail(exchange, 404, "investigation_not_found");
                            return;
                        }
                        send(exchange, 200, mapper.writeValueAsBytes(record));
                        return;
                    }
                    if (metadata == null || !metadata.route(exchange, path, method, tenant)) {
                        routeById(exchange, path, method, tenant, operator);
                    }
                }
            }
        } catch (MethodNotAllowed error) {
            fail(exchange, 405, "method_not_allowed");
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
            Object status = exchange.getAttribute("ops.http.status");
            int code = status instanceof Integer value ? value : 500;
            if (span != null) {
                span.finish(code);
            }
            metrics.end(route, code, System.nanoTime() - startedNanos);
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
            if (action && method.equals("POST")
                    && (parts[5].equals("approve") || parts[5].equals("reject"))) {
                // The approval route names an approval; the service works on its job.
                decideApproval(exchange, tenant, operator, approval.jobId(),
                        parts[5].equals("approve"));
                return;
            }
            if (action && method.equals("POST") && parts[5].equals("revoke")) {
                if (operator == null || operator.isBlank()) {
                    fail(exchange, 400, "operator_header_required");
                    return;
                }
                JsonNode body = readBody(exchange);
                send(exchange, 200, mapper.writeValueAsBytes(service.revokeApproval(
                        tenant, id, operator, body.path("reason").asText("operator revocation"))));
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
        if (action && parts[5].equals("timeline")) {
            requireMethod(exchange, method, "GET");
            Pagination page = Pagination.from(exchange);
            send(exchange, 200, mapper.writeValueAsBytes(page.page(
                    service.jobTimeline(tenant, id, Pagination.MAX_LIMIT), "events")));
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
        String route = OpsMetrics.route(
                exchange.getRequestURI().getPath(), exchange.getRequestMethod());
        long startedNanos = System.nanoTime();
        metrics.begin();
        try {
            staticAssetInner(exchange);
        } finally {
            Object status = exchange.getAttribute("ops.http.status");
            metrics.end(
                    route,
                    status instanceof Integer value ? value : 500,
                    System.nanoTime() - startedNanos);
        }
    }

    private void staticAssetInner(HttpExchange exchange) throws IOException {
        if (exchange.getRequestURI().getPath().equals("/metrics")) {
            byte[] body = metrics.renderPrometheus().getBytes(StandardCharsets.UTF_8);
            exchange.setAttribute("ops.http.status", 200);
            exchange.getResponseHeaders().add("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.getResponseHeaders().add("Cache-Control", "no-store");
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
            return;
        }
        if (!exchange.getRequestMethod().equals("GET")) {
            exchange.setAttribute("ops.http.status", 405);
            exchange.getResponseHeaders().add("Allow", "GET");
            exchange.sendResponseHeaders(405, -1);
            exchange.close();
            return;
        }
        String[] asset = STATIC_ASSETS.get(exchange.getRequestURI().getPath());
        if (asset == null) {
            exchange.setAttribute("ops.http.status", 404);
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
                exchange.setAttribute("ops.http.status", 404);
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            byte[] body = input.readAllBytes();
            exchange.setAttribute("ops.http.status", 200);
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

    /**
     * Login routes run before tenant resolution. They are same-origin browser
     * endpoints, not part of the versioned API.
     */
    private boolean loginRoute(HttpExchange exchange, String path, String method)
            throws IOException {
        switch (path) {
            case "/login" -> {
                requireMethod(exchange, method, "GET");
                OperatorSession.LoginStart start = sessions.beginLogin();
                redirect(exchange, start.location());
                return true;
            }
            case "/oidc/callback" -> {
                requireMethod(exchange, method, "GET");
                String query = exchange.getRequestURI().getRawQuery();
                String code = queryParam(query, "code");
                String state = queryParam(query, "state");
                try {
                    OperatorSession.LoginResult result = sessions.completeLogin(code, state);
                    exchange.getResponseHeaders().add("Set-Cookie", result.setCookie());
                    redirect(exchange, "/");
                } catch (OperatorSession.LoginException error) {
                    fail(exchange, 401, error.code());
                }
                return true;
            }
            default -> {
                return false;
            }
        }
    }

    private static String queryParam(String query, String name) {
        if (query == null) {
            return null;
        }
        for (String pair : query.split("&")) {
            String[] entry = pair.split("=", 2);
            if (entry.length == 2 && entry[0].equals(name)) {
                return java.net.URLDecoder.decode(entry[1], StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private static void redirect(HttpExchange exchange, String location) throws IOException {
        exchange.setAttribute("ops.http.status", 302);
        exchange.getResponseHeaders().add("Location", location);
        exchange.getResponseHeaders().add("Cache-Control", "no-store");
        exchange.sendResponseHeaders(302, -1);
        exchange.close();
    }

    private void submit(HttpExchange exchange, String tenant) throws IOException {
        JsonNode body = readBody(exchange);
        if (body.hasNonNull("tenant_id") && !body.get("tenant_id").asText().equals(tenant)) {
            fail(exchange, 403, "tenant_mismatch");
            return;
        }
        String parameterHash = text(body, "parameter_hash");
        Map<String, Object> arguments = Map.of();
        JsonNode argumentNode = body.get("arguments");
        if (argumentNode != null && !argumentNode.isNull()) {
            try {
                CanonicalParameters.Canonical canonical =
                        CanonicalParameters.canonicalize(argumentNode);
                if (!parameterHash.isBlank() && !parameterHash.equals(canonical.hash())) {
                    fail(exchange, 400, "parameter_hash_mismatch");
                    return;
                }
                parameterHash = canonical.hash();
                arguments = canonical.asMap();
            } catch (IllegalArgumentException error) {
                fail(exchange, 400, error.getMessage());
                return;
            }
        }
        JobRequest request = new JobRequest(
                tenant,
                text(body, "host_id"),
                text(body, "agent_id"),
                text(body, "operation_id"),
                number(body, "operation_version"),
                parameterHash,
                number(body, "playbook_version"),
                text(body, "proposer"),
                arguments);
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
        Job before = service.job(tenant, id);
        Job job = service.approve(tenant, id, operator, request);
        if (before != null) {
            metrics.recordApprovalLatency(
                    java.time.Duration.between(before.createdAt(), java.time.Instant.now())
                            .toNanos());
        }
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

    static void requireMethod(HttpExchange exchange, String actual, String expected)
            throws IOException {
        if (!actual.equals(expected)) {
            throw new MethodNotAllowed();
        }
    }

    /** Unchecked control-flow signal so a failed method check cannot double-send. */
    static final class MethodNotAllowed extends RuntimeException {
        MethodNotAllowed() {
            super("method_not_allowed");
        }
    }

    static void fail(HttpExchange exchange, int status, String code) throws IOException {
        byte[] body = ("{\"error\":\"" + code.replace("\"", "") + "\"}").getBytes(StandardCharsets.UTF_8);
        send(exchange, status, body);
    }

    private static void incidentFailure(
            HttpExchange exchange, IncidentClient.IncidentException error) throws IOException {
        int status = error.status() == 404 || error.status() == 503 ? error.status() : 502;
        fail(exchange, status, error.code());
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
