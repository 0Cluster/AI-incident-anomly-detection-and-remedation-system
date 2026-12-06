package com.platform.operations;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Bounded Prometheus metrics for the operations facade.
 *
 * <p>Labels are an allowlisted route name and a status class, never the raw
 * path, tenant, or error text. Cardinality is therefore fixed.</p>
 */
public final class OpsMetrics {
    private static final String[] ROUTES = {
        "operations", "jobs", "job", "approvals", "approval", "policies", "playbooks",
        "audit", "services", "service", "detection", "session", "login", "callback",
        "logout", "console", "other"
    };

    private final LongAdder requests = new LongAdder();
    private final LongAdder rejected = new LongAdder();
    private final AtomicLong inFlight = new AtomicLong();
    private final AtomicLong durationNanos = new AtomicLong();
    private final Map<String, LongAdder> byRouteStatus = new ConcurrentHashMap<>();
    private final AtomicLong approvalLatencyNanos = new AtomicLong();
    private final AtomicLong approvalLatencyMaxNanos = new AtomicLong();
    private final AtomicLong approvalLatencyCount = new AtomicLong();

    /** Map a request to a fixed route label. */
    public static String route(String path, String method) {
        if (path == null) {
            return "other";
        }
        if (path.equals("/") || path.equals("/app.js") || path.equals("/styles.css")
                || path.equals("/index.html")) {
            return "console";
        }
        if (path.equals("/metrics")) {
            return "other";
        }
        if (path.equals("/login")) {
            return "login";
        }
        if (path.startsWith("/oidc/")) {
            return "callback";
        }
        if (path.startsWith("/api/v1/")) {
            String[] parts = path.split("/");
            String resource = parts.length > 3 ? parts[3] : "other";
            String route = switch (resource) {
                case "operations", "jobs", "approvals", "policies", "playbooks", "audit",
                        "services", "detection", "session", "logout" -> resource;
                default -> "other";
            };
            // Distinguish a single-resource read from a collection.
            if ((route.equals("jobs") || route.equals("services"))
                    && parts.length > 4 && !parts[4].isEmpty()) {
                return route.equals("jobs") ? "job" : "service";
            }
            if (route.equals("approvals") && parts.length > 4 && !parts[4].isEmpty()) {
                return "approval";
            }
            return route;
        }
        return "other";
    }

    public void begin() {
        inFlight.incrementAndGet();
    }

    public void end(String route, int status, long elapsedNanos) {
        inFlight.decrementAndGet();
        requests.increment();
        durationNanos.addAndGet(Math.max(0, elapsedNanos));
        if (status == 429) {
            rejected.increment();
        }
        String key = route + "|" + statusClass(status);
        byRouteStatus.computeIfAbsent(key, ignored -> new LongAdder()).increment();
    }

    /** Record the job-creation to approval-decision latency. */
    public void recordApprovalLatency(long nanos) {
        long bounded = Math.max(0, Math.min(nanos, 86_400_000_000_000L));
        approvalLatencyNanos.addAndGet(bounded);
        approvalLatencyMaxNanos.accumulateAndGet(bounded, Math::max);
        approvalLatencyCount.incrementAndGet();
    }

    private static String statusClass(int status) {
        if (status >= 200 && status < 300) {
            return "2xx";
        }
        if (status >= 300 && status < 400) {
            return "3xx";
        }
        if (status >= 400 && status < 500) {
            return "4xx";
        }
        return "5xx";
    }

    public long requests() {
        return requests.sum();
    }

    public long rejected() {
        return rejected.sum();
    }

    public long inFlight() {
        return inFlight.get();
    }

    public long durationNanos() {
        return durationNanos.get();
    }

    /** Stable, bounded Prometheus text exposition. */
    public String renderPrometheus() {
        StringBuilder output = new StringBuilder();
        output.append("# TYPE ops_http_requests_total counter\n");
        output.append("ops_http_requests_total ").append(requests.sum()).append('\n');
        output.append("# TYPE ops_http_requests_in_flight gauge\n");
        output.append("ops_http_requests_in_flight ").append(inFlight.get()).append('\n');
        output.append("# TYPE ops_http_request_duration_seconds_total counter\n");
        output.append("ops_http_request_duration_seconds_total ")
                .append(durationNanos.get() / 1_000_000_000.0).append('\n');
        output.append("# TYPE ops_http_rate_limited_total counter\n");
        output.append("ops_http_rate_limited_total ").append(rejected.sum()).append('\n');
        output.append("# TYPE ops_approval_latency_seconds summary\n");
        output.append("ops_approval_latency_seconds_sum ")
                .append(approvalLatencyNanos.get() / 1_000_000_000.0).append('\n');
        output.append("ops_approval_latency_seconds_count ")
                .append(approvalLatencyCount.get()).append('\n');
        output.append("ops_approval_latency_seconds_max ")
                .append(approvalLatencyMaxNanos.get() / 1_000_000_000.0).append('\n');
        output.append("# TYPE ops_http_responses_total counter\n");
        String[] keys = byRouteStatus.keySet().toArray(new String[0]);
        java.util.Arrays.sort(keys);
        for (String key : keys) {
            String[] parts = key.split("\\|", 2);
            output.append("ops_http_responses_total{route=\"")
                    .append(parts[0])
                    .append("\",status_class=\"")
                    .append(parts[1])
                    .append("\"} ")
                    .append(byRouteStatus.get(key).sum())
                    .append('\n');
        }
        return output.toString();
    }

    /** Route names, for a bounded-cardinality check in tests. */
    public static java.util.List<String> routeNames() {
        java.util.List<String> names = new java.util.ArrayList<>();
        for (String route : ROUTES) {
            names.add(route.toLowerCase(Locale.ROOT));
        }
        return names;
    }
}
