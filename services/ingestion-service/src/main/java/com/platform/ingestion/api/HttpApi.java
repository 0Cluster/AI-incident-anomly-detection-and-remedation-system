package com.platform.ingestion.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.consumer.ConsumerMetricsSnapshot;
import com.platform.ingestion.lifecycle.IngestionLifecycle;
import com.platform.ingestion.lifecycle.IngestionState;
import com.platform.ingestion.metrics.MetricsCollector;
import com.platform.ingestion.metrics.MetricsCollector.RejectionReason;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.persistence.IncidentCircuitBreakerSnapshot;
import com.platform.ingestion.queue.EventQueue;
import com.platform.ingestion.queue.QueueSnapshot;
import com.platform.ingestion.ratelimit.RateLimitDecision;
import com.platform.ingestion.ratelimit.RateLimiter;
import com.platform.ingestion.service.AdmissionResult;
import com.platform.ingestion.service.EventAdmissionService;
import com.platform.ingestion.service.EventValidator;
import com.platform.ingestion.service.MalformedRequestException;
import com.platform.ingestion.service.ValidationException;
import com.sun.net.httpserver.HttpExchange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * HTTP boundary.
 *
 * <p>Status contract:</p>
 * <ul>
 *   <li>202: validated event was offered to the bounded queue. With durable
 *       admission configured it was also persisted; it is not necessarily
 *       processed yet. Without durable admission, 202 is not a durability
 *       guarantee.</li>
 *   <li>400: malformed JSON, invalid Content-Length, or invalid timestamp
 *       syntax.</li>
 *   <li>413: body exceeded the byte ceiling, including chunked bodies.</li>
 *   <li>415: unsupported Content-Type or non-identity Content-Encoding.</li>
 *   <li>422: field/schema validation failed.</li>
 *   <li>429: the configured per-source Redis sliding-window quota rejected
 *       the validated event before queue admission.</li>
 *   <li>503: queue full (Retry-After: 1), limiter unavailable under the
 *       fail-closed policy (Retry-After: 1), durability could not be
 *       confirmed (Retry-After: 1), or shutting down (Retry-After: 5).</li>
 * </ul>
 */
public final class HttpApi {

    private static final Logger LOG = LoggerFactory.getLogger(HttpApi.class);

    private static final int STATUS_OK = 200;
    private static final int STATUS_ACCEPTED = 202;
    private static final int STATUS_BAD_REQUEST = 400;
    private static final int STATUS_NOT_FOUND = 404;
    private static final int STATUS_METHOD_NOT_ALLOWED = 405;
    private static final int STATUS_PAYLOAD_TOO_LARGE = 413;
    private static final int STATUS_UNSUPPORTED_MEDIA_TYPE = 415;
    private static final int STATUS_UNPROCESSABLE_ENTITY = 422;
    private static final int STATUS_TOO_MANY_REQUESTS = 429;
    private static final int STATUS_INTERNAL_SERVER_ERROR = 500;
    private static final int STATUS_SERVICE_UNAVAILABLE = 503;

    private final ObjectMapper mapper;
    private final IngestionLifecycle lifecycle;
    private final EventQueue queue;
    private final EventValidator validator;
    private final EventAdmissionService admission;
    private final RateLimiter rateLimiter;
    private final IngestionConfig config;
    private final MetricsCollector metrics;
    private final Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreaker;
    private final Supplier<ConsumerMetricsSnapshot> consumerMetrics;

    public HttpApi(
            ObjectMapper mapper,
            IngestionLifecycle lifecycle,
            EventQueue queue,
            EventValidator validator,
            EventAdmissionService admission,
            RateLimiter rateLimiter,
            IngestionConfig config,
            MetricsCollector metrics) {
        this(mapper, lifecycle, queue, validator, admission, rateLimiter, config, metrics,
                null, null);
    }

    public HttpApi(
            ObjectMapper mapper,
            IngestionLifecycle lifecycle,
            EventQueue queue,
            EventValidator validator,
            EventAdmissionService admission,
            RateLimiter rateLimiter,
            IngestionConfig config,
            MetricsCollector metrics,
            Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreaker) {
        this(mapper, lifecycle, queue, validator, admission, rateLimiter, config, metrics,
                incidentCircuitBreaker, null);
    }

    public HttpApi(
            ObjectMapper mapper,
            IngestionLifecycle lifecycle,
            EventQueue queue,
            EventValidator validator,
            EventAdmissionService admission,
            RateLimiter rateLimiter,
            IngestionConfig config,
            MetricsCollector metrics,
            Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreaker,
            Supplier<ConsumerMetricsSnapshot> consumerMetrics) {
        this.mapper = Objects.requireNonNull(mapper);
        this.lifecycle = Objects.requireNonNull(lifecycle);
        this.queue = Objects.requireNonNull(queue);
        this.validator = Objects.requireNonNull(validator);
        this.admission = Objects.requireNonNull(admission);
        this.rateLimiter = Objects.requireNonNull(rateLimiter);
        this.config = Objects.requireNonNull(config);
        this.metrics = Objects.requireNonNull(metrics);
        this.incidentCircuitBreaker = incidentCircuitBreaker;
        this.consumerMetrics = consumerMetrics;
    }

    public void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        boolean eventRequest = "/events".equals(path);
        EventRequestState requestState = new EventRequestState();
        long startNanos = eventRequest ? System.nanoTime() : 0L;
        if (eventRequest) {
            metrics.requestStarted();
        }

        try {
            if (config.debugHeaders()) {
                exchange.getResponseHeaders().set(
                        "X-Request-Thread-Virtual",
                        Boolean.toString(Thread.currentThread().isVirtual()));
            }
            if ("/healthz".equals(path)) {
                handleHealth(exchange);
                return;
            }
            if (eventRequest) {
                handleEvents(exchange, requestState);
                return;
            }
            sendProblem(exchange, STATUS_NOT_FOUND,
                    "urn:problem:ingestion:not-found",
                    "Not Found",
                    "No resource exists at " + path,
                    null);
        } catch (PayloadTooLargeException ex) {
            if (eventRequest) {
                recordRejection(requestState, RejectionReason.PAYLOAD_TOO_LARGE);
            }
            sendProblem(exchange, STATUS_PAYLOAD_TOO_LARGE,
                    "urn:problem:ingestion:payload-too-large",
                    "Payload Too Large",
                    ex.getMessage(),
                    null);
        } catch (UnsupportedMediaTypeException ex) {
            if (eventRequest) {
                recordRejection(requestState, RejectionReason.UNSUPPORTED_MEDIA_TYPE);
            }
            sendProblem(exchange, STATUS_UNSUPPORTED_MEDIA_TYPE,
                    "urn:problem:ingestion:unsupported-media-type",
                    "Unsupported Media Type",
                    ex.getMessage(),
                    null);
        } catch (MalformedRequestException ex) {
            if (eventRequest) {
                recordRejection(requestState, RejectionReason.MALFORMED_REQUEST);
            }
            sendProblem(exchange, STATUS_BAD_REQUEST,
                    "urn:problem:ingestion:malformed-request",
                    "Bad Request",
                    ex.getMessage(),
                    null);
        } catch (ValidationException ex) {
            if (eventRequest) {
                recordRejection(requestState, RejectionReason.FIELD_VALIDATION);
            }
            List<FieldErrorResponse> errors = ex.errors().stream()
                    .map(error -> new FieldErrorResponse(error.field(), error.message()))
                    .toList();
            sendProblem(exchange, STATUS_UNPROCESSABLE_ENTITY,
                    "urn:problem:ingestion:validation-failed",
                    "Unprocessable Entity",
                    "One or more request fields are invalid.",
                    errors);
        } catch (IOException ex) {
            if (eventRequest) {
                recordRejection(requestState, RejectionReason.IO_ERROR);
            }
            // Usually a client disconnect or a failed response write. There is
            // no useful HTTP status to send if the exchange is already broken.
            LOG.debug("HTTP exchange I/O failure method={} path={}: {}",
                    exchange.getRequestMethod(), path, ex.getMessage());
        } catch (Exception ex) {
            if (eventRequest) {
                recordRejection(requestState, RejectionReason.INTERNAL_ERROR);
            }
            LOG.error("unexpected request failure method={} path={}",
                    exchange.getRequestMethod(), path, ex);
            if (exchange.getResponseCode() == -1) {
                try {
                    sendProblem(exchange, STATUS_INTERNAL_SERVER_ERROR,
                            "urn:problem:ingestion:internal-error",
                            "Internal Server Error",
                            "An unexpected error occurred.",
                            null);
                } catch (IOException writeFailure) {
                    LOG.debug("could not write 500 response for {} {}", exchange.getRequestMethod(), path,
                            writeFailure);
                }
            }
        } finally {
            try {
                exchange.close();
            } finally {
                if (eventRequest) {
                    metrics.requestCompleted(System.nanoTime() - startNanos);
                }
            }
        }
    }

    private void recordRejection(EventRequestState state, RejectionReason reason) {
        if (state.admitted || state.rejectionRecorded) {
            return;
        }
        state.rejectionRecorded = true;
        metrics.eventRejected(reason);
    }

    /**
     * Mutable per-request outcome. It prevents a response-write failure after
     * a queue/validation rejection from being counted as a second rejection.
     */
    private static final class EventRequestState {
        private boolean admitted;
        private boolean rejectionRecorded;
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            methodNotAllowed(exchange, "GET");
            return;
        }
        QueueSnapshot snapshot = queue.snapshot();
        IngestionState state = lifecycle.state();
        int status = state == IngestionState.RUNNING ? STATUS_OK : STATUS_SERVICE_UNAVAILABLE;
        HealthResponse health = new HealthResponse(
                state.name(),
                snapshot.size(),
                snapshot.capacity(),
                snapshot.offeredCount(),
                snapshot.acceptedCount(),
                snapshot.rejectedCount(),
                snapshot.processedCount(),
                snapshot.failedCount(),
                snapshot.shutdownRejectedCount(),
                metrics.snapshot(),
                circuitBreakerSnapshot(),
                consumerMetricsSnapshot());
        HttpResponses.sendJson(exchange, mapper, status, health, HttpResponses.JSON_CONTENT_TYPE);
    }

    private ConsumerMetricsSnapshot consumerMetricsSnapshot() {
        if (consumerMetrics == null) {
            return null;
        }
        try {
            return consumerMetrics.get();
        } catch (RuntimeException ex) {
            LOG.warn("Could not read consumer metrics: {}", ex.toString());
            return null;
        }
    }

    private IncidentCircuitBreakerSnapshot circuitBreakerSnapshot() {
        if (incidentCircuitBreaker == null) {
            return null;
        }
        try {
            return incidentCircuitBreaker.get();
        } catch (RuntimeException ex) {
            LOG.warn("could not read incident circuit breaker state: {}", ex.toString());
            return null;
        }
    }

    private void handleEvents(HttpExchange exchange, EventRequestState requestState) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod())) {
            recordRejection(requestState, RejectionReason.METHOD_NOT_ALLOWED);
            methodNotAllowed(exchange, "POST");
            return;
        }
        requireJsonContentType(exchange);
        rejectUnsupportedContentEncoding(exchange);

        byte[] body = BoundedBodyReader.read(exchange, config.maxBodyBytes(), metrics);
        if (body.length == 0) {
            throw new MalformedRequestException("Request body must contain a JSON object");
        }
        JsonNode root;
        try {
            root = mapper.readTree(body);
        } catch (JsonProcessingException ex) {
            throw new MalformedRequestException("Request body is not valid JSON", ex);
        }
        if (root == null || root.isMissingNode()) {
            throw new MalformedRequestException("Request body must contain a JSON object");
        }

        validator.validate(root);

        EventPayload event;
        try {
            event = mapper.treeToValue(root, EventPayload.class);
        } catch (JsonProcessingException | IllegalArgumentException ex) {
            throw new MalformedRequestException("Request body could not be mapped to an event", ex);
        }

        if (!checkRateLimit(exchange, event, requestState)) {
            return;
        }

        AdmissionResult result = admission.admit(event);
        switch (result) {
            case ACCEPTED -> {
                requestState.admitted = true;
                metrics.eventAdmitted();
                HttpResponses.sendJson(
                        exchange,
                        mapper,
                        STATUS_ACCEPTED,
                        new AdmissionResponse(event.eventId(), "QUEUED"),
                        HttpResponses.JSON_CONTENT_TYPE);
            }
            case QUEUE_FULL -> {
                recordRejection(requestState, RejectionReason.QUEUE_FULL);
                exchange.getResponseHeaders().set("Retry-After", "1");
                sendProblem(exchange, STATUS_SERVICE_UNAVAILABLE,
                        "urn:problem:ingestion:queue-full",
                        "Service Unavailable",
                        "Ingestion queue is full; retry later.",
                        null);
            }
            case STOPPING -> {
                recordRejection(requestState, RejectionReason.STOPPING);
                exchange.getResponseHeaders().set("Retry-After", "5");
                sendProblem(exchange, STATUS_SERVICE_UNAVAILABLE,
                        "urn:problem:ingestion:stopping",
                        "Service Unavailable",
                        "Ingestion service is shutting down and not accepting new events.",
                        null);
            }
            case DURABILITY_UNAVAILABLE -> {
                recordRejection(requestState, RejectionReason.DURABILITY_UNAVAILABLE);
                exchange.getResponseHeaders().set("Retry-After", "1");
                sendProblem(exchange, STATUS_SERVICE_UNAVAILABLE,
                        "urn:problem:ingestion:durability-unavailable",
                        "Service Unavailable",
                        "Event durability could not be confirmed; retry with the same event id.",
                        null);
            }
        }
    }

    /**
     * The event {@code source} is the current tenant-like key because the Day 2
     * contract has no authenticated tenant field. The limiter runs only after
     * schema validation and before queue admission, so malformed requests do
     * not consume quota. A limiter error is never treated as approval unless
     * the limiter itself has explicitly applied a configured fail-open policy.
     */
    private boolean checkRateLimit(
            HttpExchange exchange, EventPayload event, EventRequestState requestState)
            throws IOException {
        RateLimitDecision decision;
        try {
            decision = rateLimiter.check(event.source(), event.eventId());
        } catch (RuntimeException ex) {
            LOG.warn("rate limiter check failed tenant={} eventId={} error={}",
                    event.source(), event.eventId(), ex.toString());
            decision = RateLimitDecision.unavailable();
        }

        switch (decision.outcome()) {
            case ALLOWED -> {
                if (decision.degraded()) {
                    metrics.rateLimiterDegraded();
                    LOG.warn("admission allowed by degraded rate limiter tenant={} eventId={}",
                            event.source(), event.eventId());
                }
                return true;
            }
            case DENIED -> {
                recordRejection(requestState, RejectionReason.RATE_LIMITED);
                exchange.getResponseHeaders().set(
                        "Retry-After", Long.toString(decision.retryAfterSeconds()));
                LOG.info("admission rejected: reason=rate_limited tenant={} eventId={} "
                                + "count={} retryAfterSeconds={}",
                        event.source(), event.eventId(), decision.currentCount(),
                        decision.retryAfterSeconds());
                sendProblem(exchange, STATUS_TOO_MANY_REQUESTS,
                        "urn:problem:ingestion:rate-limited",
                        "Too Many Requests",
                        "Rate limit exceeded for this source; retry after "
                                + decision.retryAfterSeconds() + " second(s).",
                        null);
                return false;
            }
            case UNAVAILABLE -> {
                recordRejection(requestState, RejectionReason.LIMITER_UNAVAILABLE);
                exchange.getResponseHeaders().set("Retry-After", "1");
                LOG.warn("admission rejected: reason=limiter_unavailable tenant={} eventId={}",
                        event.source(), event.eventId());
                sendProblem(exchange, STATUS_SERVICE_UNAVAILABLE,
                        "urn:problem:ingestion:limiter-unavailable",
                        "Service Unavailable",
                        "Admission limiter is unavailable; the event was not queued.",
                        null);
                return false;
            }
        }
        return true;
    }

    private static void requireJsonContentType(HttpExchange exchange) {
        String raw = exchange.getRequestHeaders().getFirst("Content-Type");
        if (raw == null || raw.isBlank()) {
            throw new UnsupportedMediaTypeException("Content-Type must be application/json");
        }
        String mediaType = raw.split(";", 2)[0].trim();
        if (!"application/json".equalsIgnoreCase(mediaType)) {
            throw new UnsupportedMediaTypeException("Content-Type must be application/json");
        }
    }

    private static void rejectUnsupportedContentEncoding(HttpExchange exchange) {
        String encoding = exchange.getRequestHeaders().getFirst("Content-Encoding");
        if (encoding != null && !encoding.isBlank() && !"identity".equalsIgnoreCase(encoding.trim())) {
            throw new UnsupportedMediaTypeException(
                    "Content-Encoding is not supported; send identity-encoded JSON");
        }
    }

    private void methodNotAllowed(HttpExchange exchange, String allowed) throws IOException {
        exchange.getResponseHeaders().set("Allow", allowed);
        sendProblem(exchange, STATUS_METHOD_NOT_ALLOWED,
                "urn:problem:ingestion:method-not-allowed",
                "Method Not Allowed",
                "Only " + allowed + " is supported for this resource.",
                null);
    }

    private void sendProblem(
            HttpExchange exchange,
            int status,
            String type,
            String title,
            String detail,
            List<FieldErrorResponse> errors) throws IOException {
        HttpResponses.sendProblem(
                exchange,
                mapper,
                status,
                type,
                title,
                detail,
                exchange.getRequestURI().getPath(),
                errors);
    }
}
