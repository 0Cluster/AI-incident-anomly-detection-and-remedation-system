package com.platform.ingestion.metrics;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Narrow, process-local metrics for the HTTP ingestion boundary.
 *
 * <p>Definitions:</p>
 * <ul>
 *   <li><b>requestsReceived</b>: every request to {@code /events} that enters
 *       the handler, including wrong-method, malformed, invalid, oversized,
 *       queue-full, and stopping requests. Health and unknown paths are
 *       excluded.</li>
 *   <li><b>requestsAdmitted</b>: the subset whose event was accepted by the
 *       bounded queue. This is incremented only after {@code offer} succeeds.</li>
 *   <li><b>requestsRejected</b>: the subset that did not reach queue
 *       admission, broken down by exactly one {@link RejectionReason}. An
 *       event admitted but whose response write later fails is not counted as
 *       rejected.</li>
 *   <li><b>bytesRead</b>: request-body bytes actually read from event HTTP
 *       requests. A declared oversized body rejected before reading contributes
 *       zero. Header bytes are not included.</li>
 *   <li><b>inFlightRequests</b>: event handlers currently executing. This is an
 *       {@link AtomicInteger} gauge, not a LongAdder.</li>
 *   <li><b>rateLimiterDegraded</b>: requests admitted only because the
 *       configured fail-open policy overrode a Redis outage. It is zero under
 *       the default fail-closed policy.</li>
 *   <li><b>requestLatency</b>: one observation per completed event handler,
 *       measured from handler entry through exchange close. Units are
 *       microseconds; bucket estimates are documented by
 *       {@link LatencyHistogram}.</li>
 * </ul>
 *
 * <p>LongAdder counters are cheap statistical counters, not authoritative
 * balances. Concurrent {@link #snapshot()} sums are not an atomic snapshot.
 * In particular, reason counts, rejected totals, and latency buckets can be
 * temporarily inconsistent while requests are in flight.</p>
 */
public final class MetricsCollector {

    public enum RejectionReason {
        MALFORMED_REQUEST("malformed_request"),
        FIELD_VALIDATION("field_validation"),
        PAYLOAD_TOO_LARGE("payload_too_large"),
        UNSUPPORTED_MEDIA_TYPE("unsupported_media_type"),
        METHOD_NOT_ALLOWED("method_not_allowed"),
        RATE_LIMITED("rate_limited"),
        LIMITER_UNAVAILABLE("limiter_unavailable"),
        QUEUE_FULL("queue_full"),
        STOPPING("stopping"),
        DURABILITY_UNAVAILABLE("durability_unavailable"),
        IO_ERROR("io_error"),
        INTERNAL_ERROR("internal_error");

        private final String wireName;

        RejectionReason(String wireName) {
            this.wireName = wireName;
        }

        public String wireName() {
            return wireName;
        }
    }

    private final LongAdder requestsReceived = new LongAdder();
    private final LongAdder requestsAdmitted = new LongAdder();
    private final LongAdder requestsRejected = new LongAdder();
    private final LongAdder bytesRead = new LongAdder();
    private final LongAdder rateLimiterDegraded = new LongAdder();
    private final AtomicInteger inFlightRequests = new AtomicInteger();
    private final LongAdder[] rejectionsByReason = new LongAdder[RejectionReason.values().length];
    private final LatencyHistogram requestLatency = new LatencyHistogram();

    public MetricsCollector() {
        for (int i = 0; i < rejectionsByReason.length; i++) {
            rejectionsByReason[i] = new LongAdder();
        }
    }

    /**
     * Must be called once when an {@code /events} handler starts. The matching
     * {@link #requestCompleted(long)} belongs in a {@code finally} block.
     */
    public void requestStarted() {
        requestsReceived.increment();
        inFlightRequests.incrementAndGet();
    }

    /**
     * Must be called exactly once for every {@link #requestStarted()}, including
     * error and early-return paths. Records the single latency observation and
     * releases the in-flight gauge even if histogram recording fails.
     */
    public void requestCompleted(long elapsedNanos) {
        try {
            requestLatency.recordNanos(elapsedNanos);
        } finally {
            inFlightRequests.decrementAndGet();
        }
    }

    /**
     * Called only after the bounded queue accepts the event.
     */
    public void eventAdmitted() {
        requestsAdmitted.increment();
    }

    /**
     * Called when a configured fail-open limiter allowed an event despite a
     * Redis/dependency failure. Default fail-closed deployments never call it.
     */
    public void rateLimiterDegraded() {
        rateLimiterDegraded.increment();
    }

    /**
     * Called when an event request completes without queue admission. Each
     * request must increment exactly one reason.
     */
    public void eventRejected(RejectionReason reason) {
        Objects.requireNonNull(reason, "reason must not be null");
        requestsRejected.increment();
        rejectionsByReason[reason.ordinal()].increment();
    }

    /**
     * Adds bytes actually read from a request body.
     */
    public void addBytesRead(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("bytes must be >= 0");
        }
        bytesRead.add(bytes);
    }

    public MetricsSnapshot snapshot() {
        Map<String, Long> reasons = new LinkedHashMap<>();
        for (RejectionReason reason : RejectionReason.values()) {
            reasons.put(reason.wireName(), rejectionsByReason[reason.ordinal()].sum());
        }
        return new MetricsSnapshot(
                requestsReceived.sum(),
                requestsAdmitted.sum(),
                requestsRejected.sum(),
                bytesRead.sum(),
                inFlightRequests.get(),
                rateLimiterDegraded.sum(),
                reasons,
                requestLatency.snapshot());
    }
}
