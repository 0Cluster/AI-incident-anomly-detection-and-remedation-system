package com.platform.ingestion.ratelimit;

/**
 * Result of one atomic limiter decision. All three outcomes are explicit:
 * callers must never treat {@link Outcome#UNAVAILABLE} as approval unless the
 * configured fail-open policy has deliberately converted it to a degraded
 * {@link Outcome#ALLOWED} decision.
 */
public record RateLimitDecision(
        Outcome outcome,
        long currentCount,
        long retryAfterSeconds,
        boolean duplicate,
        boolean degraded) {

    public enum Outcome {
        ALLOWED,
        DENIED,
        UNAVAILABLE
    }

    public static RateLimitDecision allowed(long currentCount, boolean duplicate) {
        return new RateLimitDecision(Outcome.ALLOWED, currentCount, 0, duplicate, false);
    }

    public static RateLimitDecision degradedAllow() {
        return new RateLimitDecision(Outcome.ALLOWED, -1, 0, false, true);
    }

    public static RateLimitDecision denied(long currentCount, long retryAfterSeconds) {
        return new RateLimitDecision(
                Outcome.DENIED, currentCount, Math.max(1, retryAfterSeconds), false, false);
    }

    public static RateLimitDecision unavailable() {
        return new RateLimitDecision(Outcome.UNAVAILABLE, -1, 1, false, false);
    }
}
