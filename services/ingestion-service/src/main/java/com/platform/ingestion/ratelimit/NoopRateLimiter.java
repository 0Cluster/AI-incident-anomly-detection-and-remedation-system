package com.platform.ingestion.ratelimit;

/**
 * Explicitly disabled limiter. It is used only when
 * {@code INGESTION_RATE_LIMIT_ENABLED=false}; an enabled limiter never falls
 * back to this behaviour when Redis is unavailable.
 */
public final class NoopRateLimiter implements RateLimiter {

    public static final NoopRateLimiter INSTANCE = new NoopRateLimiter();

    private NoopRateLimiter() {
    }

    @Override
    public RateLimitDecision check(String tenantKey, String requestId) {
        return RateLimitDecision.allowed(0, false);
    }
}
