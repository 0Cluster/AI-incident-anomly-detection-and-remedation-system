package com.platform.ingestion.ratelimit;

/**
 * Admission limiter for the existing {@code POST /events} path. The key is a
 * tenant-like identity; this service currently uses the validated event
 * {@code source} because the Day 2 event contract has no authenticated tenant
 * field.
 */
@FunctionalInterface
public interface RateLimiter {

    RateLimitDecision check(String tenantKey, String requestId);
}
