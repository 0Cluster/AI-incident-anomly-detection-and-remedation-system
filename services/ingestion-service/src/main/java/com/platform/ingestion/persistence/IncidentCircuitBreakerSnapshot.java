package com.platform.ingestion.persistence;

/**
 * Point-in-time Resilience4j state for the incident write circuit breaker.
 * Exposed through {@code /healthz}; it is process-local and resets on restart.
 */
public record IncidentCircuitBreakerSnapshot(
        String name,
        String state,
        float failureRate,
        float slowCallRate,
        int bufferedCalls,
        int successfulCalls,
        int failedCalls,
        int slowCalls,
        long notPermittedCalls) {
}
