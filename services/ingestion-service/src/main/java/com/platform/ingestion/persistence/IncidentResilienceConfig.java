package com.platform.ingestion.persistence;

import java.time.Duration;
import java.util.Objects;

/**
 * Testable Resilience4j settings for the incident database write boundary.
 *
 * <p>The production values are fixed by the Day 4 contract. Tests may build a
 * short-duration instance instead of waiting the production five seconds.</p>
 */
public record IncidentResilienceConfig(
        float failureRateThreshold,
        Duration slowCallDurationThreshold,
        float slowCallRateThreshold,
        int slidingWindowSize,
        int minimumNumberOfCalls,
        Duration waitDurationInOpenState,
        int permittedNumberOfCallsInHalfOpenState) {

    public static final float PRODUCTION_FAILURE_RATE_THRESHOLD = 50f;
    public static final Duration PRODUCTION_SLOW_CALL_DURATION =
            Duration.ofMillis(200);
    public static final float PRODUCTION_SLOW_CALL_RATE_THRESHOLD = 50f;
    public static final int PRODUCTION_SLIDING_WINDOW_SIZE = 10;
    public static final int PRODUCTION_MINIMUM_NUMBER_OF_CALLS = 5;
    public static final Duration PRODUCTION_WAIT_DURATION_IN_OPEN_STATE =
            Duration.ofSeconds(5);
    public static final int PRODUCTION_PERMITTED_CALLS_IN_HALF_OPEN = 3;

    public IncidentResilienceConfig {
        Objects.requireNonNull(slowCallDurationThreshold,
                "slowCallDurationThreshold must not be null");
        Objects.requireNonNull(waitDurationInOpenState,
                "waitDurationInOpenState must not be null");
        if (failureRateThreshold <= 0 || failureRateThreshold > 100) {
            throw new IllegalArgumentException("failureRateThreshold must be in (0, 100]");
        }
        if (slowCallDurationThreshold.isZero() || slowCallDurationThreshold.isNegative()) {
            throw new IllegalArgumentException("slowCallDurationThreshold must be > 0");
        }
        if (slowCallRateThreshold <= 0 || slowCallRateThreshold > 100) {
            throw new IllegalArgumentException("slowCallRateThreshold must be in (0, 100]");
        }
        if (slidingWindowSize <= 0) {
            throw new IllegalArgumentException("slidingWindowSize must be > 0");
        }
        if (minimumNumberOfCalls <= 0 || minimumNumberOfCalls > slidingWindowSize) {
            throw new IllegalArgumentException(
                    "minimumNumberOfCalls must be > 0 and <= slidingWindowSize");
        }
        if (waitDurationInOpenState.isZero() || waitDurationInOpenState.isNegative()) {
            throw new IllegalArgumentException("waitDurationInOpenState must be > 0");
        }
        if (permittedNumberOfCallsInHalfOpenState <= 0) {
            throw new IllegalArgumentException(
                    "permittedNumberOfCallsInHalfOpenState must be > 0");
        }
    }

    public static IncidentResilienceConfig production() {
        return new IncidentResilienceConfig(
                PRODUCTION_FAILURE_RATE_THRESHOLD,
                PRODUCTION_SLOW_CALL_DURATION,
                PRODUCTION_SLOW_CALL_RATE_THRESHOLD,
                PRODUCTION_SLIDING_WINDOW_SIZE,
                PRODUCTION_MINIMUM_NUMBER_OF_CALLS,
                PRODUCTION_WAIT_DURATION_IN_OPEN_STATE,
                PRODUCTION_PERMITTED_CALLS_IN_HALF_OPEN);
    }
}
