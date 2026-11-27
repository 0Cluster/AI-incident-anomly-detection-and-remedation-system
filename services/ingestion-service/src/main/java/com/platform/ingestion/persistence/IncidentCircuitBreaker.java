package com.platform.ingestion.persistence;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;

import java.sql.SQLException;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * One CircuitBreaker instance for the incident database write path.
 *
 * <p>Only infrastructure failures count: {@link IncidentPersistenceException}
 * and raw {@link SQLException}. Expected domain outcomes (stale epoch,
 * optimistic conflict, not found, invalid input) are ignored and do not move
 * the breaker. Slow successful calls are still measured by Resilience4j and can
 * open the breaker through the slow-call rate.</p>
 */
public final class IncidentCircuitBreaker {

    public static final String NAME = "incident-db-write";

    private final CircuitBreaker circuitBreaker;

    public IncidentCircuitBreaker(IncidentResilienceConfig config) {
        this.circuitBreaker = CircuitBreaker.of(NAME, toResilience4jConfig(
                Objects.requireNonNull(config, "config must not be null")));
    }

    /**
     * Runs the operation only when the breaker permits it. If the breaker is
     * OPEN, the operation is not invoked and the caller receives
     * {@link IncidentCircuitOpenException}.
     */
    public <T> T execute(Supplier<T> operation) {
        Objects.requireNonNull(operation, "operation must not be null");
        try {
            return circuitBreaker.decorateSupplier(operation).get();
        } catch (CallNotPermittedException ex) {
            throw new IncidentCircuitOpenException(
                    circuitBreaker.getName(), circuitBreaker.getState().name(), ex);
        }
    }

    public IncidentCircuitBreakerSnapshot snapshot() {
        CircuitBreaker.Metrics metrics = circuitBreaker.getMetrics();
        return new IncidentCircuitBreakerSnapshot(
                circuitBreaker.getName(),
                circuitBreaker.getState().name(),
                metrics.getFailureRate(),
                metrics.getSlowCallRate(),
                metrics.getNumberOfBufferedCalls(),
                metrics.getNumberOfSuccessfulCalls(),
                metrics.getNumberOfFailedCalls(),
                metrics.getNumberOfSlowCalls(),
                metrics.getNumberOfNotPermittedCalls());
    }

    private static CircuitBreakerConfig toResilience4jConfig(
            IncidentResilienceConfig config) {
        return CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(config.slidingWindowSize())
                .minimumNumberOfCalls(config.minimumNumberOfCalls())
                .failureRateThreshold(config.failureRateThreshold())
                .slowCallDurationThreshold(config.slowCallDurationThreshold())
                .slowCallRateThreshold(config.slowCallRateThreshold())
                .waitDurationInOpenState(config.waitDurationInOpenState())
                .permittedNumberOfCallsInHalfOpenState(
                        config.permittedNumberOfCallsInHalfOpenState())
                .recordException(throwable ->
                        throwable instanceof IncidentPersistenceException
                                || throwable instanceof SQLException)
                .ignoreExceptions(
                        StaleEpochException.class,
                        OptimisticConcurrencyException.class,
                        IncidentNotFoundException.class,
                        IllegalArgumentException.class,
                        IncidentCircuitOpenException.class)
                .ignoreExceptionsPrecedenceEnabled(true)
                .build();
    }
}
