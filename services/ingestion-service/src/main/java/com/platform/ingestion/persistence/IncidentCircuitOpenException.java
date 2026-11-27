package com.platform.ingestion.persistence;

/**
 * The incident-write circuit breaker is OPEN, so no database call was made.
 * Callers must treat this as dependency unavailability, not as a successful or
 * rejected incident transition.
 */
public final class IncidentCircuitOpenException extends RuntimeException {

    private final String circuitBreakerName;
    private final String state;

    public IncidentCircuitOpenException(
            String circuitBreakerName, String state, Throwable cause) {
        super("Incident write circuit breaker " + circuitBreakerName + " is " + state
                + "; the database operation was not attempted", cause);
        this.circuitBreakerName = circuitBreakerName;
        this.state = state;
    }

    public String circuitBreakerName() {
        return circuitBreakerName;
    }

    public String state() {
        return state;
    }
}
