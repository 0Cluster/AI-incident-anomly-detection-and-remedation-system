package com.platform.ingestion.persistence;

/**
 * Infrastructure failure while reading from or writing to MySQL. This type is
 * deliberately narrow: domain rejections use their own exception types so the
 * circuit breaker can ignore expected business outcomes.
 */
public final class IncidentPersistenceException extends RuntimeException {

    private final String operation;

    public IncidentPersistenceException(String operation, Throwable cause) {
        super("Incident persistence failed during " + operation + ": " + cause.getMessage(), cause);
        this.operation = operation;
    }

    public String operation() {
        return operation;
    }
}
