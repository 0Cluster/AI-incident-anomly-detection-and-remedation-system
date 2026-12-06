package com.platform.ingestion.persistence;

import java.util.Objects;

/**
 * Applies the incident write circuit breaker to every mutating operation.
 * Reads remain direct repository calls because they are not the protected
 * database write path.
 */
public final class ResilientIncidentWriter implements IncidentWriter {

    private final IncidentWriter delegate;
    private final IncidentCircuitBreaker circuitBreaker;

    public ResilientIncidentWriter(
            IncidentWriter delegate, IncidentCircuitBreaker circuitBreaker) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.circuitBreaker = Objects.requireNonNull(
                circuitBreaker, "circuitBreaker must not be null");
    }

    @Override
    public Incident create(String incidentId, String serviceName, String status, String title) {
        return circuitBreaker.execute(
                () -> delegate.create(incidentId, serviceName, status, title));
    }

    @Override
    public Incident createIfAbsent(
            String incidentId, String serviceName, String status, String title) {
        return circuitBreaker.execute(
                () -> delegate.createIfAbsent(incidentId, serviceName, status, title));
    }

    @Override
    public EpochRegistrationResult registerEpoch(String incidentId, long newEpoch) {
        return circuitBreaker.execute(
                () -> delegate.registerEpoch(incidentId, newEpoch));
    }

    @Override
    public Incident updateProtected(
            String incidentId,
            long fencingEpoch,
            long expectedVersion,
            String newStatus,
            String newTitle) {
        return circuitBreaker.execute(() -> delegate.updateProtected(
                incidentId, fencingEpoch, expectedVersion, newStatus, newTitle));
    }
}
