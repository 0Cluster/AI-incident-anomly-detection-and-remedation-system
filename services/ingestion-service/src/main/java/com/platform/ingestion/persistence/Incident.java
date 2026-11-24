package com.platform.ingestion.persistence;

import java.time.Instant;
import java.util.Objects;

/**
 * Minimal incident row. It is intentionally not exposed through a public HTTP
 * route yet; Day 3 provides the durable model, optimistic transition and tests
 * that the future correlation/investigation path will use.
 */
public record Incident(
        String incidentId,
        String serviceName,
        String status,
        long version,
        Instant createdAt,
        Instant updatedAt) {

    public Incident {
        Objects.requireNonNull(incidentId, "incidentId must not be null");
        Objects.requireNonNull(serviceName, "serviceName must not be null");
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
        if (version < 0) {
            throw new IllegalArgumentException("version must be >= 0");
        }
    }
}
