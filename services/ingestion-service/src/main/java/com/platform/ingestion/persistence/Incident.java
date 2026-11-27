package com.platform.ingestion.persistence;

import java.time.Instant;
import java.util.Objects;

/**
 * Minimal incident row. It is intentionally not exposed through a public HTTP
 * route yet; the durable fencing and optimistic transition are internal
 * foundations for the future incident workflow.
 *
 * <p>{@code epoch} is the ownership fencing token supplied by the current
 * writer. {@code version} is the independent revision token for optimistic
 * concurrency. A version increment is never treated as proof of ownership.</p>
 */
public record Incident(
        String incidentId,
        String serviceName,
        String status,
        String title,
        long version,
        long epoch,
        Instant createdAt,
        Instant updatedAt) {

    public Incident {
        Objects.requireNonNull(incidentId, "incidentId must not be null");
        Objects.requireNonNull(serviceName, "serviceName must not be null");
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(title, "title must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
        if (title.length() > 255) {
            throw new IllegalArgumentException("title must be at most 255 characters");
        }
        if (version < 0) {
            throw new IllegalArgumentException("version must be >= 0");
        }
        if (epoch < 0) {
            throw new IllegalArgumentException("epoch must be >= 0");
        }
    }
}
