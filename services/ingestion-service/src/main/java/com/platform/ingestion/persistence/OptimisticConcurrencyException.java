package com.platform.ingestion.persistence;

/**
 * The incident exists and the writer's epoch is current, but the supplied
 * revision is no longer the stored version. Zero affected rows is never
 * reported as success.
 */
public final class OptimisticConcurrencyException extends RuntimeException {

    private final String incidentId;
    private final long expectedVersion;
    private final long currentVersion;

    public OptimisticConcurrencyException(
            String incidentId, long expectedVersion, long currentVersion) {
        super("Optimistic concurrency conflict for incident " + incidentId
                + ": expectedVersion=" + expectedVersion + ", currentVersion=" + currentVersion);
        this.incidentId = incidentId;
        this.expectedVersion = expectedVersion;
        this.currentVersion = currentVersion;
    }

    public String incidentId() {
        return incidentId;
    }

    public long expectedVersion() {
        return expectedVersion;
    }

    public long currentVersion() {
        return currentVersion;
    }
}
