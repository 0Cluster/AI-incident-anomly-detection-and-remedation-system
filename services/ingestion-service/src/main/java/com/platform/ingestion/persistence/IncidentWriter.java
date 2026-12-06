package com.platform.ingestion.persistence;

import java.util.Objects;

/**
 * The incident write boundary. Implementations must enforce both the fencing
 * epoch and the optimistic version on every protected update.
 *
 * <p>{@link #registerEpoch(String, long)} rotates the stored fencing epoch
 * forward. {@link #updateProtected(String, long, long, String, String)} applies
 * a status/title transition only when both the supplied epoch and version still
 * match the row. Expected rejections use the domain exceptions in this package;
 * infrastructure failures use {@link IncidentPersistenceException} so the
 * circuit breaker can classify them precisely.</p>
 */
public interface IncidentWriter {

    Incident create(String incidentId, String serviceName, String status, String title);

    /**
     * Idempotent create for replaying consumers: returns the existing row
     * instead of failing on a duplicate incident id.
     */
    Incident createIfAbsent(String incidentId, String serviceName, String status, String title);

    /**
     * Registers a newer ownership epoch. Returns {@link EpochRegistrationResult#IDEMPOTENT}
     * when the same epoch is registered again. Throws
     * {@link StaleEpochException} for a lower epoch and
     * {@link IncidentNotFoundException} when the row is absent.
     */
    EpochRegistrationResult registerEpoch(String incidentId, long newEpoch);

    /**
     * Applies a fenced, optimistic transition. Successful writes also append an
     * audit row in the same transaction. Any rejection rolls the transaction
     * back and a zero-row update is never reported as success.
     */
    Incident updateProtected(
            String incidentId,
            long fencingEpoch,
            long expectedVersion,
            String newStatus,
            String newTitle);

    /**
     * Resolves the fencing epoch through the trusted provider and then applies
     * the protected transition. The provider must never be backed by
     * client-controlled request data.
     */
    default Incident updateProtected(
            String incidentId,
            TrustedIncidentEpochProvider epochProvider,
            long expectedVersion,
            String newStatus,
            String newTitle) {
        Objects.requireNonNull(epochProvider, "epochProvider must not be null");
        return updateProtected(
                incidentId,
                epochProvider.currentEpoch(incidentId),
                expectedVersion,
                newStatus,
                newTitle);
    }
}
