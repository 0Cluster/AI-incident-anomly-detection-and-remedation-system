package com.platform.ingestion.incident;

import java.util.List;
import java.util.Optional;

/** Tenant-scoped durable boundary for incident lifecycle and timeline. */
public interface IncidentStore {
    int MAX_PAGE_SIZE = 100;
    int MAX_TIMELINE = 200;

    /** Create once per tenant/dedupe key; returns the existing row on replay. */
    IncidentView create(IncidentView incident);

    Optional<IncidentView> get(String tenantId, String incidentId);

    List<IncidentView> list(String tenantId, IncidentStatus status, int limit, int offset);

    /**
     * Apply a validated transition with optimistic concurrency. Returns empty
     * when the incident is absent or the version does not match.
     */
    Optional<IncidentView> transition(
            String tenantId,
            String incidentId,
            IncidentStatus target,
            String actor,
            String evidenceRef,
            long expectedVersion,
            java.time.Instant at);

    List<IncidentEvent> timeline(String tenantId, String incidentId, int limit);
}
