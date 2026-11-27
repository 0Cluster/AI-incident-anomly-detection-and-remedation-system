package com.platform.ingestion.persistence;

/**
 * The requested incident row does not exist. This is an expected business
 * result, not a database availability failure.
 */
public final class IncidentNotFoundException extends RuntimeException {

    private final String incidentId;

    public IncidentNotFoundException(String incidentId) {
        super("Incident not found: " + incidentId);
        this.incidentId = incidentId;
    }

    public String incidentId() {
        return incidentId;
    }
}
