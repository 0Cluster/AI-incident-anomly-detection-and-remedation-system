package com.platform.ingestion.persistence;

public enum IncidentUpdateResult {
    UPDATED,
    STALE_VERSION,
    NOT_FOUND
}
