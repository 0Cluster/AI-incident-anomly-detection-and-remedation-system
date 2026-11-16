package com.platform.ingestion.api;

/**
 * 202 response. QUEUED is deliberately narrow: the event is in an in-memory
 * bounded queue, not persisted and not processed.
 */
public record AdmissionResponse(String eventId, String status) {
}
