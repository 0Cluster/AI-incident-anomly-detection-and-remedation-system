package com.platform.ingestion.incident;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

/** One bounded timeline entry. */
public record IncidentEvent(
        long sequence,
        @JsonProperty("tenant_id") String tenantId,
        @JsonProperty("incident_id") String incidentId,
        @JsonProperty("event_type") String eventType,
        String actor,
        @JsonProperty("from_status") IncidentStatus fromStatus,
        @JsonProperty("to_status") IncidentStatus toStatus,
        long version,
        @JsonProperty("evidence_ref") String evidenceRef,
        @JsonProperty("recorded_at") Instant recordedAt) {}
