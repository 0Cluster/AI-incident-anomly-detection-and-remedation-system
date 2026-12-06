package com.platform.ingestion.incident;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

/** Bounded, tenant-scoped incident projection. No raw evidence is included. */
public record IncidentView(
        @JsonProperty("tenant_id") String tenantId,
        @JsonProperty("incident_id") String incidentId,
        @JsonProperty("service_name") String serviceName,
        IncidentStatus status,
        String title,
        String severity,
        @JsonProperty("owner_id") String ownerId,
        @JsonProperty("dedupe_key") String dedupeKey,
        @JsonProperty("evidence_ref") String evidenceRef,
        long version,
        @JsonProperty("created_at") Instant createdAt,
        @JsonProperty("updated_at") Instant updatedAt,
        @JsonProperty("resolved_at") Instant resolvedAt) {
    public IncidentView {
        if (tenantId == null || tenantId.isBlank() || tenantId.length() > 128
                || incidentId == null || incidentId.isBlank() || incidentId.length() > 128
                || serviceName == null || serviceName.isBlank() || serviceName.length() > 128
                || title == null || title.length() > 255) {
            throw new IllegalArgumentException("incident_field_invalid");
        }
        if (dedupeKey != null && dedupeKey.length() > 128) {
            throw new IllegalArgumentException("dedupe_key_too_long");
        }
        if (evidenceRef != null && evidenceRef.length() > 256) {
            throw new IllegalArgumentException("evidence_ref_too_long");
        }
        if (version < 0) {
            throw new IllegalArgumentException("version_invalid");
        }
    }
}
