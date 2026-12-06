package com.platform.ingestion.incident;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/** Application rules around the durable incident store. */
public final class IncidentService {
    private final IncidentStore store;

    public IncidentService(IncidentStore store) {
        this.store = store;
    }

    public static final class IncidentServiceException extends RuntimeException {
        private final int status;
        private final String code;

        public IncidentServiceException(int status, String code) {
            super(code);
            this.status = status;
            this.code = code;
        }

        public int status() {
            return status;
        }

        public String code() {
            return code;
        }
    }

    private static IllegalArgumentException bad(String code) {
        return new IllegalArgumentException(code);
    }

    private static String text(String value, String field, int max) {
        if (value == null || value.isBlank() || value.length() > max
                || value.chars().anyMatch(Character::isISOControl)) {
            throw bad(field + "_invalid");
        }
        return value.trim();
    }

    public IncidentView create(
            String tenantId,
            String incidentId,
            String serviceName,
            String title,
            String severity,
            String dedupeKey,
            String evidenceRef) {
        try {
            String tenant = text(tenantId, "tenant_id", 128);
            String id = text(incidentId, "incident_id", 128);
            String service = text(serviceName, "service_name", 128);
            String safeTitle = text(title, "title", 255);
            String sev = severity == null ? "SEV3" : text(severity, "severity", 16).toUpperCase(Locale.ROOT);
            if (!List.of("SEV1", "SEV2", "SEV3", "SEV4").contains(sev)) {
                throw bad("severity_invalid");
            }
            Instant now = Instant.now();
            return store.create(new IncidentView(
                    tenant,
                    id,
                    service,
                    IncidentStatus.OPEN,
                    safeTitle,
                    sev,
                    "system",
                    dedupeKey == null || dedupeKey.isBlank()
                            ? null : text(dedupeKey, "dedupe_key", 128),
                    evidenceRef == null || evidenceRef.isBlank()
                            ? null : text(evidenceRef, "evidence_ref", 256),
                    0,
                    now,
                    now,
                    null));
        } catch (IllegalArgumentException error) {
            throw new IncidentServiceException(400, error.getMessage());
        }
    }

    public IncidentView transition(
            String tenantId,
            String incidentId,
            String targetValue,
            String actor,
            String evidenceRef,
            long expectedVersion) {
        try {
            String tenant = text(tenantId, "tenant_id", 128);
            String id = text(incidentId, "incident_id", 128);
            IncidentStatus target;
            try {
                target = IncidentStatus.parse(targetValue);
            } catch (IllegalArgumentException error) {
                throw bad(error.getMessage());
            }
            String safeActor = text(actor, "actor", 128);
            String ref = evidenceRef == null || evidenceRef.isBlank()
                    ? null : text(evidenceRef, "evidence_ref", 256);
            if (expectedVersion < 0) {
                throw bad("expected_version_invalid");
            }
            IncidentView current = store.get(tenant, id)
                    .orElseThrow(() -> new IncidentServiceException(404, "incident_not_found"));
            if (!current.status().canTransitionTo(target)) {
                throw new IncidentServiceException(409, "invalid_transition");
            }
            if (target == IncidentStatus.RESOLVED && ref == null) {
                throw new IncidentServiceException(422, "resolution_evidence_required");
            }
            return store.transition(
                            tenant, id, target, safeActor, ref, expectedVersion, Instant.now())
                    .orElseThrow(() -> new IncidentServiceException(409, "version_conflict"));
        } catch (IllegalArgumentException error) {
            throw new IncidentServiceException(400, error.getMessage());
        }
    }

    public IncidentView get(String tenantId, String incidentId) {
        try {
            return store.get(text(tenantId, "tenant_id", 128), text(incidentId, "incident_id", 128))
                    .orElseThrow(() -> new IncidentServiceException(404, "incident_not_found"));
        } catch (IllegalArgumentException error) {
            throw new IncidentServiceException(400, error.getMessage());
        }
    }

    public List<IncidentView> list(
            String tenantId, String status, String limit, String offset) {
        try {
            String tenant = text(tenantId, "tenant_id", 128);
            IncidentStatus filter = status == null || status.isBlank()
                    ? null : IncidentStatus.parse(status);
            int size = parseNumber(limit, 50, 1, IncidentStore.MAX_PAGE_SIZE, "limit");
            int start = parseNumber(offset, 0, 0, 1_000_000, "offset");
            return store.list(tenant, filter, size, start);
        } catch (IllegalArgumentException error) {
            throw new IncidentServiceException(400, error.getMessage());
        }
    }

    public List<IncidentEvent> timeline(String tenantId, String incidentId) {
        try {
            String tenant = text(tenantId, "tenant_id", 128);
            String id = text(incidentId, "incident_id", 128);
            if (store.get(tenant, id).isEmpty()) {
                throw new IncidentServiceException(404, "incident_not_found");
            }
            return store.timeline(tenant, id, IncidentStore.MAX_TIMELINE);
        } catch (IllegalArgumentException error) {
            throw new IncidentServiceException(400, error.getMessage());
        }
    }

    private static int parseNumber(String raw, int fallback, int min, int max, String field) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            int value = Integer.parseInt(raw.trim());
            if (value < min || value > max) {
                throw bad(field + "_out_of_range");
            }
            return value;
        } catch (NumberFormatException error) {
            throw bad(field + "_invalid");
        }
    }
}
