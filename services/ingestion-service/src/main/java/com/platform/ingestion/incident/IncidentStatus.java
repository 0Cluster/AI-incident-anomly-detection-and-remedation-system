package com.platform.ingestion.incident;

import java.util.Map;
import java.util.Set;

/** Typed incident lifecycle with explicit, validated transitions. */
public enum IncidentStatus {
    OPEN,
    ACKNOWLEDGED,
    INVESTIGATING,
    MITIGATING,
    ESCALATED,
    RESOLVED,
    REOPENED;

    private static final Map<IncidentStatus, Set<IncidentStatus>> ALLOWED = Map.of(
            OPEN, Set.of(ACKNOWLEDGED, INVESTIGATING, ESCALATED, RESOLVED),
            ACKNOWLEDGED, Set.of(INVESTIGATING, ESCALATED, RESOLVED),
            INVESTIGATING, Set.of(MITIGATING, ESCALATED, RESOLVED),
            MITIGATING, Set.of(RESOLVED, ESCALATED),
            ESCALATED, Set.of(INVESTIGATING, MITIGATING, RESOLVED),
            RESOLVED, Set.of(REOPENED),
            REOPENED, Set.of(ACKNOWLEDGED, INVESTIGATING, ESCALATED, RESOLVED));

    public boolean canTransitionTo(IncidentStatus target) {
        return ALLOWED.getOrDefault(this, Set.of()).contains(target);
    }

    public boolean isTerminal() {
        return this == RESOLVED;
    }

    public static IncidentStatus parse(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("status_required");
        }
        try {
            return valueOf(value.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new IllegalArgumentException("status_invalid");
        }
    }
}
