package com.platform.ingestion.incident;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Bounded in-memory store for offline tests and fixture-backed operation. */
public final class InMemoryIncidentStore implements IncidentStore {
    private static final int MAX_INCIDENTS = 10_000;

    private final Map<String, IncidentView> incidents = new LinkedHashMap<>();
    private final Map<String, List<IncidentEvent>> timelines = new LinkedHashMap<>();
    private final Map<String, String> byDedupe = new LinkedHashMap<>();
    private long sequence;

    private static String key(String tenantId, String incidentId) {
        return tenantId + "\u001f" + incidentId;
    }

    @Override
    public synchronized IncidentView create(IncidentView incident) {
        if (incident.dedupeKey() != null) {
            String dedupe = incident.tenantId() + "\u001f" + incident.dedupeKey();
            String existing = byDedupe.get(dedupe);
            if (existing != null) {
                return incidents.get(existing);
            }
        }
        String key = key(incident.tenantId(), incident.incidentId());
        IncidentView existing = incidents.putIfAbsent(key, incident);
        if (existing != null) {
            return existing;
        }
        while (incidents.size() > MAX_INCIDENTS) {
            String oldest = incidents.keySet().iterator().next();
            incidents.remove(oldest);
            timelines.remove(oldest);
            byDedupe.values().remove(oldest);
        }
        if (incident.dedupeKey() != null) {
            byDedupe.put(
                    incident.tenantId() + "\u001f" + incident.dedupeKey(), key);
        }
        timelines.computeIfAbsent(key, ignored -> new ArrayList<>())
                .add(new IncidentEvent(
                        sequence++, incident.tenantId(), incident.incidentId(),
                        "created", "system", null, incident.status(), incident.version(),
                        incident.evidenceRef(), incident.createdAt()));
        return incident;
    }

    @Override
    public synchronized Optional<IncidentView> get(String tenantId, String incidentId) {
        return Optional.ofNullable(incidents.get(key(tenantId, incidentId)));
    }

    @Override
    public synchronized List<IncidentView> list(
            String tenantId, IncidentStatus status, int limit, int offset) {
        int bounded = Math.max(1, Math.min(limit, MAX_PAGE_SIZE));
        int start = Math.max(0, Math.min(offset, MAX_INCIDENTS));
        List<IncidentView> result = new ArrayList<>();
        for (IncidentView incident : incidents.values()) {
            if (!incident.tenantId().equals(tenantId)) {
                continue;
            }
            if (status != null && incident.status() != status) {
                continue;
            }
            result.add(incident);
        }
        if (start >= result.size()) {
            return List.of();
        }
        return List.copyOf(result.subList(start, Math.min(result.size(), start + bounded)));
    }

    @Override
    public synchronized Optional<IncidentView> transition(
            String tenantId,
            String incidentId,
            IncidentStatus target,
            String actor,
            String evidenceRef,
            long expectedVersion,
            Instant at) {
        String storageKey = key(tenantId, incidentId);
        IncidentView current = incidents.get(storageKey);
        if (current == null || current.version() != expectedVersion) {
            return Optional.empty();
        }
        IncidentView updated = new IncidentView(
                current.tenantId(),
                current.incidentId(),
                current.serviceName(),
                target,
                current.title(),
                current.severity(),
                actor,
                current.dedupeKey(),
                evidenceRef == null ? current.evidenceRef() : evidenceRef,
                current.version() + 1,
                current.createdAt(),
                at,
                target == IncidentStatus.RESOLVED ? at : current.resolvedAt());
        incidents.put(storageKey, updated);
        List<IncidentEvent> events =
                timelines.computeIfAbsent(storageKey, ignored -> new ArrayList<>());
        events.add(new IncidentEvent(
                sequence++, tenantId, incidentId, "transition", actor,
                current.status(), target, updated.version(), evidenceRef, at));
        while (events.size() > MAX_TIMELINE) {
            events.removeFirst();
        }
        return Optional.of(updated);
    }

    @Override
    public synchronized List<IncidentEvent> timeline(
            String tenantId, String incidentId, int limit) {
        List<IncidentEvent> events = timelines.get(key(tenantId, incidentId));
        if (events == null) {
            return List.of();
        }
        int bounded = Math.max(1, Math.min(limit, MAX_TIMELINE));
        List<IncidentEvent> copy = new ArrayList<>(events);
        java.util.Collections.reverse(copy);
        return List.copyOf(copy.subList(0, Math.min(bounded, copy.size())));
    }
}
