package com.platform.ingestion.consumer;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.persistence.EventInsertOutcome;
import com.platform.ingestion.persistence.EventStore;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class RecordingEventStore implements EventStore {

    private final Map<String, EventPayload> rows = new LinkedHashMap<>();
    private final List<String> insertOrder = new ArrayList<>();
    private final Deque<SQLException> failures = new ArrayDeque<>();

    void failNext(SQLException failure) {
        failures.add(failure);
    }

    int inserts() {
        return rows.size();
    }

    int duplicateCount() {
        return duplicateCount;
    }

    private int duplicateCount;

    List<String> insertOrder() {
        return List.copyOf(insertOrder);
    }

    @Override
    public EventInsertOutcome insert(EventPayload event) throws SQLException {
        SQLException failure = failures.poll();
        if (failure != null) {
            throw failure;
        }
        insertOrder.add(event.eventId());
        if (rows.containsKey(event.eventId())) {
            duplicateCount++;
            return EventInsertOutcome.DUPLICATE;
        }
        rows.put(event.eventId(), event);
        return EventInsertOutcome.INSERTED;
    }
}
