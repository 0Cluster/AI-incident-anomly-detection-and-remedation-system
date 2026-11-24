package com.platform.ingestion.persistence;

import com.platform.ingestion.model.EventPayload;

import java.sql.SQLException;

@FunctionalInterface
public interface EventStore {

    EventInsertOutcome insert(EventPayload event) throws SQLException;
}
