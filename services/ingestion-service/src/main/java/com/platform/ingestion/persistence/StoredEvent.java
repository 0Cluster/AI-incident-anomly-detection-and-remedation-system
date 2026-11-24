package com.platform.ingestion.persistence;

import com.platform.ingestion.model.EventPayload;

import java.time.Instant;

public record StoredEvent(EventPayload event, Instant ingestedAt) {
}
