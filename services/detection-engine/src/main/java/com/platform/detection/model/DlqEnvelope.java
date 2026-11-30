package com.platform.detection.model;

/**
 * JSON value published to the existing {@code events.dlq.v1} topic. The field
 * names intentionally match the Day 6 ingestion DLQ envelope; the detection
 * engine is adding a producer, not changing that contract.
 */
public record DlqEnvelope(
        String originalTopic,
        int originalPartition,
        long originalOffset,
        String originalTimestamp,
        String originalKeyBase64,
        String originalValueBase64,
        String eventId,
        String eventType,
        String eventTimestamp,
        int retryCount,
        String errorClass,
        String errorReason,
        String correlationId,
        String handoffId) {
}
