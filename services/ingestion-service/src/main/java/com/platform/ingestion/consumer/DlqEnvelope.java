package com.platform.ingestion.consumer;

/**
 * JSON value published to the DLQ. The original key and value are preserved as
 * Base64 so arbitrary bytes, including malformed UTF-8/JSON, survive the round
 * trip. Metadata headers repeat the key routing fields for operators that do
 * not want to parse the envelope.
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
