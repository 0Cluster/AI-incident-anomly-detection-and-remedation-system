package com.platform.ingestion.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.service.EventValidator;
import com.platform.ingestion.service.MalformedRequestException;
import com.platform.ingestion.service.ValidationError;
import com.platform.ingestion.service.ValidationException;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Decodes the raw value bytes from Kafka and applies the same schema validation
 * used by the HTTP boundary. The original bytes remain owned by the caller, so
 * a permanent failure can be published to the DLQ without reparsing or losing
 * malformed input.
 */
public final class EventDecoder {

    private final ObjectMapper mapper;
    private final EventValidator validator;
    private final int maxRecordBytes;

    public EventDecoder(
            ObjectMapper mapper,
            int maxRecordBytes,
            int maxPayloadBytes,
            int maxPayloadDepth) {
        this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
        if (maxRecordBytes <= 0) {
            throw new IllegalArgumentException("maxRecordBytes must be > 0");
        }
        this.maxRecordBytes = maxRecordBytes;
        this.validator = new EventValidator(mapper, maxPayloadBytes, maxPayloadDepth);
    }

    /**
     * @throws PermanentEventException when the bytes are empty, oversized,
     *                                 syntactically invalid, or fail schema
     *                                 validation
     */
    public EventPayload decode(byte[] value) throws PermanentEventException {
        if (value == null || value.length == 0) {
            throw new PermanentEventException("event value is empty", null);
        }
        if (value.length > maxRecordBytes) {
            throw new PermanentEventException(
                    "event value exceeds " + maxRecordBytes + " bytes", null);
        }

        JsonNode root;
        try {
            root = mapper.readTree(value);
        } catch (IOException ex) {
            // Do not include the parser message: Jackson can quote the input.
            throw new PermanentEventException("malformed JSON", null, ex);
        }

        String eventId = extractEventId(root);
        try {
            validator.validate(root);
            return mapper.treeToValue(root, EventPayload.class);
        } catch (ValidationException ex) {
            throw new PermanentEventException(validationReason(ex), eventId, ex);
        } catch (MalformedRequestException ex) {
            throw new PermanentEventException(ex.getMessage(), eventId, ex);
        } catch (JsonProcessingException | IllegalArgumentException ex) {
            throw new PermanentEventException(
                    "event could not be decoded: " + safeMessage(ex), eventId, ex);
        }
    }

    private static String validationReason(ValidationException ex) {
        List<ValidationError> errors = ex.errors();
        String summary = errors.stream()
                .limit(3)
                .map(error -> error.field() + " " + error.message())
                .collect(Collectors.joining("; "));
        return summary.isBlank() ? "schema validation failed" : "schema validation failed: " + summary;
    }

    private static String safeMessage(Throwable throwable) {
        String message = throwable.getMessage();
        if (message == null || message.isBlank()) {
            return throwable.getClass().getSimpleName();
        }
        String normalized = message.replaceAll("[\\r\\n\\t]", " ").replaceAll("\\s+", " ").trim();
        return normalized.length() <= 200 ? normalized : normalized.substring(0, 200) + "...";
    }

    private static String extractEventId(JsonNode root) {
        if (root == null || !root.isObject()) {
            return null;
        }
        JsonNode id = root.get("eventId");
        if (id == null || !id.isTextual()) {
            return null;
        }
        String value = id.textValue();
        if (value == null || value.isBlank() || value.length() > 128) {
            return null;
        }
        return value;
    }
}
