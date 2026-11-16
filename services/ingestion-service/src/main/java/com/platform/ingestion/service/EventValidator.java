package com.platform.ingestion.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.model.EventLimits;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Validates the JSON tree before constructing {@code EventPayload}. This
 * separation gives field-level errors (422) and lets malformed syntax, such as
 * an unparseable timestamp, be reported distinctly (400).
 */
public final class EventValidator {

    private static final Set<String> ALLOWED_FIELDS =
            Set.of("eventId", "eventType", "timestamp", "source", "payload");

    private final ObjectMapper mapper;
    private final int maxPayloadBytes;
    private final int maxPayloadDepth;

    public EventValidator(ObjectMapper mapper, int maxPayloadBytes, int maxPayloadDepth) {
        if (maxPayloadBytes <= 0) {
            throw new IllegalArgumentException("maxPayloadBytes must be > 0");
        }
        if (maxPayloadDepth <= 0) {
            throw new IllegalArgumentException("maxPayloadDepth must be > 0");
        }
        this.mapper = mapper;
        this.maxPayloadBytes = maxPayloadBytes;
        this.maxPayloadDepth = maxPayloadDepth;
    }

    /**
     * @throws ValidationException       for missing/blank/oversized/unknown fields
     * @throws MalformedRequestException for a syntactically invalid timestamp
     */
    public void validate(JsonNode root) {
        List<ValidationError> errors = new ArrayList<>();

        if (root == null || !root.isObject()) {
            errors.add(new ValidationError("body", "must be a JSON object"));
            throw new ValidationException(errors);
        }

        root.fieldNames().forEachRemaining(field -> {
            if (!ALLOWED_FIELDS.contains(field)) {
                errors.add(new ValidationError(field, "is not a recognized field"));
            }
        });

        requireText(root, "eventId", EventLimits.MAX_ID_LENGTH, errors);
        requireText(root, "eventType", EventLimits.MAX_EVENT_TYPE_LENGTH, errors);
        requireText(root, "source", EventLimits.MAX_SOURCE_LENGTH, errors);
        validateTimestamp(root, errors);
        validatePayload(root, errors);

        if (!errors.isEmpty()) {
            throw new ValidationException(errors);
        }
    }

    private static void requireText(JsonNode root, String field, int maxLength, List<ValidationError> errors) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull()) {
            errors.add(new ValidationError(field, "is required"));
            return;
        }
        if (!node.isTextual()) {
            errors.add(new ValidationError(field, "must be a string"));
            return;
        }
        String value = node.textValue();
        if (value.isBlank()) {
            errors.add(new ValidationError(field, "must not be blank"));
            return;
        }
        if (value.length() > maxLength) {
            errors.add(new ValidationError(field, "must be at most " + maxLength + " characters"));
        }
    }

    private static void validateTimestamp(JsonNode root, List<ValidationError> errors) {
        JsonNode node = root.get("timestamp");
        if (node == null || node.isNull()) {
            errors.add(new ValidationError("timestamp", "is required"));
            return;
        }
        if (!node.isTextual()) {
            errors.add(new ValidationError("timestamp", "must be an ISO-8601 instant string"));
            return;
        }
        String value = node.textValue();
        if (value.isBlank()) {
            errors.add(new ValidationError("timestamp", "must not be blank"));
            return;
        }
        try {
            Instant.parse(value);
        } catch (DateTimeParseException ex) {
            throw new MalformedRequestException("timestamp must be a valid ISO-8601 instant", ex);
        }
    }

    private void validatePayload(JsonNode root, List<ValidationError> errors) {
        JsonNode node = root.get("payload");
        if (node == null || node.isNull()) {
            errors.add(new ValidationError("payload", "is required and must not be JSON null"));
            return;
        }
        try {
            int bytes = mapper.writeValueAsBytes(node).length;
            if (bytes > maxPayloadBytes) {
                errors.add(new ValidationError("payload",
                        "must be at most " + maxPayloadBytes + " bytes after serialization"));
            }
        } catch (JsonProcessingException ex) {
            errors.add(new ValidationError("payload", "could not be serialized"));
        }

        int depth = depth(node);
        if (depth > maxPayloadDepth) {
            errors.add(new ValidationError("payload",
                    "must be at most " + maxPayloadDepth + " levels deep"));
        }
    }

    private static int depth(JsonNode node) {
        if (node == null || !node.isContainerNode()) {
            return 1;
        }
        int childDepth = 0;
        for (JsonNode child : node) {
            childDepth = Math.max(childDepth, depth(child));
        }
        return 1 + childDepth;
    }
}
