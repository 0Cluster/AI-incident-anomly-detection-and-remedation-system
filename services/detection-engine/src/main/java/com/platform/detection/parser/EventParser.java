package com.platform.detection.parser;

import com.fasterxml.jackson.databind.JsonNode;
import com.platform.detection.json.DetectionJson;
import com.platform.detection.model.Event;
import com.platform.detection.model.RawKafkaEvent;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Application-level validation of the actual {@code events.raw.v1} contract:
 * {@code eventId}, {@code eventType}, ISO-8601 {@code timestamp},
 * {@code source}, and a non-null {@code payload}. Unknown fields are rejected,
 * matching the ingestion boundary's exact-field policy.
 */
public final class EventParser {

    public static final int MAX_EVENT_ID_LENGTH = 128;
    public static final int MAX_EVENT_TYPE_LENGTH = 128;
    public static final int MAX_SOURCE_LENGTH = 128;
    public static final int MAX_REASON_LENGTH = 512;
    private static final Set<String> ALLOWED_FIELDS =
            Set.of("eventId", "eventType", "timestamp", "source", "payload");

    private final int maxRecordBytes;
    private final int maxPayloadBytes;
    private final int maxPayloadDepth;

    public EventParser(int maxRecordBytes, int maxPayloadBytes, int maxPayloadDepth) {
        if (maxRecordBytes <= 0) {
            throw new IllegalArgumentException("maxRecordBytes must be > 0");
        }
        if (maxPayloadBytes <= 0 || maxPayloadBytes > maxRecordBytes) {
            throw new IllegalArgumentException("maxPayloadBytes must be > 0 and <= maxRecordBytes");
        }
        if (maxPayloadDepth <= 0) {
            throw new IllegalArgumentException("maxPayloadDepth must be > 0");
        }
        this.maxRecordBytes = maxRecordBytes;
        this.maxPayloadBytes = maxPayloadBytes;
        this.maxPayloadDepth = maxPayloadDepth;
    }

    public Event parse(RawKafkaEvent raw) throws InvalidEventException {
        if (raw == null || raw.getValue() == null || raw.getValue().length == 0) {
            throw new InvalidEventException("event value is empty", null);
        }
        byte[] value = raw.getValue();
        if (value.length > maxRecordBytes) {
            throw new InvalidEventException(
                    "event value exceeds " + maxRecordBytes + " bytes", null);
        }

        JsonNode root;
        try {
            root = DetectionJson.mapper().readTree(value);
        } catch (Exception ex) {
            // Do not include Jackson's message: it can quote the input.
            throw new InvalidEventException("malformed JSON", null);
        }
        if (root == null || !root.isObject()) {
            throw new InvalidEventException("event value must be a JSON object", null);
        }

        String eventId = extractEventId(root);
        List<String> errors = new ArrayList<>();
        root.fieldNames().forEachRemaining(field -> {
            if (!ALLOWED_FIELDS.contains(field)) {
                errors.add(field + " is not a recognized field");
            }
        });
        requireText(root, "eventId", MAX_EVENT_ID_LENGTH, errors);
        requireText(root, "eventType", MAX_EVENT_TYPE_LENGTH, errors);
        requireText(root, "source", MAX_SOURCE_LENGTH, errors);
        long eventTimeMillis = parseTimestamp(root, errors);
        validatePayload(root, errors);

        if (!errors.isEmpty()) {
            throw new InvalidEventException(validationReason(errors), eventId);
        }
        return new Event(
                root.get("eventId").textValue(),
                root.get("eventType").textValue(),
                root.get("source").textValue(),
                eventTimeMillis);
    }

    private static void requireText(
            JsonNode root, String field, int maxLength, List<String> errors) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull()) {
            errors.add(field + " is required");
            return;
        }
        if (!node.isTextual()) {
            errors.add(field + " must be a string");
            return;
        }
        String value = node.textValue();
        if (value == null || value.isBlank()) {
            errors.add(field + " must not be blank");
        } else if (value.length() > maxLength) {
            errors.add(field + " must be at most " + maxLength + " characters");
        }
    }

    private static long parseTimestamp(JsonNode root, List<String> errors) {
        JsonNode node = root.get("timestamp");
        if (node == null || node.isNull()) {
            errors.add("timestamp is required");
            return Long.MIN_VALUE;
        }
        if (!node.isTextual()) {
            errors.add("timestamp must be an ISO-8601 instant string");
            return Long.MIN_VALUE;
        }
        String value = node.textValue();
        if (value == null || value.isBlank()) {
            errors.add("timestamp must not be blank");
            return Long.MIN_VALUE;
        }
        try {
            return Instant.parse(value).toEpochMilli();
        } catch (DateTimeParseException ex) {
            errors.add("timestamp must be a valid ISO-8601 instant");
            return Long.MIN_VALUE;
        }
    }

    private void validatePayload(JsonNode root, List<String> errors) {
        JsonNode node = root.get("payload");
        if (node == null || node.isNull()) {
            errors.add("payload is required and must not be JSON null");
            return;
        }
        try {
            int bytes = DetectionJson.mapper().writeValueAsBytes(node).length;
            if (bytes > maxPayloadBytes) {
                errors.add("payload must be at most " + maxPayloadBytes
                        + " bytes after serialization");
            }
        } catch (Exception ex) {
            errors.add("payload could not be serialized");
        }
        if (depth(node) > maxPayloadDepth) {
            errors.add("payload must be at most " + maxPayloadDepth + " levels deep");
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

    private static String extractEventId(JsonNode root) {
        JsonNode id = root.get("eventId");
        if (id == null || !id.isTextual()) {
            return null;
        }
        String value = id.textValue();
        if (value == null || value.isBlank() || value.length() > MAX_EVENT_ID_LENGTH) {
            return null;
        }
        return value;
    }

    private static String validationReason(List<String> errors) {
        String summary = errors.stream()
                .limit(3)
                .collect(Collectors.joining("; "));
        String reason = summary.isBlank() ? "schema validation failed" : "schema validation failed: " + summary;
        return sanitize(reason);
    }

    public static String sanitize(String value) {
        if (value == null || value.isBlank()) {
            return "unspecified validation failure";
        }
        String normalized = value
                .replaceAll("[\\r\\n\\t]", " ")
                .replaceAll("\\s+", " ")
                .trim();
        return normalized.length() <= MAX_REASON_LENGTH
                ? normalized
                : normalized.substring(0, MAX_REASON_LENGTH) + "...";
    }
}
