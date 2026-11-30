package com.platform.detection.parser;

import com.fasterxml.jackson.databind.JsonNode;
import com.platform.detection.json.DetectionJson;

import java.time.Instant;
import java.time.format.DateTimeParseException;

/** Extracts only the established {@code timestamp} field for source watermarks. */
public final class EventTimestampExtractor {

    private EventTimestampExtractor() {
    }

    /**
     * @return epoch milliseconds, or {@link Long#MIN_VALUE} when the value is
     *         not a JSON object with a textual ISO-8601 instant timestamp
     */
    public static long extractMillis(byte[] value) {
        if (value == null || value.length == 0) {
            return Long.MIN_VALUE;
        }
        try {
            JsonNode root = DetectionJson.mapper().readTree(value);
            if (root == null || !root.isObject()) {
                return Long.MIN_VALUE;
            }
            JsonNode timestamp = root.get("timestamp");
            if (timestamp == null || !timestamp.isTextual()) {
                return Long.MIN_VALUE;
            }
            return Instant.parse(timestamp.textValue()).toEpochMilli();
        } catch (Exception ex) {
            return Long.MIN_VALUE;
        }
    }

    public static long extractMillis(String timestamp) {
        if (timestamp == null || timestamp.isBlank()) {
            return Long.MIN_VALUE;
        }
        try {
            return Instant.parse(timestamp).toEpochMilli();
        } catch (DateTimeParseException ex) {
            return Long.MIN_VALUE;
        }
    }
}
