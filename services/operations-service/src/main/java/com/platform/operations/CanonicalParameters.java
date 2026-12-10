package com.platform.operations;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Bounded, canonical job arguments.
 *
 * <p>The agent gate hashes the exact arguments before execution, so the Java
 * facade must produce the same bytes. This canonical form is deliberately
 * narrower than arbitrary JSON: objects, arrays, strings, integral numbers,
 * booleans, and null. Floating point numbers are rejected because their
 * textual representation is not portable across JSON libraries. Object keys
 * are sorted recursively and the serialized form is compact.</p>
 */
public final class CanonicalParameters {
    public static final int MAX_BYTES = 4_096;
    public static final int MAX_DEPTH = 8;
    public static final int MAX_NODES = 64;
    public static final int MAX_TEXT_CHARS = 1_024;
    public static final int MAX_UNIT_CHARS = 128;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

    private CanonicalParameters() {}

    /** A validated canonical tree and its lowercase SHA-256 hex digest. */
    public record Canonical(JsonNode node, String hash) {
        public Map<String, Object> asMap() {
            return MAPPER.convertValue(node, new TypeReference<Map<String, Object>>() {});
        }
    }

    public static Canonical canonicalize(JsonNode arguments) {
        if (arguments == null || !arguments.isObject()) {
            throw new IllegalArgumentException("arguments_must_be_object");
        }
        Counter counter = new Counter();
        JsonNode canonical = canonicalize(arguments, 1, counter);
        byte[] bytes;
        try {
            bytes = MAPPER.writeValueAsBytes(canonical);
        } catch (Exception error) {
            throw new IllegalStateException("arguments_serialization_failed", error);
        }
        if (bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("arguments_too_large");
        }
        return new Canonical(canonical, sha256(bytes));
    }

    public static String hash(Map<String, Object> arguments) {
        JsonNode node = MAPPER.valueToTree(arguments == null ? Map.of() : arguments);
        return canonicalize(node).hash();
    }

    /** Reject arguments the named operation cannot accept. */
    public static void validateForOperation(String operationId, Map<String, Object> arguments) {
        JsonNode node = MAPPER.valueToTree(arguments == null ? Map.of() : arguments);
        canonicalize(node);
        if ("service.restart".equals(operationId)) {
            validateRestart(node);
            return;
        }
        if (!node.isObject() || !node.isEmpty()) {
            throw new IllegalArgumentException("operation_accepts_no_arguments");
        }
    }

    /** Store an immutable top-level copy while preserving null values. */
    public static Map<String, Object> immutable(Map<String, Object> arguments) {
        if (arguments == null || arguments.isEmpty()) {
            return Map.of();
        }
        return Collections.unmodifiableMap(new LinkedHashMap<>(arguments));
    }

    private static void validateRestart(JsonNode node) {
        if (node.size() != 1 || !node.has("unit")) {
            throw new IllegalArgumentException("service_restart_requires_unit");
        }
        JsonNode unit = node.get("unit");
        if (!unit.isTextual()) {
            throw new IllegalArgumentException("unit_must_be_string");
        }
        String value = unit.asText();
        if (value.isEmpty()
                || value.length() > MAX_UNIT_CHARS
                || value.startsWith("-")
                || value.contains("..")
                || !value.chars().allMatch(character ->
                        (character >= 'a' && character <= 'z')
                                || (character >= 'A' && character <= 'Z')
                                || (character >= '0' && character <= '9')
                                || character == '@'
                                || character == '.'
                                || character == '_'
                                || character == '-'
                                || character == ':')) {
            throw new IllegalArgumentException("unit_invalid");
        }
    }

    private static JsonNode canonicalize(JsonNode value, int depth, Counter counter) {
        if (depth > MAX_DEPTH || ++counter.nodes > MAX_NODES) {
            throw new IllegalArgumentException("arguments_too_complex");
        }
        if (value == null || value.isNull()) {
            return NODES.nullNode();
        }
        if (value.isObject()) {
            List<String> keys = new ArrayList<>();
            Iterator<String> names = value.fieldNames();
            while (names.hasNext()) {
                String key = names.next();
                if (key.isEmpty() || key.length() > 128 || !isAscii(key) || hasControl(key)) {
                    throw new IllegalArgumentException("argument_key_invalid");
                }
                keys.add(key);
            }
            Collections.sort(keys);
            ObjectNode sorted = NODES.objectNode();
            for (String key : keys) {
                sorted.set(key, canonicalize(value.get(key), depth + 1, counter));
            }
            return sorted;
        }
        if (value.isArray()) {
            ArrayNode result = NODES.arrayNode();
            for (JsonNode item : value) {
                result.add(canonicalize(item, depth + 1, counter));
            }
            return result;
        }
        if (value.isTextual()) {
            String text = value.asText();
            if (text.length() > MAX_TEXT_CHARS || hasControl(text)) {
                throw new IllegalArgumentException("argument_text_invalid");
            }
            return NODES.textNode(text);
        }
        if (value.isIntegralNumber() && value.canConvertToLong()) {
            return NODES.numberNode(value.longValue());
        }
        if (value.isBoolean()) {
            return NODES.booleanNode(value.booleanValue());
        }
        throw new IllegalArgumentException("argument_type_invalid");
    }

    private static boolean hasControl(String value) {
        return value.chars().anyMatch(character -> character < 0x20 || character == 0x7f);
    }

    private static boolean isAscii(String value) {
        return value.chars().allMatch(character -> character < 0x80);
    }

    private static String sha256(byte[] bytes) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(bytes);
            StringBuilder output = new StringBuilder(hash.length * 2);
            for (byte value : hash) {
                output.append(String.format("%02x", value));
            }
            return output.toString();
        } catch (Exception error) {
            throw new IllegalStateException("hash_failed", error);
        }
    }

    private static final class Counter {
        private int nodes;
    }
}
