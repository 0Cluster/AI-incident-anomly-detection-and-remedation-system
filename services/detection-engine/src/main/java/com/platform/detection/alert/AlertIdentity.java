package com.platform.detection.alert;

import com.platform.detection.rules.AnomalyRule;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Deterministic alert identity. The same rule, grouping identity and event-time
 * window always produce the same ID, independent of processing retries.
 */
public final class AlertIdentity {

    private static final String PREFIX = "alert-";

    private AlertIdentity() {
    }

    public static String create(
            AnomalyRule rule,
            String source,
            String eventType,
            long windowStartMillis,
            long windowEndMillis) {
        String canonical = String.join("\n",
                "incident-alert/v1",
                rule.name(),
                lengthPrefixed(source),
                lengthPrefixed(eventType),
                Long.toString(windowStartMillis),
                Long.toString(windowEndMillis));
        return PREFIX + sha256Hex(canonical);
    }

    private static String lengthPrefixed(String value) {
        String safe = value == null ? "" : value;
        return safe.length() + ":" + safe;
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }
}
