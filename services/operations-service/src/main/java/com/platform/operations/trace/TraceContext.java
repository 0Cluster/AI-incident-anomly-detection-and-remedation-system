package com.platform.operations.trace;

import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * W3C trace context (version 00).
 *
 * <p>Only the well-defined version 00 format is accepted. Trace and span ids
 * must be 32/16 lowercase hex characters and must not be all zeros. An invalid
 * or absent header starts a new trace.</p>
 */
public final class TraceContext {
    private static final Pattern TRACEPARENT =
            Pattern.compile("^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$");
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    private final String traceId;
    private final String spanId;
    private final String flags;

    private TraceContext(String traceId, String spanId, String flags) {
        this.traceId = traceId;
        this.spanId = spanId;
        this.flags = flags;
    }

    public static TraceContext parse(String header) {
        if (header == null || header.length() > 128) {
            return null;
        }
        Matcher matcher = TRACEPARENT.matcher(header.trim().toLowerCase());
        if (!matcher.matches()) {
            return null;
        }
        String traceId = matcher.group(1);
        String spanId = matcher.group(2);
        if (traceId.chars().allMatch(value -> value == '0')
                || spanId.chars().allMatch(value -> value == '0')) {
            return null;
        }
        return new TraceContext(traceId, spanId, matcher.group(3));
    }

    public static TraceContext newTrace() {
        return new TraceContext(randomHex(16), randomHex(8), "01");
    }

    /** Child span in the same trace. */
    public TraceContext child() {
        return new TraceContext(traceId, randomHex(8), flags);
    }

    public String traceparent() {
        return "00-" + traceId + "-" + spanId + "-" + flags;
    }

    public String traceId() {
        return traceId;
    }

    public String spanId() {
        return spanId;
    }

    private static String randomHex(int bytes) {
        byte[] value = new byte[bytes];
        RANDOM.nextBytes(value);
        return HEX.formatHex(value);
    }

    @Override
    public String toString() {
        return traceparent();
    }
}
