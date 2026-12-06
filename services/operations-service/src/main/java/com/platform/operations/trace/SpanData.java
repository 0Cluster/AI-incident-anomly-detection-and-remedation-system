package com.platform.operations.trace;

import java.util.Map;

/** One finished server span. Attributes are allowlisted by the caller. */
public record SpanData(
        String traceId,
        String spanId,
        String parentSpanId,
        String name,
        long startUnixNano,
        long endUnixNano,
        String status,
        Map<String, String> attributes) {

    public SpanData {
        attributes = Map.copyOf(attributes);
        if (endUnixNano < startUnixNano) {
            throw new IllegalArgumentException("span end precedes start");
        }
    }
}
