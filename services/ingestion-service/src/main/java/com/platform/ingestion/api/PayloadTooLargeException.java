package com.platform.ingestion.api;

/**
 * The request body exceeded the configured limit. The reader enforces this
 * while consuming bytes, not by trusting Content-Length alone.
 */
public final class PayloadTooLargeException extends RuntimeException {

    private final int maxBytes;

    public PayloadTooLargeException(int maxBytes) {
        super("Request body exceeds the " + maxBytes + "-byte limit");
        this.maxBytes = maxBytes;
    }

    public int maxBytes() {
        return maxBytes;
    }
}
