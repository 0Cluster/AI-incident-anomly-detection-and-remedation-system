package com.platform.ingestion.service;

/**
 * The event could not be confirmed durable before acknowledgement. The HTTP
 * boundary answers 503 and the client may retry; processing is idempotent by
 * event id.
 */
public final class DurableAdmissionException extends Exception {

    private final String reasonCode;

    public DurableAdmissionException(String reasonCode, Throwable cause) {
        super("durable admission failed: " + reasonCode, cause);
        this.reasonCode = reasonCode;
    }

    public String reasonCode() {
        return reasonCode;
    }
}
