package com.platform.ingestion.service;

/**
 * Syntactically malformed input (bad JSON, bad Content-Length, non-ISO-8601
 * timestamp). Mapped to HTTP 400. Field/schema problems are reported as
 * {@link ValidationException} and mapped to HTTP 422.
 */
public final class MalformedRequestException extends RuntimeException {

    public MalformedRequestException(String message) {
        super(message);
    }

    public MalformedRequestException(String message, Throwable cause) {
        super(message, cause);
    }
}
