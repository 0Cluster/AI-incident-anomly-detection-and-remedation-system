package com.platform.ingestion.api;

/**
 * One field-level validation failure inside an RFC 7807 problem response.
 */
public record FieldErrorResponse(String field, String message) {
}
