package com.platform.ingestion.consumer;

import java.sql.SQLException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Converts failures into bounded, sanitized text for DLQ/retry headers. Never
 * includes stack traces, payloads, SQL statements, or credentials. SQL
 * failures expose only the SQLState; Jackson parse messages are never used
 * because they can quote the original input.
 */
public final class FailureReason {

    public static final int MAX_REASON_LENGTH = 512;

    private FailureReason() {
    }

    public static String describe(Throwable throwable) {
        Throwable cause = unwrap(throwable);
        if (cause instanceof PermanentEventException permanent) {
            return sanitize(permanent.reason());
        }
        if (cause instanceof SQLException sql) {
            String state = sql.getSQLState();
            return sanitize("SQLException[SQLState=" + (state == null ? "unknown" : state) + "]");
        }
        if (cause instanceof TimeoutException) {
            return "TimeoutException: handoff acknowledgement timed out";
        }
        if (cause instanceof InterruptedException) {
            return "InterruptedException";
        }
        String message = cause.getMessage();
        if (message == null || message.isBlank()) {
            return sanitize(cause.getClass().getSimpleName());
        }
        return sanitize(cause.getClass().getSimpleName() + ": " + message);
    }

    public static String className(Throwable throwable) {
        return unwrap(throwable).getClass().getSimpleName();
    }

    public static String sanitize(String value) {
        if (value == null || value.isBlank()) {
            return "unspecified failure";
        }
        String normalized = value
                .replaceAll("[\\r\\n\\t]", " ")
                .replaceAll("\\s+", " ")
                .trim();
        if (normalized.length() > MAX_REASON_LENGTH) {
            return normalized.substring(0, MAX_REASON_LENGTH) + "...";
        }
        return normalized;
    }

    private static Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while (current instanceof ExecutionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
