package com.platform.ingestion.consumer;

/**
 * Immutable worker result consumed by the owner thread. {@code commitSource}
 * is true only when the required outcome (database write, retry handoff, or DLQ
 * handoff) has been acknowledged.
 */
public record ConsumerOutcome(boolean commitSource, Type type, String detail) {

    public enum Type {
        PROCESSED,
        DLQ_PUBLISHED,
        RETRY_PUBLISHED,
        HANDOFF_FAILED,
        INTERRUPTED
    }

    public ConsumerOutcome {
        detail = detail == null ? "" : detail;
    }

    public static ConsumerOutcome processed() {
        return new ConsumerOutcome(true, Type.PROCESSED, "");
    }

    public static ConsumerOutcome dlqPublished() {
        return new ConsumerOutcome(true, Type.DLQ_PUBLISHED, "");
    }

    public static ConsumerOutcome retryPublished() {
        return new ConsumerOutcome(true, Type.RETRY_PUBLISHED, "");
    }

    public static ConsumerOutcome handoffFailed(String detail) {
        return new ConsumerOutcome(false, Type.HANDOFF_FAILED, detail);
    }

    public static ConsumerOutcome interrupted() {
        return new ConsumerOutcome(false, Type.INTERRUPTED, "worker interrupted");
    }
}
