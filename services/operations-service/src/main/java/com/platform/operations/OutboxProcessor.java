package com.platform.operations;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Idempotent, bounded processing of one outbox message.
 *
 * <p>Deduplication is process-local and keyed by the stable message key (the
 * outbox id). It reduces duplicates within one process; it does not survive a
 * restart. Delivery is at-least-once, so a consumer must still tolerate a
 * replay after a restart.</p>
 */
public final class OutboxProcessor {
    public interface Handler {
        void handle(String topic, String key, byte[] payload) throws Exception;
    }

    public interface DeadLetter {
        void publish(String sourceTopic, String key, byte[] payload, String errorCode)
                throws Exception;
    }

    public record RetryPolicy(int maxAttempts, Duration backoff) {
        public RetryPolicy {
            if (maxAttempts < 1 || maxAttempts > 5) {
                throw new IllegalArgumentException("maxAttempts must be 1-5");
            }
            if (backoff.isNegative() || backoff.compareTo(Duration.ofSeconds(5)) > 0) {
                throw new IllegalArgumentException("backoff must be 0-5s");
            }
        }
    }

    public enum Disposition {
        HANDLED,
        DEAD_LETTERED,
        DUPLICATE,
    }

    public static final class DeliveryFailed extends RuntimeException {
        DeliveryFailed(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private final Handler handler;
    private final DeadLetter deadLetter;
    private final RetryPolicy policy;
    private final int dedupeCapacity;
    private final LinkedHashMap<String, Boolean> seen = new LinkedHashMap<>();

    public OutboxProcessor(
            Handler handler, DeadLetter deadLetter, RetryPolicy policy, int dedupeCapacity) {
        this.handler = handler;
        this.deadLetter = deadLetter;
        this.policy = policy;
        this.dedupeCapacity = Math.max(1, dedupeCapacity);
    }

    public synchronized Disposition process(String topic, String key, byte[] payload) {
        if (seen.containsKey(key)) {
            return Disposition.DUPLICATE;
        }
        Exception last = null;
        for (int attempt = 1; attempt <= policy.maxAttempts(); attempt++) {
            try {
                handler.handle(topic, key, payload);
                remember(key);
                return Disposition.HANDLED;
            } catch (Exception error) {
                last = error;
                if (attempt < policy.maxAttempts() && !policy.backoff().isZero()) {
                    try {
                        Thread.sleep(policy.backoff().toMillis());
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new DeliveryFailed("interrupted during retry", interrupted);
                    }
                }
            }
        }
        try {
            deadLetter.publish(
                    topic,
                    key,
                    payload,
                    last == null ? "handler_failed" : last.getClass().getSimpleName());
        } catch (Exception dlqError) {
            // Not acknowledged: the caller must not commit this offset.
            throw new DeliveryFailed("dead-letter publish failed", dlqError);
        }
        remember(key);
        return Disposition.DEAD_LETTERED;
    }

    public synchronized int dedupeSize() {
        return seen.size();
    }

    private void remember(String key) {
        seen.remove(key);
        seen.put(key, Boolean.TRUE);
        while (seen.size() > dedupeCapacity) {
            Map.Entry<String, Boolean> oldest = seen.entrySet().iterator().next();
            seen.remove(oldest.getKey());
        }
    }
}
