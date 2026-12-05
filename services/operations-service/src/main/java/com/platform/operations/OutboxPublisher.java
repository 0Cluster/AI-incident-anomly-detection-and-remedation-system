package com.platform.operations;

/** Minimal producer boundary so the relay can be tested without a broker. */
public interface OutboxPublisher extends AutoCloseable {
    /**
     * Publish one message and wait for the broker acknowledgement. Returning
     * normally means the broker accepted it; throwing means the relay must not
     * mark the row dispatched.
     */
    void publish(String topic, String key, byte[] payload) throws Exception;

    @Override
    default void close() throws Exception {}
}
