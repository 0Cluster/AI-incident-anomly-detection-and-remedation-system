package com.platform.ingestion.kafka;

/**
 * Raised when a validated event could not be published to Kafka. The causing
 * failure is retained so the worker can log and count the event as failed
 * rather than treating asynchronous broker rejection as success.
 */
public final class KafkaPublishException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public KafkaPublishException(String message) {
        super(message);
    }

    public KafkaPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
