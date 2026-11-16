package com.platform.ingestion.worker;

import com.platform.ingestion.model.EventPayload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Educational placeholder. It logs metadata only (never payload contents) and
 * can simulate processing latency so drain behaviour can be observed. This is
 * not durable processing: a real processor will replace it in later days.
 */
public final class LoggingEventProcessor implements EventProcessor {

    private static final Logger LOG = LoggerFactory.getLogger(LoggingEventProcessor.class);

    private final Duration simulatedDelay;

    public LoggingEventProcessor(Duration simulatedDelay) {
        if (simulatedDelay == null || simulatedDelay.isNegative()) {
            throw new IllegalArgumentException("simulatedDelay must be non-negative");
        }
        this.simulatedDelay = simulatedDelay;
    }

    @Override
    public void process(EventPayload event) throws InterruptedException {
        if (!simulatedDelay.isZero()) {
            Thread.sleep(simulatedDelay.toMillis());
        }
        LOG.info("processed eventId={} eventType={} source={}",
                event.eventId(), event.eventType(), event.source());
    }
}
