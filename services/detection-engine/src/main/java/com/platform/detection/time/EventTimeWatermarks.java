package com.platform.detection.time;

import com.platform.detection.config.DetectionConfig;
import com.platform.detection.model.RawKafkaEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

import java.time.Duration;

/**
 * Five-second bounded out-of-orderness on the actual event {@code timestamp}.
 * Source idleness is configured separately because the local broker has three
 * partitions but fixture traffic is intentionally small; without idleness an
 * empty partition would hold back event-time progress forever.
 */
public final class EventTimeWatermarks {

    private EventTimeWatermarks() {
    }

    public static WatermarkStrategy<RawKafkaEvent> strategy(DetectionConfig config) {
        WatermarkStrategy<RawKafkaEvent> strategy = WatermarkStrategy
                .<RawKafkaEvent>forBoundedOutOfOrderness(
                        Duration.ofMillis(config.watermarkOutOfOrdernessMs()))
                .withTimestampAssigner((event, previousTimestamp) -> event.getEventTimeMillis());
        if (config.idlenessEnabled()) {
            strategy = strategy.withIdleness(Duration.ofMillis(config.sourceIdlenessMs()));
        }
        return strategy;
    }
}
