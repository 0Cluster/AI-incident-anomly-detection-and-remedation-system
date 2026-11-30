package com.platform.detection.time;

import com.platform.detection.config.DetectionConfig;
import com.platform.detection.model.RawKafkaEvent;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.eventtime.WatermarksWithIdleness;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.clock.RelativeClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class EventTimeWatermarksTest {

    private static final class FakeClock implements RelativeClock {
        private long nanos;

        void advance(Duration duration) {
            nanos += duration.toNanos();
        }

        @Override
        public long relativeTimeNanos() {
            return nanos;
        }

        @Override
        public long relativeTimeMillis() {
            return nanos / 1_000_000L;
        }
    }

    private static final class TestOutput implements WatermarkOutput {
        int idleCount;
        long lastWatermark = Long.MIN_VALUE;

        @Override
        public void emitWatermark(Watermark watermark) {
            lastWatermark = watermark.getTimestamp();
        }

        @Override
        public void markIdle() {
            idleCount++;
        }

        @Override
        public void markActive() {
        }
    }

    @Test
    void configuredIdlenessMarksOutputIdleAfterTimeout() {
        DetectionConfig config = DetectionConfig.fromEnvironment(Map.of(
                "DETECTION_SOURCE_IDLENESS_MS", "1000",
                "DETECTION_WATERMARK_OUT_OF_ORDERNESS_MS", "5000"));
        WatermarkStrategy<RawKafkaEvent> strategy = EventTimeWatermarks.strategy(config);
        FakeClock clock = new FakeClock();
        WatermarkGeneratorSupplier.Context context = new WatermarkGeneratorSupplier.Context() {
            @Override
            public MetricGroup getMetricGroup() {
                return null;
            }

            @Override
            public RelativeClock getInputActivityClock() {
                return clock;
            }
        };
        WatermarkGenerator<RawKafkaEvent> generator = strategy.createWatermarkGenerator(context);
        assertThat(generator).isInstanceOf(WatermarksWithIdleness.class);

        RawKafkaEvent event = new RawKafkaEvent();
        event.setEventTimeMillis(1_000L);
        TestOutput output = new TestOutput();
        generator.onEvent(event, 1_000L, output);
        generator.onPeriodicEmit(output);
        assertThat(output.idleCount).isZero();

        clock.advance(Duration.ofMillis(2_000));
        generator.onPeriodicEmit(output);
        clock.advance(Duration.ofMillis(2_000));
        generator.onPeriodicEmit(output);
        assertThat(output.idleCount).isEqualTo(1);
    }

    @Test
    void zeroIdlenessDisablesIdleDetection() {
        DetectionConfig config = DetectionConfig.fromEnvironment(Map.of(
                "DETECTION_SOURCE_IDLENESS_MS", "0"));
        WatermarkStrategy<RawKafkaEvent> strategy = EventTimeWatermarks.strategy(config);
        WatermarkGeneratorSupplier.Context context = new WatermarkGeneratorSupplier.Context() {
            @Override
            public MetricGroup getMetricGroup() {
                return null;
            }

            @Override
            public org.apache.flink.util.clock.RelativeClock getInputActivityClock() {
                return org.apache.flink.util.clock.SystemClock.getInstance();
            }
        };
        WatermarkGenerator<RawKafkaEvent> generator = strategy.createWatermarkGenerator(context);
        assertThat(generator).isNotInstanceOf(WatermarksWithIdleness.class);
    }
}
