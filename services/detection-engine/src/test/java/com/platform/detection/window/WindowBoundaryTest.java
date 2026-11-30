package com.platform.detection.window;

import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.junit.jupiter.api.Test;

import java.util.Collection;

import static org.assertj.core.api.Assertions.assertThat;

class WindowBoundaryTest {

    private static final WindowAssigner.WindowAssignerContext CONTEXT =
            new WindowAssigner.WindowAssignerContext() {
                @Override
                public long getCurrentProcessingTime() {
                    return 0L;
                }
            };

    @Test
    void eventAtWindowEndBelongsToNextHalfOpenInterval() {
        TumblingEventTimeWindows assigner = TumblingEventTimeWindows.of(Time.minutes(5));

        Collection<TimeWindow> first = assigner.assignWindows(null, 299_999L, CONTEXT);
        Collection<TimeWindow> boundary = assigner.assignWindows(null, 300_000L, CONTEXT);

        assertThat(first).singleElement().satisfies(window -> {
            assertThat(window.getStart()).isEqualTo(0L);
            assertThat(window.getEnd()).isEqualTo(300_000L);
        });
        assertThat(boundary).singleElement().satisfies(window -> {
            assertThat(window.getStart()).isEqualTo(300_000L);
            assertThat(window.getEnd()).isEqualTo(600_000L);
        });
    }
}
