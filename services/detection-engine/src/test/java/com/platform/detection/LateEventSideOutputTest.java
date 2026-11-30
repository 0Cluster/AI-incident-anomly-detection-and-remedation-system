package com.platform.detection;

import com.platform.detection.model.Event;
import com.platform.detection.model.IncidentAlert;
import com.platform.detection.window.AnomalyWindowFunction;
import com.platform.detection.window.WindowCountAggregate;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class LateEventSideOutputTest {

    private static final CopyOnWriteArrayList<Event> LATE_EVENTS = new CopyOnWriteArrayList<>();

    @BeforeEach
    void clear() {
        LATE_EVENTS.clear();
    }

    @Test
    void lateEventIsObservableOnSideOutput() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        env.setParallelism(1);

        Event first = new Event("first", "payment.succeeded", "checkout-api", 0L);
        Event boundary = new Event("boundary", "payment.succeeded", "checkout-api", 300_000L);
        Event late = new Event("late", "payment.succeeded", "checkout-api", 0L);
        Event heartbeat = new Event("heartbeat", "payment.succeeded", "checkout-api", 300_001L);

        DataStream<Event> input = env.fromElements(first, boundary, late, heartbeat)
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Event>forGenerator(context -> new PunctuatedWatermarks())
                        .withTimestampAssigner((event, timestamp) -> event.getEventTimeMillis()));

        SingleOutputStreamOperator<IncidentAlert> alerts = input.keyBy(Event::groupingKey)
                .window(TumblingEventTimeWindows.of(Time.minutes(5)))
                .allowedLateness(Time.milliseconds(0))
                .sideOutputLateData(DetectionJob.LATE_EVENTS_TAG)
                .aggregate(new WindowCountAggregate(), new AnomalyWindowFunction(0.15, 50.0));

        alerts.addSink(new org.apache.flink.streaming.api.functions.sink.RichSinkFunction<IncidentAlert>() {
            @Override
            public void invoke(IncidentAlert value, Context context) {
            }
        });
        alerts.getSideOutput(DetectionJob.LATE_EVENTS_TAG)
                .addSink(new org.apache.flink.streaming.api.functions.sink.RichSinkFunction<Event>() {
                    @Override
                    public void invoke(Event value, Context context) {
                        LATE_EVENTS.add(value);
                    }
                });

        env.execute("late-side-output-test");

        assertThat(LATE_EVENTS).hasSize(1);
        assertThat(LATE_EVENTS.get(0).getEventId()).isEqualTo("late");
    }

    private static final class PunctuatedWatermarks
            implements org.apache.flink.api.common.eventtime.WatermarkGenerator<Event>, Serializable {
        private static final long serialVersionUID = 1L;

        @Override
        public void onEvent(Event event, long eventTimestamp, org.apache.flink.api.common.eventtime.WatermarkOutput output) {
            output.emitWatermark(new org.apache.flink.api.common.eventtime.Watermark(eventTimestamp));
        }

        @Override
        public void onPeriodicEmit(org.apache.flink.api.common.eventtime.WatermarkOutput output) {
        }
    }
}
