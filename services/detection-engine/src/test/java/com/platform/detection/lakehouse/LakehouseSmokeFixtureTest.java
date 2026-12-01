package com.platform.detection.lakehouse;

import com.platform.detection.DetectionJob;
import com.platform.detection.config.DetectionConfig;
import com.platform.detection.model.Event;
import com.platform.detection.model.IncidentAlert;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class LakehouseSmokeFixtureTest {

    private static final CopyOnWriteArrayList<IncidentAlert> ALERTS =
            new CopyOnWriteArrayList<>();

    @BeforeEach
    void clear() {
        ALERTS.clear();
    }

    @Test
    void boundedFixtureProducesTheTwoDocumentedAlerts() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        env.setParallelism(1);

        List<Event> events = LakehouseSmokeFixture.events();
        DataStream<Event> input = env.fromData(events)
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner(
                                (event, previousTimestamp) -> event.getEventTimeMillis()));

        DetectionConfig config = DetectionConfig.fromEnvironment(Map.of());
        SingleOutputStreamOperator<IncidentAlert> alerts =
                DetectionJob.aggregateAlerts(input, config);
        alerts.map(new CollectAlertMapFunction()).print();

        env.execute("day8-bounded-fixture-test");

        assertThat(ALERTS).hasSize(2);
        Map<String, IncidentAlert> byRule = ALERTS.stream().collect(
                Collectors.toMap(IncidentAlert::getRuleId, Function.identity()));
        assertThat(byRule).containsOnlyKeys("ERROR_RATIO", "ERROR_RATE");

        for (IncidentAlert alert : byRule.values()) {
            assertThat(alert.getWindowStart()).isEqualTo(LakehouseSmokeFixture.WINDOW_START);
            assertThat(alert.getWindowEnd()).isEqualTo(LakehouseSmokeFixture.WINDOW_END);
            assertThat(alert.getSource()).isEqualTo(LakehouseSmokeFixture.SOURCE);
            assertThat(alert.getEventType()).isEqualTo(LakehouseSmokeFixture.EVENT_TYPE);
            assertThat(alert.getTotalCount()).isEqualTo(LakehouseSmokeFixture.TOTAL_COUNT);
            assertThat(alert.getErrorCount()).isEqualTo(LakehouseSmokeFixture.ERROR_COUNT);
            assertThat(alert.getErrorRatio()).isEqualTo(LakehouseSmokeFixture.ERROR_RATIO);
            assertThat(alert.getErrorsPerMinute())
                    .isEqualTo(LakehouseSmokeFixture.ERRORS_PER_MINUTE);
        }
        assertThat(ALERTS.get(0).getAlertId()).isNotEqualTo(ALERTS.get(1).getAlertId());
    }

    private static final class CollectAlertMapFunction
            implements MapFunction<IncidentAlert, IncidentAlert> {

        private static final long serialVersionUID = 1L;

        @Override
        public IncidentAlert map(IncidentAlert value) {
            ALERTS.add(value);
            return value;
        }
    }
}
