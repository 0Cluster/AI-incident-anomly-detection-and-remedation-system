package com.platform.detection;

import static org.assertj.core.api.Assertions.assertThat;

import com.platform.detection.serialization.ServiceAnomalySerializationSchema;
import com.platform.detection.service.ServiceAnomaly;
import com.platform.detection.service.ServiceAnomalyConfig;
import com.platform.detection.service.ServiceMetric;
import com.platform.detection.source.ServiceMetricDeserializationSchema;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ServiceAnomalyJobTest {
    private static final CopyOnWriteArrayList<ServiceAnomaly> COLLECTED = new CopyOnWriteArrayList<>();

    @BeforeEach
    void clear() {
        COLLECTED.clear();
    }

    private static ServiceAnomalyConfig config(long cooldownMs) {
        return new ServiceAnomalyConfig(
                "localhost:9092",
                "services.metrics.v1",
                "services.anomalies.v1",
                "test-group",
                1,
                16 * 1024,
                "file:///tmp/flink-service-anomaly-test",
                30_000L,
                8,
                0.4,
                3.0,
                5,
                16,
                cooldownMs);
    }

    private static ServiceMetric metric(String instance, double value, long at) {
        return new ServiceMetric(
                "tenant-a", "host-1", "unit:worker", instance, "cpu.percent", value, at);
    }

    @Test
    void aSpikeOnOneInstanceIsEmittedOnceAndIsolated() throws Exception {
        long clock = 1_700_000_000_000L;
        List<ServiceMetric> metrics = new ArrayList<>();
        for (int index = 0; index < 12; index++) {
            metrics.add(metric("inst-1", 2.0, clock += 1_000));
            metrics.add(metric("inst-2", 2.0, clock += 1_000));
        }
        metrics.add(metric("inst-1", 90.0, clock + 1_000));
        metrics.add(metric("inst-2", 2.0, clock + 1_001));

        List<ServiceAnomaly> anomalies = run(metrics, config(0L));
        assertThat(anomalies).hasSize(1);
        ServiceAnomaly anomaly = anomalies.get(0);
        assertThat(anomaly.instanceId()).isEqualTo("inst-1");
        assertThat(anomaly.metricName()).isEqualTo("cpu.percent");
        assertThat(anomaly.severity()).isIn("warning", "critical");
        assertThat(anomaly.baseline()).isLessThan(10.0);
        assertThat(anomaly.observed()).isEqualTo(90.0);
    }

    @Test
    void theCooldownSuppressesRepeatedAlertsForTheSameSeries() throws Exception {
        long clock = 1_700_000_000_000L;
        List<ServiceMetric> metrics = new ArrayList<>();
        for (int index = 0; index < 12; index++) {
            metrics.add(metric("inst-1", 2.0, clock += 1_000));
        }
        for (int index = 0; index < 10; index++) {
            metrics.add(metric("inst-1", 90.0, clock += 1_000));
        }

        assertThat(run(metrics, config(60_000L))).hasSize(1);
        assertThat(run(metrics, config(0L))).hasSizeGreaterThan(1);
    }

    @Test
    void deserializerAcceptsAliasesAndRejectsOversizedOrInvalidSamples() throws Exception {
        ServiceMetricDeserializationSchema schema = new ServiceMetricDeserializationSchema(4_096);
        List<ServiceMetric> out = new ArrayList<>();
        Collector<ServiceMetric> collector = new Collector<>() {
            @Override
            public void collect(ServiceMetric record) {
                out.add(record);
            }

            @Override
            public void close() {
            }
        };

        schema.deserialize(record("""
                {"schema_version":1,"tenant_id":"tenant-a","host_id":"host-1",
                 "service_id":"unit:worker","instance_id":"inst-1",
                 "metric_name":"cpu_percent","value":12.5,"observed_at_unix_ms":1700000000000}
                """), collector);
        assertThat(out).hasSize(1);
        assertThat(out.get(0).metricName()).isEqualTo("cpu.percent");
        assertThat(out.get(0).value()).isEqualTo(12.5);

        out.clear();
        schema.deserialize(record("""
                {"tenant_id":"tenant-a","host_id":"host-1","service_id":"unit:worker",
                 "instance_id":"inst-1","metric_name":"shell.command","value":1,
                 "observed_at_unix_ms":1700000000000}
                """), collector);
        assertThat(out).isEmpty();

        out.clear();
        schema.deserialize(record("""
                {"tenant_id":"tenant-a","host_id":"host-1","service_id":"unit:worker",
                 "instance_id":"inst-1","metric_name":"cpu_percent","value":-1,
                 "observed_at_unix_ms":1700000000000}
                """), collector);
        assertThat(out).isEmpty();

        ServiceMetricDeserializationSchema tiny = new ServiceMetricDeserializationSchema(1_024);
        tiny.deserialize(record("x".repeat(2_048)), collector);
        assertThat(out).isEmpty();
        schema.deserialize(record("not-json"), collector);
        assertThat(out).isEmpty();
    }

    @Test
    void anomalySerializationIsBoundedJson() {
        ServiceAnomaly anomaly = new ServiceAnomaly(
                "tenant-a", "host-1", "unit:worker", "inst-1", "cpu.percent",
                90.0, 2.0, 42.0, "critical", "ewma_median_mad", 8, 1_700_000_000_000L, "svc-anomaly-v1");
        byte[] bytes = new ServiceAnomalySerializationSchema().serialize(anomaly);
        assertThat(bytes.length).isBetween(1, 4_096);
        assertThat(new String(bytes, java.nio.charset.StandardCharsets.UTF_8))
                .contains("\"tenant_id\":\"tenant-a\"")
                .contains("\"detector_version\":\"svc-anomaly-v1\"");
    }

    private static ConsumerRecord<byte[], byte[]> record(String value) {
        return new ConsumerRecord<>(
                "services.metrics.v1", 0, 0L, null, value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static List<ServiceAnomaly> run(
            List<ServiceMetric> metrics, ServiceAnomalyConfig config) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        env.setParallelism(1);
        DataStream<ServiceMetric> input = env.fromData(metrics);
        SingleOutputStreamOperator<ServiceAnomaly> anomalies =
                ServiceAnomalyJob.detect(input, config);
        anomalies.map(new MapFunction<ServiceAnomaly, ServiceAnomaly>() {
            @Override
            public ServiceAnomaly map(ServiceAnomaly value) {
                COLLECTED.add(value);
                return value;
            }
        }).print();
        env.execute("service-anomaly-test");
        return new ArrayList<>(COLLECTED);
    }
}
