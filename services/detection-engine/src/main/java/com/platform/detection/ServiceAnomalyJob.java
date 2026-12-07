package com.platform.detection;

import com.platform.detection.serialization.ServiceAnomalySerializationSchema;
import com.platform.detection.service.ServiceAnomaly;
import com.platform.detection.service.ServiceAnomalyConfig;
import com.platform.detection.service.ServiceAnomalyProcessFunction;
import com.platform.detection.service.ServiceMetric;
import com.platform.detection.source.ServiceMetricDeserializationSchema;
import java.time.Duration;
import java.util.Objects;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Flink 2.0 service-metric anomaly job.
 *
 * <p>Reads bounded flat metric samples from {@code services.metrics.v1},
 * isolates detector state by tenant/host/service/instance/metric, and emits
 * evidence-carrying anomalies to {@code services.anomalies.v1}. It does not
 * create incidents directly; incident creation belongs to a downstream
 * idempotent consumer so this job stays a pure detector.</p>
 */
public final class ServiceAnomalyJob {
    private static final Logger LOG = LoggerFactory.getLogger(ServiceAnomalyJob.class);

    private ServiceAnomalyJob() {
    }

    public static void main(String[] args) throws Exception {
        ServiceAnomalyConfig config = ServiceAnomalyConfig.fromEnvironment();
        config = loadDurableRules(config);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        configure(env, config, env.fromSource(
                kafkaSource(config),
                WatermarkStrategy.noWatermarks(),
                "services.metrics.v1 source"));
        env.execute("service-anomaly-detection");
    }

    /**
     * Optionally load the detector snapshot from the durable rule table. The
     * database URL, tenant and detector id are explicit; a missing or invalid
     * rule keeps the bounded environment defaults. No connection is opened
     * unless {@code DETECTION_RULE_DB_URL} is configured.
     */
    static ServiceAnomalyConfig loadDurableRules(ServiceAnomalyConfig config) {
        String url = System.getenv("DETECTION_RULE_DB_URL");
        String tenant = System.getenv("DETECTION_RULE_TENANT_ID");
        String detector = System.getenv("DETECTION_RULE_DETECTOR_ID");
        if (url == null || url.isBlank() || tenant == null || tenant.isBlank()
                || detector == null || detector.isBlank()) {
            return config;
        }
        var properties = new java.util.Properties();
        properties.setProperty("user", System.getenv().getOrDefault("DETECTION_RULE_DB_USER", ""));
        properties.setProperty("password",
                System.getenv().getOrDefault("DETECTION_RULE_DB_PASSWORD", ""));
        properties.setProperty("connectTimeout", "3000");
        try (java.sql.Connection connection = java.sql.DriverManager.getConnection(
                url.trim(), properties)) {
            var rows = com.platform.detection.rules.DetectionRuleStore.load(
                    connection, tenant.trim(), detector.trim());
            var rules = com.platform.detection.rules.DetectionRuleStore.resolve(
                    tenant.trim(), detector.trim(), rows, config.maxSeries());
            if (rules != null) {
                LOG.info("loaded durable detector rules: tenant={} detector={} version={}",
                        tenant, detector, rules.version());
                return config.withRules(rules);
            }
            LOG.warn("no valid durable detector rules; using environment defaults");
        } catch (Exception error) {
            LOG.warn("durable rule load failed; using environment defaults: {}",
                    error.toString());
        }
        return config;
    }

    public static KafkaSource<ServiceMetric> kafkaSource(ServiceAnomalyConfig config) {
        return KafkaSource.<ServiceMetric>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setTopics(config.sourceTopic())
                .setGroupId(config.consumerGroupId())
                .setClientIdPrefix("service-anomaly")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new ServiceMetricDeserializationSchema(config.maxEventBytes()))
                .setProperty("isolation.level", "read_committed")
                .build();
    }

    /** Attach the detector to a stream and emit anomalies to Kafka. */
    public static void configure(
            StreamExecutionEnvironment env,
            ServiceAnomalyConfig config,
            DataStream<ServiceMetric> metrics) {
        Objects.requireNonNull(env, "env");
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(metrics, "metrics");

        Configuration configuration = new Configuration();
        configuration.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
        configuration.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
        configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        configuration.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, config.checkpointStorage());
        configuration.set(CheckpointingOptions.CHECKPOINTING_INTERVAL,
                Duration.ofMillis(config.checkpointIntervalMs()));
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY,
                Duration.ofSeconds(10));
        env.configure(configuration);
        env.setParallelism(config.sourceParallelism());
        env.enableCheckpointing(config.checkpointIntervalMs(), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        SingleOutputStreamOperator<ServiceAnomaly> anomalies = detect(metrics, config);
        anomalies.sinkTo(kafkaSink(config))
                .name("service anomalies -> services.anomalies.v1")
                .uid("service-anomalies-to-kafka");

        LOG.info("service anomaly job configured: bootstrapServers={} sourceTopic={} "
                        + "sinkTopic={} parallelism={} window={} threshold={} cooldownMs={}",
                config.kafkaBootstrapServers(), config.sourceTopic(), config.sinkTopic(),
                config.sourceParallelism(), config.windowSize(), config.madThreshold(),
                config.cooldownMs());
    }

    /** Detector operator, exposed so a local fixture can collect its output. */
    public static SingleOutputStreamOperator<ServiceAnomaly> detect(
            DataStream<ServiceMetric> metrics, ServiceAnomalyConfig config) {
        return metrics
                .keyBy(ServiceMetric::seriesKey)
                .process(new ServiceAnomalyProcessFunction(
                        config.detectorConfig(), config.cooldownMs()))
                .name("keyed service anomaly detector")
                .uid("keyed-service-anomaly-detector")
                .setParallelism(config.sourceParallelism());
    }

    public static KafkaSink<ServiceAnomaly> kafkaSink(ServiceAnomalyConfig config) {
        return KafkaSink.<ServiceAnomaly>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setRecordSerializer(
                        new org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchemaBuilder<ServiceAnomaly>()
                                .setTopic(config.sinkTopic())
                                .setValueSerializationSchema(
                                        new ServiceAnomalySerializationSchema())
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
