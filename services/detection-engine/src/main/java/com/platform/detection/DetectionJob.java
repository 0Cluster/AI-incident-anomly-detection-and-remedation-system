package com.platform.detection;

import com.platform.detection.config.DetectionConfig;
import com.platform.detection.lakehouse.LakehouseConfig;
import com.platform.detection.lakehouse.LakehouseSink;
import com.platform.detection.lakehouse.LakehouseTable;
import com.platform.detection.model.Event;
import com.platform.detection.model.GroupingKey;
import com.platform.detection.model.IncidentAlert;
import com.platform.detection.model.InvalidEvent;
import com.platform.detection.model.RawKafkaEvent;
import com.platform.detection.serialization.IncidentAlertSerializationSchema;
import com.platform.detection.serialization.InvalidEventDlqSerializationSchema;
import com.platform.detection.serialization.LateEventEncoder;
import com.platform.detection.source.EventParseFunction;
import com.platform.detection.source.RawKafkaEventDeserializationSchema;
import com.platform.detection.time.EventTimeWatermarks;
import com.platform.detection.window.AnomalyWindowFunction;
import com.platform.detection.window.WindowCountAggregate;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.util.OutputTag;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.iceberg.Table;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.Properties;

/**
 * Day 8 stateful anomaly detection job. The existing alert stream is published
 * to Kafka and appended to the Iceberg {@code lakehouse.events_summary} table.
 * Every operator has an explicit uid/name so checkpointed state can be resumed.
 */
public final class DetectionJob {

    private static final Logger LOG = LoggerFactory.getLogger(DetectionJob.class);

    public static final OutputTag<Event> LATE_EVENTS_TAG =
            new OutputTag<>("late-events", TypeInformation.of(Event.class));

    private DetectionJob() {
    }

    public static void main(String[] args) throws Exception {
        DetectionConfig config = DetectionConfig.fromEnvironment();
        LakehouseConfig lakehouseConfig = LakehouseConfig.fromEnvironment();
        Table table = LakehouseTable.ensureTable(lakehouseConfig);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        configure(env, config, lakehouseConfig, table);
        env.execute("day8-anomaly-detection");
    }

    public static void configure(
            StreamExecutionEnvironment env,
            DetectionConfig config,
            LakehouseConfig lakehouseConfig,
            Table table) {
        Objects.requireNonNull(env, "env must not be null");
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(lakehouseConfig, "lakehouseConfig must not be null");
        Objects.requireNonNull(table, "table must not be null");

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
        env.getConfig().setAutoWatermarkInterval(config.watermarkIntervalMs());
        env.enableCheckpointing(config.checkpointIntervalMs(), CheckpointingMode.EXACTLY_ONCE);

        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointingConsistencyMode(CheckpointingMode.EXACTLY_ONCE);
        checkpointConfig.setCheckpointTimeout(config.checkpointTimeoutMs());
        checkpointConfig.setMinPauseBetweenCheckpoints(config.minPauseBetweenCheckpointsMs());
        checkpointConfig.setMaxConcurrentCheckpoints(config.maxConcurrentCheckpoints());
        checkpointConfig.setTolerableCheckpointFailureNumber(config.tolerableCheckpointFailures());
        checkpointConfig.setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        KafkaSource<RawKafkaEvent> source = KafkaSource.<RawKafkaEvent>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setTopics(config.sourceTopic())
                .setGroupId(config.consumerGroupId())
                .setClientIdPrefix("detection-engine")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(
                        OffsetResetStrategy.EARLIEST))
                .setDeserializer(new RawKafkaEventDeserializationSchema(config.maxEventBytes()))
                .setProperty("isolation.level", "read_committed")
                .build();

        WatermarkStrategy<RawKafkaEvent> watermarkStrategy =
                EventTimeWatermarks.strategy(config);

        SingleOutputStreamOperator<Event> parsed = env.fromSource(
                        source,
                        watermarkStrategy,
                        "events.raw.v1 source")
                .setParallelism(config.sourceParallelism())
                .process(new EventParseFunction(
                        config.maxEventBytes(),
                        config.maxPayloadBytes(),
                        config.maxPayloadDepth()))
                .name("validate events.raw.v1")
                .uid("validate-events-raw-v1");

        parsed.getSideOutput(EventParseFunction.INVALID_TAG)
                .sinkTo(createDlqSink(config))
                .name("invalid events -> events.dlq.v1")
                .uid("invalid-events-to-dlq");

        // Normalized events are a separate contract from the alert stream:
        // every validated event is projected once with a stable event-id key.
        parsed.sinkTo(createNormalizedSink(config))
                .name("validated events -> events.normalized.v1")
                .uid("validated-events-to-normalized");

        SingleOutputStreamOperator<IncidentAlert> alerts = aggregateAlerts(parsed, config);

        alerts.getSideOutput(LATE_EVENTS_TAG)
                .sinkTo(createLateFileSink(config))
                .name("late events -> local file sink")
                .uid("late-events-to-local-file");

        alerts.sinkTo(createIncidentSink(config))
                .name("anomaly alerts -> incidents.v1")
                .uid("anomaly-alerts-to-incidents");

        LakehouseSink.append(alerts, lakehouseConfig, table)
                .name("anomaly alerts -> lakehouse.events_summary")
                .uid("anomaly-alerts-to-lakehouse");

        LOG.info("detection job configured: bootstrapServers={} sourceTopic={} incidentsTopic={} "
                        + "dlqTopic={} checkpointStorage={} sinkGuarantee={} "
                        + "watermarkOutOfOrdernessMs={} sourceIdlenessMs={} parallelism={} "
                        + "lakehouse={}.{} location={}",
                config.kafkaBootstrapServers(),
                config.sourceTopic(),
                config.incidentsTopic(),
                config.dlqTopic(),
                config.checkpointStorage(),
                config.sinkGuarantee(),
                config.watermarkOutOfOrdernessMs(),
                config.sourceIdlenessMs(),
                config.sourceParallelism(),
                lakehouseConfig.namespace(),
                lakehouseConfig.table(),
                table.location());
    }

    /**
     * The event-time aggregation is shared by the Kafka production job and the
     * bounded Iceberg smoke fixture so the fixture exercises the real alert
     * contract rather than a hand-built row.
     */
    public static SingleOutputStreamOperator<IncidentAlert> aggregateAlerts(
            DataStream<Event> parsed, DetectionConfig config) {
        Objects.requireNonNull(parsed, "parsed must not be null");
        Objects.requireNonNull(config, "config must not be null");
        return parsed
                .keyBy(event -> event.groupingKey())
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
                .allowedLateness(Duration.ZERO)
                .sideOutputLateData(LATE_EVENTS_TAG)
                .aggregate(
                        new WindowCountAggregate(),
                        new AnomalyWindowFunction(
                                config.errorRatioThreshold(),
                                config.errorsPerMinuteThreshold()))
                .name("five-minute event-time anomaly windows")
                .uid("five-minute-anomaly-windows");
    }

    /** Bounded at-least-once sink for the normalized event contract. */
    public static KafkaSink<Event> createNormalizedSink(DetectionConfig config) {
        return KafkaSink.<Event>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setRecordSerializer(
                        new com.platform.detection.serialization.NormalizedEventSerializationSchema(
                                config.normalizedTopic()))
                .setDeliveryGuarantee(org.apache.flink.connector.base.DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    public static KafkaSink<IncidentAlert> createIncidentSink(DetectionConfig config) {
        org.apache.flink.connector.kafka.sink.KafkaSinkBuilder<IncidentAlert> builder =
                KafkaSink.<IncidentAlert>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setRecordSerializer(new IncidentAlertSerializationSchema(config.incidentsTopic()));
        if (config.exactlyOnceSink()) {
            builder.setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                    .setTransactionalIdPrefix(config.transactionalIdPrefix())
                    .setProperty("transaction.timeout.ms",
                            Long.toString(config.transactionTimeoutMs()))
                    .setProperty("enable.idempotence", "true")
                    .setProperty("acks", "all");
        } else {
            builder.setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                    .setProperty("enable.idempotence", "true")
                    .setProperty("acks", "all");
        }
        return builder.build();
    }

    public static KafkaSink<InvalidEvent> createDlqSink(DetectionConfig config) {
        return KafkaSink.<InvalidEvent>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setRecordSerializer(new InvalidEventDlqSerializationSchema(config.dlqTopic()))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProperty("enable.idempotence", "true")
                .setProperty("acks", "all")
                .build();
    }

    public static FileSink<Event> createLateFileSink(DetectionConfig config) {
        return FileSink.<Event>forRowFormat(
                        new Path(config.lateOutputPath()),
                        new LateEventEncoder())
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .build();
    }
}
