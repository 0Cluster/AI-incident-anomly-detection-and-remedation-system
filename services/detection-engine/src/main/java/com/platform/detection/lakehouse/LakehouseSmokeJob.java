package com.platform.detection.lakehouse;

import com.platform.detection.DetectionJob;
import com.platform.detection.config.DetectionConfig;
import com.platform.detection.model.Event;
import com.platform.detection.model.IncidentAlert;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Bounded, deterministic integration smoke for the Iceberg sink.
 *
 * <p>It uses the real Day 7 event-time aggregation and alert contract, but
 * replaces the Kafka source with a fixture that emits one deterministic batch
 * and then stays idle. The source stays open, like the production Kafka source,
 * so the job cannot finish before a checkpoint. The fixture produces exactly
 * two alerts for a five-minute window. The main thread waits for a snapshot
 * whose summary contains a real Flink checkpoint ID, then cancels the job. This
 * class is not used by the production job.</p>
 */
public final class LakehouseSmokeJob {

    private static final Logger LOG = LoggerFactory.getLogger(LakehouseSmokeJob.class);

    private static final long CHECKPOINT_INTERVAL_MS = 2_000L;
    private static final long CHECKPOINT_WAIT_MS = 30_000L;

    private LakehouseSmokeJob() {
    }

    public static void main(String[] args) throws Exception {
        DetectionConfig detectionConfig = DetectionConfig.fromEnvironment();
        LakehouseConfig lakehouseConfig = LakehouseConfig.fromEnvironment();
        Table table = LakehouseTable.ensureTable(lakehouseConfig);
        Snapshot previousSnapshot = table.currentSnapshot();
        long previousSnapshotId = previousSnapshot == null ? -1L : previousSnapshot.snapshotId();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.getConfig().setAutoWatermarkInterval(200L);

        Configuration configuration = new Configuration();
        configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        configuration.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                stringValue(System.getenv(), "DETECTION_CHECKPOINT_STORAGE",
                        "file:///tmp/day8-iceberg-smoke-checkpoints"));
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        env.configure(configuration);

        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointingConsistencyMode(CheckpointingMode.EXACTLY_ONCE);
        checkpointConfig.setCheckpointTimeout(60_000L);
        checkpointConfig.setMinPauseBetweenCheckpoints(0L);
        checkpointConfig.setMaxConcurrentCheckpoints(1);
        checkpointConfig.setTolerableCheckpointFailureNumber(0);
        checkpointConfig.setExternalizedCheckpointRetention(
                org.apache.flink.configuration.ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        WatermarkStrategy<Event> watermarks = WatermarkStrategy
                .<Event>forBoundedOutOfOrderness(
                        Duration.ofMillis(detectionConfig.watermarkOutOfOrdernessMs()))
                .withTimestampAssigner((event, previousTimestamp) -> event.getEventTimeMillis());

        DataStream<Event> parsed = env.addSource(new BoundedThenIdleSource())
                .assignTimestampsAndWatermarks(watermarks)
                .name("idle-after-fixture Day 8 smoke events")
                .uid("idle-after-fixture-day8-smoke-events");

        SingleOutputStreamOperator<IncidentAlert> alerts =
                DetectionJob.aggregateAlerts(parsed, detectionConfig);

        LakehouseSink.append(alerts, lakehouseConfig, table)
                .name("smoke alerts -> lakehouse.events_summary")
                .uid("smoke-alerts-to-lakehouse");

        JobClient jobClient = env.executeAsync("day8-iceberg-smoke");

        Table committed = null;
        Snapshot snapshot = null;
        long deadline = System.currentTimeMillis() + CHECKPOINT_WAIT_MS;
        while (System.currentTimeMillis() < deadline) {
            JobStatus status = jobClient.getJobStatus().get();
            if (status == JobStatus.FAILED
                    || status == JobStatus.CANCELED
                    || status == JobStatus.FINISHED) {
                throw new IllegalStateException(
                        "Smoke job terminated before a checkpoint-committed snapshot: "
                                + status);
            }

            Table candidateTable = LakehouseTable.loadTable(lakehouseConfig);
            Snapshot candidate = candidateTable.currentSnapshot();
            if (candidate != null && candidate.snapshotId() != previousSnapshotId) {
                String checkpointId = candidate.summary()
                        .get("flink.max-committed-checkpoint-id");
                if (checkpointId != null
                        && !Long.toString(Long.MAX_VALUE).equals(checkpointId)) {
                    committed = candidateTable;
                    snapshot = candidate;
                    break;
                }
            }
            Thread.sleep(1_000L);
        }

        jobClient.cancel().get();
        if (snapshot == null) {
            throw new IllegalStateException(
                    "Smoke job produced no checkpoint-committed Iceberg snapshot within "
                            + CHECKPOINT_WAIT_MS + " ms");
        }

        String checkpointId = snapshot.summary().get("flink.max-committed-checkpoint-id");
        String addedRecords = snapshot.summary().get("added-records");
        String totalRecords = snapshot.summary().get("total-records");
        String totalDataFiles = snapshot.summary().get("total-data-files");
        LOG.info("Day 8 smoke committed: table={} location={} snapshotId={} "
                        + "checkpointId={} addedRecords={} totalRecords={} totalDataFiles={}",
                committed.name(),
                committed.location(),
                snapshot.snapshotId(),
                checkpointId,
                addedRecords,
                totalRecords,
                totalDataFiles);

        System.out.println("DAY8_SMOKE_TABLE=" + committed.name());
        System.out.println("DAY8_SMOKE_LOCATION=" + committed.location());
        System.out.println("DAY8_SMOKE_SNAPSHOT_ID=" + snapshot.snapshotId());
        System.out.println("DAY8_SMOKE_CHECKPOINT_ID=" + checkpointId);
        System.out.println("DAY8_SMOKE_ADDED_RECORDS=" + addedRecords);
        System.out.println("DAY8_SMOKE_TOTAL_RECORDS=" + totalRecords);
        System.out.println("DAY8_SMOKE_TOTAL_DATA_FILES=" + totalDataFiles);
        System.out.println("DAY8_SMOKE_EXPECTED_WINDOW="
                + LakehouseSmokeFixture.WINDOW_START + "/"
                + LakehouseSmokeFixture.WINDOW_END);
        System.out.println("DAY8_SMOKE_EXPECTED_ROWS=2");
    }

    private static String stringValue(
            java.util.Map<String, String> environment, String name, String defaultValue) {
        String raw = environment.get(name);
        return raw == null || raw.isBlank() ? defaultValue : raw.trim();
    }
}
