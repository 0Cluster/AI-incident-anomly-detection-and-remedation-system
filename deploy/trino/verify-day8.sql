-- Day 8 Iceberg verification queries.
--
-- Run the smoke first, then replace __SNAPSHOT_ID__ with the oldest snapshot
-- ID shown by query 2. The table is append-only: every smoke run creates
-- another snapshot, so the current row count only matches the documented two
-- alerts on a clean table. A repeated run appends duplicate alert rows; the
-- historical query still returns exactly the first run's two rows.
--
-- Example:
--   trino --catalog iceberg --schema lakehouse \
--     --file deploy/trino/verify-day8.sql

-- 1. Latest committed snapshot. The checkpoint ID is the value written by the
--    Flink Iceberg committer when the snapshot was committed by a completed
--    Flink checkpoint. 9223372036854775807 indicates an end-of-input commit
--    instead of a checkpoint commit.
SELECT
    snapshot_id,
    parent_id,
    operation,
    committed_at,
    element_at(summary, 'flink.max-committed-checkpoint-id') AS flink_checkpoint_id,
    summary
FROM iceberg.lakehouse."events_summary$snapshots"
ORDER BY committed_at DESC
LIMIT 1;

-- 2. All committed snapshots, including the captured historical ID.
SELECT snapshot_id, parent_id, operation, committed_at
FROM iceberg.lakehouse."events_summary$snapshots"
ORDER BY committed_at;

-- 3. Files tracked by the current snapshot.
SELECT file_path, file_format, record_count, file_size_in_bytes
FROM iceberg.lakehouse."events_summary$files"
ORDER BY file_path;

-- 4. Current row counts and aggregates. After a repeat smoke run the row count
--    and sums double, while distinct_alert_ids stays at the fixture's two
--    deterministic alert IDs because the sink is append-only.
SELECT
    count(*) AS row_count,
    count(DISTINCT alert_id) AS distinct_alert_ids,
    sum(total_count) AS sum_total_count,
    sum(error_count) AS sum_error_count,
    min(window_start) AS min_window_start,
    max(window_end) AS max_window_end
FROM iceberg.lakehouse.events_summary;

-- 5. Current rows by rule. The fixture must produce ERROR_RATIO and ERROR_RATE,
--    each with total_count = 260, error_count = 260, ratio = 1.0 and
--    errors_per_minute = 52.0.
SELECT
    rule_id,
    count(*) AS alert_rows,
    min(total_count) AS min_total_count,
    max(total_count) AS max_total_count,
    min(error_count) AS min_error_count,
    max(error_count) AS max_error_count,
    min(error_ratio) AS min_error_ratio,
    max(error_ratio) AS max_error_ratio,
    min(errors_per_minute) AS min_errors_per_minute,
    max(errors_per_minute) AS max_errors_per_minute
FROM iceberg.lakehouse.events_summary
GROUP BY rule_id
ORDER BY rule_id;

-- 6. Historical read pinned to the oldest captured snapshot ID. This must
--    return the first smoke run's two rows even when later runs appended data.
SELECT
    count(*) AS row_count,
    sum(total_count) AS sum_total_count,
    sum(error_count) AS sum_error_count
FROM iceberg.lakehouse.events_summary
FOR VERSION AS OF __SNAPSHOT_ID__;
