# Day 8 — Append-Only Iceberg Sink and Trino Verification

## Scope

Day 8 adds the smallest lakehouse vertical slice on top of the Day 7 alert
stream. The existing `IncidentAlert` output is appended to an Apache Iceberg
table in MinIO through the local Iceberg REST catalog. Trino reads the table and
verifies snapshots, data files, row counts, aggregates, and one historical
snapshot.

The increment is deliberately narrow:

- no primary key, equality fields, upsert, merge, or deduplication;
- no new catalog service; the REST catalog is the local
  `apache/iceberg-rest-fixture` server;
- no Paimon, Fluss, Qdrant, AI, or Rust work;
- no snapshot expiration, orphan-file deletion, or destructive volume cleanup;
- no claim of end-to-end exactly-once.

## Data path

```text
Day 7 Kafka source / smoke fixture
        |
        v
DetectionJob.aggregateAlerts(...)
        |
        v
IncidentAlertRowDataMapper  ->  RowData
        |
        v
IcebergSink.forRowData(...)  (append-only, DistributionMode.NONE)
        |
        v
REST catalog  ->  MinIO S3 warehouse  ->  Iceberg table
        |
        v
Trino 476 read-only verification
```

`DetectionJob` still writes the same alerts to `incidents.v1` and the late-event
file sink. The Iceberg sink is an additional branch; Day 7 detection semantics
are unchanged. The `aggregateAlerts` method is shared with the smoke job so the
smoke exercises the real event-time aggregation and alert contract.

## Table contract

`LakehouseTable` defines one table:

```text
catalog:     lakehouse
namespace:   lakehouse
table:       events_summary
warehouse:   s3://lakehouse/warehouse
format:      Iceberg table format v2
files:       Avro
partition:   day(window_start)
```

| Column | Iceberg type | Source |
|---|---|---|
| `schema_version` | `int` | `IncidentAlert.schemaVersion` |
| `alert_id` | `string` | stable alert identity |
| `rule_id` | `string` | `ERROR_RATIO` or `ERROR_RATE` |
| `window_start` | `timestamptz` | ISO-8601 instant, UTC |
| `window_end` | `timestamptz` | ISO-8601 instant, UTC |
| `source` | `string` | event source |
| `event_type` | `string` | event type |
| `total_count` | `long` | window total |
| `error_count` | `long` | window errors |
| `error_ratio` | `double` | error count / total count |
| `errors_per_minute` | `double` | error count / five minutes |

Table properties:

| Property | Value |
|---|---|
| `format-version` | `2` |
| `write.format.default` | `avro` |
| `write.target-file-size-bytes` | `67108864` |
| `commit.retry.num-retries` | `4` |

The table is append-oriented. `IcebergSink` is configured with
`DistributionMode.NONE`, a configurable `writeParallelism` (default `1`), and no
equality fields. Every committed checkpoint adds a snapshot and new data files.
Re-running the smoke appends duplicate alert rows; the table does not deduplicate
by `alert_id`. `LakehouseTable.ensureTable` validates the exact column
count/order and types, the single day partition, and
`write.format.default=avro`; an existing Parquet table fails with a clear setup
error instead of falling into the Hadoop-dependent writer.

### Why Avro instead of Parquet

The stock `flink:2.0.0-scala_2.12-java21` image has no Hadoop classes. Iceberg
`1.11.0` still constructs `org.apache.hadoop.conf.Configuration` for Parquet
writes even when using `S3FileIO`. Avro avoids that dependency, remains a normal
Iceberg data file, and is readable by Trino. This is a local-runtime constraint,
not a claim that Avro is the preferred production format. A later increment can
add the Hadoop/Parquet runtime and switch the table format.

## Catalog and object store

| Component | Local implementation | Limits |
|---|---|---|
| Object store | `alpine/minio:RELEASE.2025-10-15T17-29-55Z`, bucket `lakehouse` | 384 MiB / 0.5 CPU |
| Catalog | `apache/iceberg-rest-fixture:1.10.1` in a small custom image with a writable SQLite catalog directory | 512 MiB / 0.75 CPU |
| Query engine | `trinodb/trino:476`, catalog `iceberg`, schema `lakehouse` | 1536 MiB / 1.5 CPU |
| Flink client/runtime | Iceberg `1.11.0`, `iceberg-flink-runtime-2.0`, `iceberg-aws-bundle` | smoke JVM `-Xmx1536m` |

MinIO is path-style S3 at `http://127.0.0.1:9000`. The REST catalog is at
`http://127.0.0.1:8181` and stores its pointer database in the
`capstone-iceberg-catalog` volume. The warehouse is
`s3://lakehouse/warehouse`.

The REST catalog server is `1.10.1`; the client/runtime is `1.11.0`. The
`1.11.0` fixture image was not available in this environment. The operations
used by this slice (namespace/table create/load, commit, snapshot and file
metadata) worked across that pair. This is not a supported production version
matrix and should be aligned before treating the catalog as a long-lived service.

`LakehouseConfig` reads all endpoints and credentials from the environment.
`toString()` redacts the S3 access key and secret; catalog properties are never
logged. The local MinIO root identity is also used as the S3 identity, so the
credentials are local-development secrets only.

## Checkpoint commit behavior

The Iceberg sink commits on a completed Flink checkpoint. Iceberg writes
`flink.max-committed-checkpoint-id` into the snapshot summary:

- a real checkpoint ID means the snapshot was committed by that checkpoint;
- `9223372036854775807` is the end-of-input sentinel, not a checkpoint commit.

The bounded smoke source emits the fixture once and then stays idle, mirroring
the production Kafka source. The smoke main thread waits for a **newer** snapshot
whose summary has a real checkpoint ID, then cancels the job. The source staying
open prevents a bounded job from finishing and committing at end-of-input before
a checkpoint can run.

This verifies the sink's checkpoint-driven commit path in the smoke. It does
**not** verify an end-to-end Kafka-source-to-Iceberg exactly-once pipeline:
the smoke source is a fixture, and Kafka transactions still cover only the Kafka
sink. No end-to-end exactly-once claim is made.

## Deterministic fixture

`LakehouseSmokeFixture` produces:

- 260 `payment.failed` events from `2026-01-01T00:00:00Z` through
  `2026-01-01T00:04:19Z`;
- one `payment.succeeded` event at `2026-01-01T00:05:10Z` to advance the
  five-second watermark past the window end.

The five-minute window `[00:00:00, 00:05:00)` produces two alerts:

| Rule | total_count | error_count | error_ratio | errors_per_minute |
|---|---:|---:|---:|---:|
| `ERROR_RATIO` | 260 | 260 | 1.0 | 52.0 |
| `ERROR_RATE` | 260 | 260 | 1.0 | 52.0 |

The fixture is deterministic. The unit tests use a local Flink test
environment; they do not require Kafka, MySQL, Redis, MinIO, Trino, or a running
Flink cluster.

## Verification evidence (2026-12-01)

Environment: Java 21.0.12.1, Maven 3.10.0, Flink 2.0.0, Iceberg 1.11.0,
REST fixture 1.10.1, Trino 476, MinIO `RELEASE.2025-10-15T17-29-55Z`.

### Build and tests

```text
mvn clean verify
ingestion-service: 168 tests, 0 failures, 0 errors, 17 skipped
detection-engine:   31 tests, 0 failures, 0 errors, 0 skipped
BUILD SUCCESS
```

The shaded detection jar is
`services/detection-engine/target/detection-engine-0.1.0-SNAPSHOT.jar`
(about 170 MiB). Its manifest main class is
`com.platform.detection.DetectionJob`. It contains the Iceberg runtime, REST
catalog, `S3FileIO`, and AWS SDK classes. Flink core/table API artifacts are
provided by the Flink image and excluded from the shaded jar; Kafka connector
and RocksDB classes are bundled.

### Bounded live smoke

`scripts/day8-lakehouse-smoke.sh` started MinIO and the REST catalog, ensured the
namespace/table, ran the real Day 7 aggregation in a local Flink MiniCluster,
and stopped after a checkpoint-committed snapshot.

The table already contained one earlier end-of-input snapshot from the first
bounded run:

| Snapshot | Parent | Commit | Checkpoint ID | Added records | Total records | Files |
|---|---|---|---|---:|---:|---:|
| `4773087280978265476` | — | end-of-input | `9223372036854775807` | 2 | 2 | 1 |
| `4327753570220745749` | `4773087280978265476` | checkpoint `1` | `1` | 2 | 4 | 2 |

The first snapshot is **not** checkpoint evidence; it is retained as an example
of the end-of-input commit sentinel and append-only history. The second snapshot
is the verified checkpoint commit. The current table has four rows because the
fixture ran twice; `count(DISTINCT alert_id)` is `2`, not `4`.

### Trino verification

`scripts/day8-trino-verify.sh` passed all checks:

```text
PASS: 2 snapshot(s), all append operations
PASS: latest snapshot 4327753570220745749 was committed by Flink checkpoint 1
PASS: 2 data file(s), 4 records tracked by the current snapshot
PASS: current rows=4 distinct_alerts=2 total_count=1040 error_count=1040
PASS: file record_count sum=4 matches current rows=4
PASS: ERROR_RATIO=2 ERROR_RATE=2 total=260 errors=260 ratio=1.0 rate=52.0
PASS: historical rows=2 total_count=520 error_count=520
```

`$files` showed two Avro files, each with two records and 1748 bytes. The
historical query pinned the oldest snapshot `4773087280978265476` and returned
exactly the first run's two rows. The SQL form is in
[deploy/trino/verify-day8.sql](../../deploy/trino/verify-day8.sql); it uses
`FOR VERSION AS OF <snapshot-id>` and the `$snapshots` / `$files` metadata
tables.

For a clean table, the first smoke run produces two rows and 520/520 totals.
The verification script's defaults expect that clean state. For an append-only
repeat run, set the expected values explicitly, for example:

```bash
DAY8_EXPECTED_ROWS=4 \
DAY8_EXPECTED_DISTINCT=2 \
DAY8_EXPECTED_TOTAL=1040 \
DAY8_EXPECTED_ERRORS=1040 \
DAY8_EXPECTED_RULE_ROWS=2 \
scripts/day8-trino-verify.sh
```

The historical expectations remain two rows / 520 / 520 unless the oldest
snapshot is different.

## Reproduce

```bash
cp .env.example .env
# Replace the local-only placeholder credentials. Do not commit .env.
scripts/day8-lakehouse-smoke.sh
scripts/day8-trino-verify.sh
```

The smoke script starts only MinIO and the REST catalog by default, builds the
detection module, writes a temporary checkpoint directory under `/tmp`, and
runs the local MiniCluster with `-Xmx1536m`. The verify script starts Trino and
runs read-only checks. `DAY8_TABLE` selects another table; the default is
`events_summary`.

Useful overrides:

| Variable | Default | Purpose |
|---|---|---|
| `DAY8_TABLE` | `events_summary` | smoke/verification table |
| `DAY8_CHECKPOINT_DIR` | `mktemp -d /tmp/day8-iceberg-checkpoints.XXXXXX` | local checkpoint storage |
| `DAY8_SMOKE_LOG` | `/tmp/day8-iceberg-smoke.log` | smoke output |
| `DAY8_EXPECTED_ROWS` | `2` | current row count |
| `DAY8_EXPECTED_DISTINCT` | same as rows | distinct alert IDs |
| `DAY8_EXPECTED_TOTAL` | `520` | current sum of `total_count` |
| `DAY8_EXPECTED_ERRORS` | `520` | current sum of `error_count` |
| `DAY8_EXPECTED_RULE_ROWS` | `1` | rows per rule |
| `DAY8_EXPECTED_HISTORICAL_ROWS` | `2` | oldest snapshot rows |
| `DAY8_EXPECTED_HISTORICAL_TOTAL` | `520` | oldest snapshot total |
| `DAY8_EXPECTED_HISTORICAL_ERRORS` | `520` | oldest snapshot errors |

## Cleanup

Stop the lake services while keeping the named volumes:

```bash
docker compose --profile lake down
```

Do **not** use `docker compose down -v`, `docker volume prune`, or snapshot
expiration unless the data is intentionally being discarded. The local MinIO
data, REST catalog SQLite pointer, and Flink state volume are retained for
inspection. The smoke checkpoint directory under `/tmp` is disposable.

## Known limitations

- Append-only means repeated fixture runs duplicate rows and double the sums.
  There is no primary key, upsert, equality field, or deduplication.
- No snapshot expiration or orphan-file deletion. Old snapshots and files remain.
- The smoke source is a fixture, not Kafka. End-to-end Kafka-source-to-Iceberg
  exactly-once behavior has not been verified.
- The REST catalog server is 1.10.1 while the client/runtime is 1.11.0. The used
  operations worked, but this is not a supported production version matrix.
- Avro is used because the stock Flink image lacks Hadoop classes; Parquet was
  not verified in this environment.
- Trino verification is read-only and bounded to this fixture. No query
  performance, concurrency, or scale benchmark was run.
- Single host, single MinIO, single REST catalog, single Trino coordinator, no
  HA, replication, TLS, or authentication. The MinIO root credentials are local
  development secrets.
- The production Compose Flink profile was not run as an end-to-end
  Kafka -> Flink -> Iceberg -> Trino smoke; the bounded MiniCluster smoke is the
  verified path for this increment.
