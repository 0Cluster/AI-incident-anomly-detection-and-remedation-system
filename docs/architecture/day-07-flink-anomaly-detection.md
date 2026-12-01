# Day 7 — Flink 2.0 Stateful Anomaly Detection Engine

## Scope

Day 7 adds `services/detection-engine/`, a Flink 2.0.0 DataStream job. It consumes
`events.raw.v1`, validates the existing event contract, assigns event time from the
`timestamp` field, applies a five-second bounded-out-of-orderness watermark, groups
by the actual event fields `(source, eventType)`, runs a five-minute tumbling
event-time window with an incremental count aggregate, evaluates two distinct
anomaly rules, and publishes structured alerts to `incidents.v1`.

The job uses `EmbeddedRocksDBStateBackend` with incremental checkpointing and
checkpoint storage on the shared Compose volume `capstone-flink-state`. It does not
add MySQL, Redis, an AI layer, or a separate Kafka cluster.

## Actual contract findings

- `events.raw.v1` values are JSON objects with exactly `eventId`, `eventType`,
  `timestamp`, `source`, and `payload`.
- `timestamp` is an ISO-8601 instant string. The detector converts it to epoch
  milliseconds and rejects numeric seconds/milliseconds.
- There is no `service_name`, severity, or error field in the event schema. The
  grouping key is therefore `(source, eventType)`.
- The only repository-observed failure convention is an `eventType` ending in
  `.failed` (for example `payment.failed`). The detector treats that suffix as
  an error. This is documented as a contract gap, not a pre-existing field.
- There was no `incidents.v1` topic or schema. This increment defines
  `schemaVersion=1` for `IncidentAlert` and documents it as a proposal.
- There is no late-data/DLQ contract for valid-but-late records. Too-late records
  go to a configurable local file sink. Invalid raw records reuse the existing
  `events.dlq.v1` envelope.

## Anomaly rules

- `ERROR_RATIO`: `errorCount / totalCount > 0.15`, with `totalCount > 0`.
  `150 / 1000` does not pass; `151 / 1000` does.
- `ERROR_RATE`: `errorCount / 5.0 >= 50.0`, where the denominator is the
  five-minute tumbling window duration. `249` errors in five minutes does not
  pass; `250` does. A burst of 50 errors in ten seconds is not by itself a
  five-minute average of 50 errors/minute.

Both rules may fire for the same window and produce separate alerts.

## Watermark, idleness, and late data

- `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5))`.
- Timestamp assigner returns epoch milliseconds from `timestamp`.
- Source idleness defaults to 30 seconds and is disabled when set to `0`.
- Allowed lateness is zero. Records whose timestamp is before the current
  watermark are emitted on the `late-events` side output and written to
  `DETECTION_LATE_OUTPUT_PATH` (default `file:///tmp/detection-late-events`).

## Checkpointing

- `EmbeddedRocksDBStateBackend(true)` enables incremental RocksDB snapshots.
- Checkpoint interval defaults to 30 seconds, timeout 120 seconds, minimum pause
  5 seconds, one concurrent checkpoint, three tolerable failures.
- Checkpoint storage defaults to `file:///tmp/detection-checkpoints`; Compose uses
  `file:///opt/flink/state/checkpoints` on `capstone-flink-state`.
- Externalized checkpoints are retained on cancellation.

Checkpoint storage is a single local/shared volume. It survives container and
job restarts on the same host, but it is not replicated, multi-AZ, or HA.

## Kafka sink guarantee

- `incidents.v1` uses `DeliveryGuarantee.EXACTLY_ONCE` by default, with a
  unique `transactionalIdPrefix` and `transaction.timeout.ms` (default 300000
  ms) greater than the checkpoint interval.
- `events.dlq.v1` uses `AT_LEAST_ONCE`.
- Kafka transactions cover Kafka output only. They do not make MySQL or Redis
  exactly-once.

## Compose

The `flink` profile starts Kafka plus one JobManager and one TaskManager. Kafka
also gained an `INTERNAL` listener on `kafka:29092` so Flink containers can reach
the broker while host clients keep using `127.0.0.1:9092`.

Job submission example:

```sh
docker exec capstone-flink-jobmanager flink run -d \
  /opt/flink/usrlib/detection-engine-0.1.0-SNAPSHOT.jar
```

Restore example:

```sh
docker exec capstone-flink-jobmanager flink run -d \
  -s file:///opt/flink/state/checkpoints/<job-id>/chk-<n> \
  /opt/flink/usrlib/detection-engine-0.1.0-SNAPSHOT.jar
```

## Tests

Unit tests cover timestamp extraction, invalid timestamp policy, normal/error
counting, both threshold boundaries, event-time window assignment, late side
output, watermark idleness, alert serialization, DLQ serialization, configuration,
and alert identity. They do not require Compose.

Live smoke on 2026-11-30 used `events.raw.day7.v1`, `incidents.v1`, and
`events.dlq.v1`; the job produced an `ERROR_RATIO` alert, routed malformed
input to the DLQ with Base64 payload, routed a late event to the local file sink,
completed checkpoints, and restored successfully from `chk-12`. Observed runtime
memory was roughly 445 MiB for the JobManager and 584 MiB for the TaskManager.

## Known limitations

- Grouping uses `(source, eventType)` because the event schema has no
  `service_name`.
- Error classification uses the `.failed` suffix because there is no severity
  field.
- `incidents.v1` is a newly proposed schema, not an established contract.
- No retry re-drive, delay scheduler, or second Flink job.
- No end-to-end exactly-once across MySQL or Redis.
- Single-node, single-broker, single-TaskManager local deployment.

## Day 8 follow-on

Day 8 keeps this alert contract and adds an append-only Iceberg sink alongside
the Kafka and late-event sinks. The sink commits on Flink checkpoints and is
verified with Trino; see
[Day 8 — Append-Only Iceberg Sink and Trino Verification](day-08-iceberg-lakehouse.md).