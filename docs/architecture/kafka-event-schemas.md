# Kafka Topics and Event Schemas

**Status:** Documents what is implemented. Planned topics from the master specification are marked as not implemented.

## 1. Versioning rules

- A topic name ends in `.vN`. A breaking payload change creates a new topic; it does not mutate the old one.
- Additive fields are allowed within a version. Consumers must ignore unknown fields.
- Payloads are bounded UTF-8 JSON. The ingestion producer and consumer enforce a byte ceiling; the outbox relay only carries already-bounded records.
- A partition key is chosen for ordering, not for uniqueness. Consumers must not assume global order.
- No claim of exactly-once delivery is made anywhere. Each topic below states its guarantee.

## 2. Implemented topics

| Topic | Producer | Consumer | Key | Guarantee |
|---|---|---|---|---|
| `events.raw.v1` | Ingestion HTTP API | Ingestion consumer, detection engine | `source` (per-source ordering) | At-least-once. HTTP 202 means queued, not durably processed. `events.event_id` makes re-insertion idempotent. |
| `events.retry.v1` | Ingestion consumer | Ingestion retry path | original event key | At-least-once; retry topics are transport contracts, not database tables. |
| `events.dlq.v1` | Ingestion consumer | Operator/manual | original event key | Dead-letter handoff; a commit failure after handoff can duplicate it. `x-handoff-id` is the application identity. |
| `incidents.v1` | Flink detection engine | Incident management | `source:event_type` | At-least-once alert emission; incident writes are idempotent by alert identity. |
| `jobs.requested.v1` | Operations outbox relay | (none implemented) | outbox id | At-least-once from the outbox. Consumers must dedupe on the key. |
| `operations.audit.v1` | Operations outbox relay | (none implemented) | outbox id | At-least-once from the outbox. Audit rows are append-only in MySQL first. |

The outbox relay reads `operation_outbox` rows in primary-key order and marks a row dispatched only after the broker acknowledges it. A crash between ack and mark republishes the row; the stable key is the dedupe identity.

## 3. Outbox payloads

`jobs.requested.v1` (`event_type = job.authorized`):

```json
{
  "job_id": "job-...",
  "tenant_id": "tenant-a",
  "state": "AUTHORIZED",
  "grant_id": "grant-..."
}
```

`operations.audit.v1` (`event_type = audit.<audit type>`):

```json
{
  "sequence": 3,
  "tenant_id": "tenant-a",
  "job_id": "job-...",
  "type": "approval_decision",
  "detail": "approved:operator-1",
  "at": "2026-12-06T00:00:00Z"
}
```

Neither payload contains an enrollment token, private key, execution grant, approval secret, diagnostic output, or LLM prompt. The signed grant itself is delivered over the mTLS assignment stream, not Kafka.

## 4. Planned but NOT implemented

| Topic | State |
|---|---|
| `events.normalized.v1` | Not implemented as a separate topic; normalization happens in the Flink job. |
| `incidents.updated.v1` | Not implemented. |
| `jobs.completed.v1` | Not implemented. Job results currently travel over the agent transport and are recorded in the control store. |

## 5. Operational notes

- The development broker is a single-node KRaft broker with three default partitions and replication factor one (`compose.yaml`, profile `kafka`).
- Retention is 24 hours / 512 MiB in development; production retention is not designed here.
- Topic creation in development relies on broker auto-creation; production must create topics explicitly with reviewed partition counts and retention.
