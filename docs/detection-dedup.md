# Detection deduplication scope and evaluation dataset

## Alert identity

`AlertIdentity.create(rule, source, eventType, windowStart, windowEnd)` builds:

```text
alert-<sha256 hex of the canonical lines>
incident-alert/v1
<rule name>
<length>:<source>
<length>:<eventType>
<windowStartMillis>
<windowEndMillis>
```

Length-prefixing prevents `"ab" + "c"` from colliding with `"a" + "bc"`.

## What is deduplicated

Two alerts are the same alert when **all** of these match:

- rule (`ERROR_RATIO` or `ERROR_RATE`);
- `source`;
- `eventType`;
- exact event-time window start and end.

This holds across producer retries, Flink restarts, and replays: the ID is a
pure function of the alert content, not of processing time or attempt number.
Downstream consumers should treat `alertId` as the idempotency key for incident
creation.

## What is NOT deduplicated

- **Tenant.** The current event contract has no tenant field, and
  `GroupingKey` is `(source, eventType)`. Two tenants emitting the same source
  and event type in the same window would produce the same alert ID. A
  multi-tenant deployment must add the tenant to both the grouping key and the
  alert identity before relying on this.
- **Host or agent.** The event contract has no host field either; per-host
  alerts for the same source/event type/window collapse into one.
- **Nearby windows.** Adjacent tumbling windows are distinct alerts even for a
  continuing condition.
- **Duplicate events inside a window.** The window aggregates counts; it does
  not deduplicate individual events by `eventId`.

The Kafka sink uses exactly-once transactions within a checkpoint, but a
consumer that is not transactional can still see duplicates after a failure;
the stable ID is the documented dedupe key for that case.

## Evaluation dataset

`services/detection-engine/src/test/resources/evaluation/error-rule-dataset.json`
is a hand-labelled set of `(totalCount, errorCount)` windows for the two
deterministic error rules. Each case has an id and the expected rule set.

`AnomalyRulesEvaluationTest` validates the dataset (bounds, unique ids, known
labels), evaluates every case, requires an exact label match, and reports
per-rule precision/recall plus the aggregate confusion counts (`tp/fp/fn`).

Current result: 12 cases, 7 true positives, 0 false positives, 0 false
negatives. The dataset is small and hand-labelled: a perfect score is a
regression guard, not evidence of production detection quality. Extend it with
real incidents before drawing quality conclusions.
