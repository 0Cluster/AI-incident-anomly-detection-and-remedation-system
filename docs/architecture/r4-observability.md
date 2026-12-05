# R4 — Bounded, Redacted Telemetry and Load/Failure Tests

**Status:** Implemented and tested as local libraries. This is not
OpenTelemetry, Langfuse, or a deployed logging pipeline. No hosted backend,
external exporter, distributed trace context, sampling policy, or production
performance target exists.

## 1. Recorder

`agent-observability::Recorder` is a cloneable handle to a bounded in-memory
event log and counter map:

```text
Event { sequence, timestamp, category, outcome, code, fields }
categories: control | api | gateway | dispatch | pki
outcomes:   accepted | denied | failed | uncertain | reconciled
```

Rules:

- every field map is passed through `agent-redaction` before storage;
- the default ring holds 1,000 events and drops the oldest;
- a serialized event above 64 KiB is refused whole;
- counters are per `category:outcome`;
- `export_jsonl` returns the retained events as redacted JSON Lines.

`Debug` on `Recorder` reports capacity and event count only. The oversized-input
marker from `agent-redaction` means a large string is replaced wholesale rather
than partially scanned.

## 2. Gateway integration

`McpGateway::with_recorder` attaches the recorder. Only method-level telemetry
is emitted: tool name, duration, and a result code. Tool arguments and results
are **not** written to the event, so a secret in a tool call cannot enter the
telemetry path. `initialize` and `ping` are not recorded.

## 3. Tests

```text
agent-observability   3 tests
agent-mcp             4 tests (1 new: telemetry)
Full workspace      206 passed, 0 failed
```

Coverage:

- secrets in an event's fields are redacted before export;
- a deterministic 200-event synthetic load fills a 32-event ring, drops 168,
  and yields exact counters and sequence bounds;
- an oversized wide object is refused, while a large string is replaced by the
  redactor's marker;
- gateway calls emit accepted/denied counters and export no secret from tool
  arguments.

These are deterministic library tests, not a benchmark or a fault-injection
harness.

## 4. Explicitly not implemented

- OpenTelemetry SDK, OTLP exporters, spans, or trace propagation;
- Langfuse or any hosted evaluation/observability service;
- durable log files, log rotation, or off-process shipping;
- automatic redaction policy updates, entropy detection, or DLP;
- per-tenant telemetry isolation or access control;
- throughput, latency, disk-growth, crash-injection, or long-running tests;
- live Kafka/MySQL/host diagnostics or hosted LLM/judge calls.

The Java ingestion/AI stack was not changed in this increment.
