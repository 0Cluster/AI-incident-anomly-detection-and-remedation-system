# Operator Reconciliation Workflow

**Status:** Implemented and tested as a local CLI over the versioned control
API. It is not a deployed operator console, has no role-based access control of
its own, and does not mint approvals or retry uncertain work.

`apps/ops-console` supports four commands:

```text
pending     --tenant T                    list created jobs
plan        --tenant T                    list dispatch plans with grant envelopes
job         --tenant T --job J             read one durable job state
reconcile   --tenant T --job J --resolution R --reason S --now N
```

The bearer token comes from `CONTROL_API_TOKEN`, never from a flag or tool
argument. TLS material (`--ca --cert --key`) is optional for loopback use and
should always be supplied in a deployment. Every response is redacted before
display.

Allowed resolutions are `confirmed_delivered`, `unknown_outcome`, and
`cancelled`. There is no requeue command. A job that is not yet `dispatched`
cannot be reconciled; the API returns an error and the console exits non-zero.

Tests cover bounded argument parsing, pending/plan/job inspection, rejection of
premature reconciliation, and a successful uncertain-send resolution after a
failed dispatch. Full workspace suite: **210 passed, 0 failed**.

Remaining: operator authentication/roles, an audit sink, a web UI, and a host
outcome probe that could suggest a resolution instead of requiring an operator
to choose one.
