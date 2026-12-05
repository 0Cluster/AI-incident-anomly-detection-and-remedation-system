# Database Entity Relationship Diagram

**Status:** Reflects the migrations in the repository. The operations tables are used only by the optional JDBC adapter; the in-memory repository remains the default.

## 1. Incident and ingestion domain

`services/ingestion-service/src/main/resources/db/migration/V1`–`V2`:

```mermaid
erDiagram
    events {
        VARCHAR event_id PK
        VARCHAR event_type
        DATETIME event_timestamp
        VARCHAR source
        JSON payload
        DATETIME ingested_at
    }
    incidents {
        VARCHAR incident_id PK
        VARCHAR service_name
        VARCHAR status
        VARCHAR title
        BIGINT version
        BIGINT epoch
        DATETIME created_at
        DATETIME updated_at
    }
    incident_audit_logs {
        BIGINT audit_id PK
        VARCHAR incident_id FK
        VARCHAR operation
        BIGINT fencing_epoch
        BIGINT from_version
        BIGINT to_version
        VARCHAR new_status
        VARCHAR new_title
        DATETIME recorded_at
    }
    incidents ||--o{ incident_audit_logs : "audited by"
```

Notes:

- `events` has no tenant column; tenant scoping is enforced above the table.
- `incidents.epoch` is a fencing token supplied by an external owner, not a lease issuer.
- The audit row commits in the same transaction as a fenced incident update.

## 2. Operations domain

`services/operations-service/src/main/resources/db/migration/V3`:

```mermaid
erDiagram
    operations_definitions {
        VARCHAR operation_id PK
        INT operation_version PK
        VARCHAR risk_class
        VARCHAR required_capability
        BOOLEAN approval_required
    }
    operation_jobs {
        VARCHAR job_id PK
        VARCHAR tenant_id
        VARCHAR host_id
        VARCHAR agent_id
        VARCHAR proposer
        VARCHAR operation_id
        INT operation_version
        CHAR parameter_hash
        INT playbook_version
        CHAR intent_digest
        VARCHAR state
        INT policy_version
        VARCHAR decision_id
        VARCHAR approval_id
        VARCHAR grant_id
        DATETIME created_at
    }
    operation_approvals {
        VARCHAR approval_id PK
        VARCHAR job_id FK
        CHAR proposal_digest
        VARCHAR approver
        VARCHAR proposer
        BOOLEAN approved
        VARCHAR reason
        DATETIME decided_at
    }
    operation_audit_events {
        VARCHAR tenant_id PK
        BIGINT sequence PK
        VARCHAR job_id
        VARCHAR event_type
        VARCHAR detail
        DATETIME recorded_at
    }
    operation_outbox {
        BIGINT outbox_id PK
        VARCHAR tenant_id
        VARCHAR job_id
        VARCHAR event_type
        VARCHAR dedupe_key UK
        JSON payload_json
        DATETIME created_at
        DATETIME dispatched_at
    }
    operation_jobs ||--o{ operation_approvals : "decided by"
    operation_jobs ||--o{ operation_outbox : "emits"
```

Notes:

- `(tenant_id, intent_digest)` is unique: resubmitting the same intent returns the existing job and never mints a second grant.
- A job row, its audit events, and its outbox event are inserted in one transaction; the relay marks `dispatched_at` only after a broker ack.
- The approval table stores the digest it approved, so a changed request invalidates it.
- No private key, raw enrollment token, or execution-grant secret is stored in any of these tables. `grant_id` is an opaque reference in this facade.
- `operation_audit_events` is keyed by tenant and a per-tenant sequence; the JDBC adapter computes the next sequence inside the same transaction. The HTTP facade serializes writes, so no concurrent sequence race is exercised.

## 3. Not implemented

The master specification also lists `tenants`, `infrastructure_hosts`, `agents`,
`agent_certificates`, `agent_capabilities`, `agent_enrollment_tokens`,
`playbooks`, `playbook_versions`, `job_attempts`, `job_results`, `job_events`,
`policies`, `policy_bindings`, `policy_decisions`, `approval_requests`,
`approval_decisions`, `execution_grants`, and `audit_events` as MySQL entities.

In this repository:

- hosts, agents, enrollment hashes, sessions, authorizations, and jobs exist in the Rust durable JSONL control store, not MySQL;
- playbooks are an in-memory signed Rust registry;
- policies, approvals, decisions, and grants are in-memory Rust/Java structures;
- only the operations facade's jobs, approvals, audit, and outbox exist in MySQL.

Moving the Rust control store and the remaining entities into MySQL is not implemented.
