-- Versioned operations metadata schema for the MySQL-backed adapter.
-- The local REST facade can run in memory; when a JDBC repository is
-- configured, jobs, approvals, audit events, and the outbox row for a job are
-- written in the same transaction.

CREATE TABLE IF NOT EXISTS operations_definitions (
  operation_id VARCHAR(128) NOT NULL,
  operation_version INT NOT NULL,
  risk_class VARCHAR(2) NOT NULL,
  required_capability VARCHAR(128) NOT NULL,
  approval_required BOOLEAN NOT NULL,
  PRIMARY KEY (operation_id, operation_version)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS operation_jobs (
  job_id VARCHAR(128) NOT NULL,
  tenant_id VARCHAR(128) NOT NULL,
  host_id VARCHAR(128) NOT NULL,
  agent_id VARCHAR(128) NOT NULL,
  proposer VARCHAR(128) NOT NULL,
  operation_id VARCHAR(128) NOT NULL,
  operation_version INT NOT NULL,
  parameter_hash CHAR(64) NOT NULL,
  playbook_version INT NOT NULL,
  intent_digest CHAR(64) NOT NULL,
  state VARCHAR(32) NOT NULL,
  policy_version INT NOT NULL,
  decision_id VARCHAR(128) NULL,
  approval_id VARCHAR(128) NULL,
  grant_id VARCHAR(128) NULL,
  created_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (job_id),
  UNIQUE KEY uq_job_intent (tenant_id, intent_digest),
  KEY ix_job_tenant_state (tenant_id, state)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS operation_approvals (
  approval_id VARCHAR(128) NOT NULL,
  job_id VARCHAR(128) NOT NULL,
  proposal_digest CHAR(64) NOT NULL,
  approver VARCHAR(128) NOT NULL,
  proposer VARCHAR(128) NOT NULL,
  approved BOOLEAN NOT NULL,
  reason VARCHAR(500) NULL,
  decided_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (approval_id),
  KEY ix_approval_job (job_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS operation_audit_events (
  tenant_id VARCHAR(128) NOT NULL,
  sequence BIGINT NOT NULL,
  job_id VARCHAR(128) NULL,
  event_type VARCHAR(64) NOT NULL,
  detail VARCHAR(500) NULL,
  recorded_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (tenant_id, sequence)
) ENGINE=InnoDB;

-- Transactional outbox: a job row and its outbox row commit together, so a
-- dispatch event cannot be lost between the database and a broker.
CREATE TABLE IF NOT EXISTS operation_outbox (
  outbox_id BIGINT NOT NULL AUTO_INCREMENT,
  tenant_id VARCHAR(128) NOT NULL,
  job_id VARCHAR(128) NOT NULL,
  event_type VARCHAR(64) NOT NULL,
  dedupe_key VARCHAR(255) NOT NULL,
  payload_json JSON NOT NULL,
  created_at TIMESTAMP(3) NOT NULL,
  dispatched_at TIMESTAMP(3) NULL,
  PRIMARY KEY (outbox_id),
  UNIQUE KEY uq_outbox_dedupe (dedupe_key),
  KEY ix_outbox_pending (tenant_id, dispatched_at)
) ENGINE=InnoDB;
