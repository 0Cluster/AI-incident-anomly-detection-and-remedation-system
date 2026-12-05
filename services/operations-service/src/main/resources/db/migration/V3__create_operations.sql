-- Versioned operations metadata schema for a future MySQL-backed adapter.
-- This migration is intentionally inert in the local REST facade: the facade
-- uses an in-process store and does not claim MySQL durability.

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
  operation_id VARCHAR(128) NOT NULL,
  operation_version INT NOT NULL,
  parameter_hash CHAR(64) NOT NULL,
  playbook_version INT NOT NULL,
  state VARCHAR(32) NOT NULL,
  policy_version INT NOT NULL,
  decision_id VARCHAR(128) NULL,
  approval_id VARCHAR(128) NULL,
  grant_id VARCHAR(128) NULL,
  created_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (job_id),
  UNIQUE KEY uq_job_intent (tenant_id, host_id, agent_id, operation_id, operation_version, parameter_hash, playbook_version),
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
  sequence BIGINT NOT NULL,
  tenant_id VARCHAR(128) NOT NULL,
  job_id VARCHAR(128) NULL,
  event_type VARCHAR(64) NOT NULL,
  detail VARCHAR(500) NULL,
  recorded_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (tenant_id, sequence)
) ENGINE=InnoDB;
