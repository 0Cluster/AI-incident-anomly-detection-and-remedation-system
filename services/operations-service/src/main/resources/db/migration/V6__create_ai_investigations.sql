-- V6: bounded records of AI investigations requested for an incident.
-- The AI result is stored as a bounded JSON document; no credentials or
-- prompts are stored. incident_id is not a foreign key because incidents are
-- owned by the ingestion service's schema.

CREATE TABLE IF NOT EXISTS ai_investigations (
  tenant_id VARCHAR(128) NOT NULL,
  incident_id VARCHAR(128) NOT NULL,
  status VARCHAR(32) NOT NULL,
  root_cause VARCHAR(32) NOT NULL,
  summary_json JSON NOT NULL,
  trace_id VARCHAR(64) NULL,
  requested_by VARCHAR(128) NOT NULL,
  created_at TIMESTAMP(3) NOT NULL,
  updated_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (tenant_id, incident_id),
  KEY ix_ai_investigations_status (tenant_id, status, created_at)
) ENGINE=InnoDB;
