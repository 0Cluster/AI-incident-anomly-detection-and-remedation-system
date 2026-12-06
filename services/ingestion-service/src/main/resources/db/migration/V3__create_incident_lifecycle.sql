-- V3: tenant-scoped incident lifecycle, idempotent creation, and evidence timeline.
-- Existing rows receive safe defaults; no secret or raw evidence is stored.

ALTER TABLE incidents
    ADD COLUMN tenant_id VARCHAR(128) NOT NULL DEFAULT 'legacy' AFTER incident_id,
    ADD COLUMN severity VARCHAR(16) NOT NULL DEFAULT 'SEV3' AFTER status,
    ADD COLUMN owner_id VARCHAR(128) NULL AFTER severity,
    ADD COLUMN dedupe_key VARCHAR(128) NULL AFTER owner_id,
    ADD COLUMN evidence_ref VARCHAR(256) NULL AFTER dedupe_key,
    ADD COLUMN resolved_at DATETIME(6) NULL AFTER updated_at,
    ADD KEY idx_incidents_tenant_status (tenant_id, status, created_at),
    ADD UNIQUE KEY uq_incidents_tenant_dedupe (tenant_id, dedupe_key);

CREATE TABLE incident_events (
    event_id BIGINT NOT NULL AUTO_INCREMENT,
    tenant_id VARCHAR(128) NOT NULL,
    incident_id VARCHAR(128) NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    actor VARCHAR(128) NOT NULL,
    from_status VARCHAR(32) NULL,
    to_status VARCHAR(32) NOT NULL,
    version BIGINT NOT NULL,
    evidence_ref VARCHAR(256) NULL,
    recorded_at DATETIME(6) NOT NULL,
    PRIMARY KEY (event_id),
    KEY idx_incident_events_tenant_incident (tenant_id, incident_id, recorded_at),
    CONSTRAINT fk_incident_events_incident
        FOREIGN KEY (incident_id) REFERENCES incidents (incident_id)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_0900_ai_ci;
