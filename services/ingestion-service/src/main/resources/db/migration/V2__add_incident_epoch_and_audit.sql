-- Day 4 fencing and transactional audit.
--
-- epoch is a monotonically increasing ownership/fencing token. It is supplied
-- by the trusted caller that currently owns the incident; this schema stores and
-- enforces it but does not provide a distributed lease issuer. version remains
-- the independent optimistic-concurrency token for one incident revision.
--
-- Existing Day 3 rows receive safe defaults: epoch 0 and an empty title. New
-- writes always supply a non-blank title.

ALTER TABLE incidents
    ADD COLUMN title VARCHAR(255) NOT NULL DEFAULT '' AFTER status,
    ADD COLUMN epoch BIGINT     NOT NULL DEFAULT 0  AFTER version,
    ADD CONSTRAINT chk_incidents_epoch CHECK (epoch >= 0);

-- The audit row is inserted in the same InnoDB transaction as a successful
-- fenced update. If the update is rejected or the audit insert fails, the
-- transaction is rolled back and neither change survives. The only index is
-- the one required by the foreign key; no speculative audit search index is
-- added before a query exists.
CREATE TABLE incident_audit_logs (
    audit_id       BIGINT       NOT NULL AUTO_INCREMENT,
    incident_id    VARCHAR(128) NOT NULL,
    operation      VARCHAR(32)  NOT NULL,
    fencing_epoch  BIGINT       NOT NULL,
    from_version   BIGINT       NOT NULL,
    to_version     BIGINT       NOT NULL,
    new_status     VARCHAR(32)  NOT NULL,
    new_title      VARCHAR(255) NOT NULL,
    recorded_at    DATETIME(6)  NOT NULL,
    PRIMARY KEY (audit_id),
    KEY idx_incident_audit_incident (incident_id),
    CONSTRAINT fk_incident_audit_incident
        FOREIGN KEY (incident_id) REFERENCES incidents (incident_id)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_0900_ai_ci;
