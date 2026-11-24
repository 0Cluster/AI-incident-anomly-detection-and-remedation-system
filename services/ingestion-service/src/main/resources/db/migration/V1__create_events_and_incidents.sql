-- Day 3 durable state. Flyway owns this schema; the application runs migrate()
-- before opening the HTTP listener. Both tables are InnoDB so single-statement
-- writes are atomic and transactions roll back cleanly.
--
-- Timestamps are DATETIME(6), stored and read as UTC. The ingestion JDBC URL
-- and the MySQL container both use UTC.

CREATE TABLE events (
    event_id        VARCHAR(128) NOT NULL,
    event_type      VARCHAR(128) NOT NULL,
    event_timestamp DATETIME(6)  NOT NULL,
    source          VARCHAR(128) NOT NULL,
    payload         JSON         NOT NULL,
    ingested_at     DATETIME(6)  NOT NULL,
    PRIMARY KEY (event_id)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_0900_ai_ci;

CREATE TABLE incidents (
    incident_id  VARCHAR(128) NOT NULL,
    service_name VARCHAR(128) NOT NULL,
    status       VARCHAR(32)  NOT NULL,
    version      BIGINT       NOT NULL DEFAULT 0,
    created_at   DATETIME(6)  NOT NULL,
    updated_at   DATETIME(6)  NOT NULL,
    PRIMARY KEY (incident_id),
    KEY idx_incidents_service_created (service_name, created_at),
    CONSTRAINT chk_incidents_version CHECK (version >= 0)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_0900_ai_ci;

-- No incident_events or audit_logs yet: the current Day 3 contract has no
-- relationship or audit query. Add them only when incident correlation/F2
-- defines the relationship and transaction that need them.
