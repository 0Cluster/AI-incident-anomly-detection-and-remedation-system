-- Service observability metadata (V4).
--
-- Latest-state tables plus bounded history. Raw high-frequency metric samples
-- are deliberately NOT stored here; they live in the control plane's bounded
-- ring buffers and the Prometheus sink. History rows are pruned by the
-- repository's bounded retention method.

CREATE TABLE IF NOT EXISTS managed_services (
  tenant_id VARCHAR(128) NOT NULL,
  service_id VARCHAR(256) NOT NULL,
  host_id VARCHAR(128) NOT NULL,
  kind VARCHAR(32) NOT NULL,
  display_name VARCHAR(256) NOT NULL,
  state VARCHAR(32) NOT NULL,
  created_at TIMESTAMP(3) NOT NULL,
  updated_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (tenant_id, service_id),
  KEY ix_managed_services_host (tenant_id, host_id, updated_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS service_instances (
  tenant_id VARCHAR(128) NOT NULL,
  service_id VARCHAR(256) NOT NULL,
  instance_id VARCHAR(256) NOT NULL,
  pid INT NOT NULL,
  state VARCHAR(32) NOT NULL,
  first_seen TIMESTAMP(3) NOT NULL,
  last_seen TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (tenant_id, service_id, instance_id),
  KEY ix_service_instances_last_seen (tenant_id, last_seen)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS service_discovery_events (
  event_id BIGINT NOT NULL AUTO_INCREMENT,
  tenant_id VARCHAR(128) NOT NULL,
  service_id VARCHAR(256) NOT NULL,
  instance_id VARCHAR(256) NOT NULL,
  event_type VARCHAR(32) NOT NULL,
  detail VARCHAR(512) NOT NULL,
  observed_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (event_id),
  KEY ix_discovery_events_tenant_time (tenant_id, observed_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS service_health_checks (
  tenant_id VARCHAR(128) NOT NULL,
  service_id VARCHAR(256) NOT NULL,
  check_id VARCHAR(128) NOT NULL,
  status VARCHAR(16) NOT NULL,
  consecutive_failures INT NOT NULL,
  detail VARCHAR(512) NOT NULL,
  observed_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (tenant_id, service_id, check_id),
  KEY ix_service_health_status (tenant_id, status, observed_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS service_anomaly_events (
  anomaly_id CHAR(64) NOT NULL,
  tenant_id VARCHAR(128) NOT NULL,
  service_id VARCHAR(256) NOT NULL,
  instance_id VARCHAR(256) NOT NULL,
  metric_name VARCHAR(64) NOT NULL,
  observed DOUBLE NOT NULL,
  baseline DOUBLE NOT NULL,
  score DOUBLE NOT NULL,
  severity VARCHAR(16) NOT NULL,
  method VARCHAR(64) NOT NULL,
  window_size INT NOT NULL,
  detector_version VARCHAR(32) NOT NULL,
  observed_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (anomaly_id),
  KEY ix_anomaly_events_tenant_time (tenant_id, observed_at),
  KEY ix_anomaly_events_service_time (tenant_id, service_id, observed_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS detection_rules (
  tenant_id VARCHAR(128) NOT NULL,
  rule_id VARCHAR(128) NOT NULL,
  version INT NOT NULL,
  metric_name VARCHAR(64) NOT NULL,
  threshold DOUBLE NOT NULL,
  enabled BOOLEAN NOT NULL,
  updated_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (tenant_id, rule_id, version)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS service_detector_configs (
  tenant_id VARCHAR(128) NOT NULL,
  detector_id VARCHAR(128) NOT NULL,
  version INT NOT NULL,
  window_size INT NOT NULL,
  ewma_alpha DOUBLE NOT NULL,
  mad_threshold DOUBLE NOT NULL,
  min_samples INT NOT NULL,
  cooldown_seconds INT NOT NULL,
  updated_at TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (tenant_id, detector_id, version)
) ENGINE=InnoDB;
