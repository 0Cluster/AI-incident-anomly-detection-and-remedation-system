package com.platform.operations;

import java.time.Instant;
import java.util.List;

/**
 * Durable boundary for service-observability metadata.
 *
 * <p>Implementations keep latest state plus bounded history. They never store
 * high-frequency raw metric samples. Queries are tenant-scoped; a tenant can
 * never observe another tenant's rows.</p>
 */
public interface ServiceMetadataRepository {
    int MAX_SERVICES = 4_096;
    int MAX_INSTANCES = 16_384;
    int MAX_DISCOVERY_EVENTS = 4_096;
    int MAX_HEALTH_CHECKS = 16_384;
    int MAX_ANOMALIES = 8_192;
    int MAX_RULES = 1_024;
    int MAX_DETECTOR_CONFIGS = 256;
    int MAX_QUERY_LIMIT = 500;

    void upsertService(ServiceModel.ManagedService service);

    void upsertInstance(ServiceModel.ServiceInstance instance);

    void recordDiscoveryEvent(ServiceModel.DiscoveryEvent event);

    void recordHealth(ServiceModel.HealthCheck check);

    void recordAnomaly(ServiceModel.AnomalyEvent anomaly);

    List<ServiceModel.ManagedService> services(String tenantId);

    /** Latest state for one service, or {@code null} when it does not exist. */
    ServiceModel.ServiceDetail service(String tenantId, String serviceId);

    List<ServiceModel.AnomalyEvent> anomalies(String tenantId, String serviceId, int limit);

    void upsertRule(ServiceModel.DetectionRule rule);

    List<ServiceModel.DetectionRule> rules(String tenantId);

    void upsertDetectorConfig(ServiceModel.DetectorConfig config);

    /** Highest-version config for the detector, or {@code null}. */
    ServiceModel.DetectorConfig detectorConfig(String tenantId, String detectorId);

    /** Delete history older than {@code before}, at most {@code maxRows} rows. */
    int pruneHistory(Instant before, int maxRows);
}
