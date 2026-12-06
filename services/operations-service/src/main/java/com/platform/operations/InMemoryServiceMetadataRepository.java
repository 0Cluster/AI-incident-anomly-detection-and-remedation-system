package com.platform.operations;

import com.platform.operations.ServiceModel.AnomalyEvent;
import com.platform.operations.ServiceModel.DetectionRule;
import com.platform.operations.ServiceModel.DetectorConfig;
import com.platform.operations.ServiceModel.DiscoveryEvent;
import com.platform.operations.ServiceModel.HealthCheck;
import com.platform.operations.ServiceModel.ManagedService;
import com.platform.operations.ServiceModel.ServiceDetail;
import com.platform.operations.ServiceModel.ServiceInstance;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * Bounded in-memory adapter. Every map evicts its oldest entry at the bound;
 * anomalies and discovery events are history, services/instances/health are
 * latest state.
 */
public final class InMemoryServiceMetadataRepository implements ServiceMetadataRepository {
    private final LinkedHashMap<String, ManagedService> services = new LinkedHashMap<>();
    private final LinkedHashMap<String, ServiceInstance> instances = new LinkedHashMap<>();
    private final LinkedHashMap<String, DiscoveryEvent> discovery = new LinkedHashMap<>();
    private final LinkedHashMap<String, HealthCheck> health = new LinkedHashMap<>();
    private final LinkedHashMap<String, AnomalyEvent> anomalies = new LinkedHashMap<>();
    private final LinkedHashMap<String, DetectionRule> rules = new LinkedHashMap<>();
    private final LinkedHashMap<String, DetectorConfig> configs = new LinkedHashMap<>();

    @Override
    public void upsertService(ManagedService service) {
        put(services, key(service.tenantId(), service.serviceId()), service, MAX_SERVICES,
                (existing, incoming) -> new ManagedService(
                        incoming.tenantId(),
                        incoming.serviceId(),
                        incoming.hostId(),
                        incoming.kind(),
                        incoming.displayName(),
                        incoming.state(),
                        existing == null ? incoming.createdAt() : existing.createdAt(),
                        incoming.updatedAt()));
    }

    @Override
    public void upsertInstance(ServiceInstance instance) {
        put(instances, key(instance.tenantId(), instance.serviceId(), instance.instanceId()),
                instance, MAX_INSTANCES,
                (existing, incoming) -> new ServiceInstance(
                        incoming.tenantId(),
                        incoming.serviceId(),
                        incoming.instanceId(),
                        incoming.pid(),
                        incoming.state(),
                        existing == null ? incoming.firstSeen() : existing.firstSeen(),
                        incoming.lastSeen()));
    }

    @Override
    public void recordDiscoveryEvent(DiscoveryEvent event) {
        put(discovery, key(event.tenantId(), event.serviceId(), event.instanceId(),
                event.eventType(), event.observedAt().toString()), event, MAX_DISCOVERY_EVENTS,
                (existing, incoming) -> incoming);
    }

    @Override
    public void recordHealth(HealthCheck check) {
        put(health, key(check.tenantId(), check.serviceId(), check.checkId()), check,
                MAX_HEALTH_CHECKS, (existing, incoming) -> incoming);
    }

    @Override
    public void recordAnomaly(AnomalyEvent anomaly) {
        put(anomalies, anomaly.anomalyId(), anomaly, MAX_ANOMALIES,
                (existing, incoming) -> incoming);
    }

    @Override
    public List<ManagedService> services(String tenantId) {
        return services.values().stream()
                .filter(service -> service.tenantId().equals(tenantId))
                .sorted(Comparator.comparing(ManagedService::serviceId))
                .toList();
    }

    @Override
    public ServiceDetail service(String tenantId, String serviceId) {
        ManagedService service = services.get(key(tenantId, serviceId));
        if (service == null) {
            return null;
        }
        List<ServiceInstance> serviceInstances = instances.values().stream()
                .filter(instance -> instance.tenantId().equals(tenantId)
                        && instance.serviceId().equals(serviceId))
                .sorted(Comparator.comparing(ServiceInstance::instanceId))
                .toList();
        List<HealthCheck> checks = health.values().stream()
                .filter(check -> check.tenantId().equals(tenantId)
                        && check.serviceId().equals(serviceId))
                .sorted(Comparator.comparing(HealthCheck::checkId))
                .toList();
        return new ServiceDetail(service, serviceInstances, checks,
                anomalies(tenantId, serviceId, 20));
    }

    @Override
    public List<AnomalyEvent> anomalies(String tenantId, String serviceId, int limit) {
        int bounded = Math.max(1, Math.min(limit, MAX_QUERY_LIMIT));
        return anomalies.values().stream()
                .filter(anomaly -> anomaly.tenantId().equals(tenantId)
                        && anomaly.serviceId().equals(serviceId))
                .sorted(Comparator.comparing(AnomalyEvent::observedAt).reversed())
                .limit(bounded)
                .toList();
    }

    @Override
    public void upsertRule(DetectionRule rule) {
        put(rules, key(rule.tenantId(), rule.ruleId(), Integer.toString(rule.version())), rule,
                MAX_RULES, (existing, incoming) -> incoming);
    }

    @Override
    public List<DetectionRule> rules(String tenantId) {
        return rules.values().stream()
                .filter(rule -> rule.tenantId().equals(tenantId))
                .sorted(Comparator.comparing(DetectionRule::ruleId)
                        .thenComparingInt(DetectionRule::version))
                .toList();
    }

    @Override
    public void upsertDetectorConfig(DetectorConfig config) {
        put(configs, key(config.tenantId(), config.detectorId(),
                        Integer.toString(config.version())), config, MAX_DETECTOR_CONFIGS,
                (existing, incoming) -> incoming);
    }

    @Override
    public DetectorConfig detectorConfig(String tenantId, String detectorId) {
        return configs.values().stream()
                .filter(config -> config.tenantId().equals(tenantId)
                        && config.detectorId().equals(detectorId))
                .max(Comparator.comparingInt(DetectorConfig::version))
                .orElse(null);
    }

    @Override
    public int pruneHistory(Instant before, int maxRows) {
        if (before == null || maxRows < 1) {
            return 0;
        }
        int limit = Math.min(maxRows, MAX_QUERY_LIMIT);
        int removed = 0;
        removed += prune(discovery, event -> event.observedAt().isBefore(before), limit - removed);
        removed += prune(anomalies, anomaly -> anomaly.observedAt().isBefore(before), limit - removed);
        return removed;
    }

    private static <T> int prune(
            LinkedHashMap<String, T> map,
            java.util.function.Predicate<T> stale,
            int remaining) {
        if (remaining <= 0) {
            return 0;
        }
        int removed = 0;
        var iterator = map.entrySet().iterator();
        while (iterator.hasNext() && removed < remaining) {
            if (stale.test(iterator.next().getValue())) {
                iterator.remove();
                removed++;
            }
        }
        return removed;
    }

    private static <T> void put(
            LinkedHashMap<String, T> map,
            String key,
            T value,
            int bound,
            java.util.function.BiFunction<T, T, T> merge) {
        T existing = map.remove(key);
        map.put(key, merge.apply(existing, value));
        while (map.size() > bound) {
            var iterator = map.keySet().iterator();
            if (iterator.hasNext()) {
                iterator.next();
                iterator.remove();
            }
        }
    }

    private static String key(String... parts) {
        return String.join("\u001f", parts);
    }

    /** Diagnostics only; never contains values. */
    public List<String> sizes() {
        List<String> result = new ArrayList<>();
        result.add("services=" + services.size());
        result.add("instances=" + instances.size());
        result.add("discovery=" + discovery.size());
        result.add("health=" + health.size());
        result.add("anomalies=" + anomalies.size());
        result.add("rules=" + rules.size());
        result.add("configs=" + configs.size());
        return result;
    }
}
