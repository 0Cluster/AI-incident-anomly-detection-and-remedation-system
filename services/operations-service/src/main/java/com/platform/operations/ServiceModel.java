package com.platform.operations;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Versioned value contracts for durable service-observability metadata. */
public final class ServiceModel {
    private ServiceModel() {}

    public static final int MAX_ID = 256;
    public static final int MAX_TEXT = 512;
    public static final Set<String> SEVERITIES = Set.of("warning", "critical");
    public static final Set<String> HEALTH_STATUSES = Set.of("up", "down", "degraded", "unknown");

    public record ManagedService(
            String tenantId,
            String serviceId,
            String hostId,
            String kind,
            String displayName,
            String state,
            Instant createdAt,
            Instant updatedAt) {
        public ManagedService {
            requireId(tenantId, "tenant_id", 128);
            requireId(serviceId, "service_id", MAX_ID);
            requireId(hostId, "host_id", 128);
            requireId(kind, "kind", 32);
            requireText(displayName, "display_name", MAX_ID);
            requireId(state, "state", 32);
            Objects.requireNonNull(createdAt, "created_at");
            Objects.requireNonNull(updatedAt, "updated_at");
        }
    }

    public record ServiceInstance(
            String tenantId,
            String serviceId,
            String instanceId,
            int pid,
            String state,
            Instant firstSeen,
            Instant lastSeen) {
        public ServiceInstance {
            requireId(tenantId, "tenant_id", 128);
            requireId(serviceId, "service_id", MAX_ID);
            requireId(instanceId, "instance_id", MAX_ID);
            if (pid < 0) {
                throw new IllegalArgumentException("pid must be >= 0");
            }
            requireId(state, "state", 32);
            Objects.requireNonNull(firstSeen, "first_seen");
            Objects.requireNonNull(lastSeen, "last_seen");
        }
    }

    public record DiscoveryEvent(
            String tenantId,
            String serviceId,
            String instanceId,
            String eventType,
            String detail,
            Instant observedAt) {
        public DiscoveryEvent {
            requireId(tenantId, "tenant_id", 128);
            requireId(serviceId, "service_id", MAX_ID);
            requireId(instanceId, "instance_id", MAX_ID);
            requireId(eventType, "event_type", 32);
            requireText(detail, "detail", MAX_TEXT);
            Objects.requireNonNull(observedAt, "observed_at");
        }
    }

    public record HealthCheck(
            String tenantId,
            String serviceId,
            String checkId,
            String status,
            int consecutiveFailures,
            String detail,
            Instant observedAt) {
        public HealthCheck {
            requireId(tenantId, "tenant_id", 128);
            requireId(serviceId, "service_id", MAX_ID);
            requireId(checkId, "check_id", 128);
            if (!HEALTH_STATUSES.contains(status)) {
                throw new IllegalArgumentException("invalid health status");
            }
            if (consecutiveFailures < 0) {
                throw new IllegalArgumentException("consecutive_failures must be >= 0");
            }
            requireText(detail, "detail", MAX_TEXT);
            Objects.requireNonNull(observedAt, "observed_at");
        }
    }

    public record AnomalyEvent(
            String anomalyId,
            String tenantId,
            String serviceId,
            String instanceId,
            String metricName,
            double observed,
            double baseline,
            double score,
            String severity,
            String method,
            int windowSize,
            String detectorVersion,
            Instant observedAt) {
        public AnomalyEvent {
            requireHex(anomalyId, "anomaly_id", 64);
            requireId(tenantId, "tenant_id", 128);
            requireId(serviceId, "service_id", MAX_ID);
            requireId(instanceId, "instance_id", MAX_ID);
            requireId(metricName, "metric_name", 64);
            if (!Double.isFinite(observed)
                    || !Double.isFinite(baseline)
                    || !Double.isFinite(score)
                    || score < 0) {
                throw new IllegalArgumentException("anomaly values must be finite");
            }
            if (!SEVERITIES.contains(severity)) {
                throw new IllegalArgumentException("invalid severity");
            }
            requireId(method, "method", 64);
            if (windowSize < 1 || windowSize > 4_096) {
                throw new IllegalArgumentException("window_size out of bounds");
            }
            requireId(detectorVersion, "detector_version", 32);
            Objects.requireNonNull(observedAt, "observed_at");
        }
    }

    public record DetectionRule(
            String tenantId,
            String ruleId,
            int version,
            String metricName,
            double threshold,
            boolean enabled,
            Instant updatedAt) {
        public DetectionRule {
            requireId(tenantId, "tenant_id", 128);
            requireId(ruleId, "rule_id", 128);
            if (version < 1 || version > 1_000_000) {
                throw new IllegalArgumentException("version out of bounds");
            }
            requireId(metricName, "metric_name", 64);
            if (!Double.isFinite(threshold) || threshold < 0) {
                throw new IllegalArgumentException("threshold must be finite and non-negative");
            }
            Objects.requireNonNull(updatedAt, "updated_at");
        }
    }

    public record DetectorConfig(
            String tenantId,
            String detectorId,
            int version,
            int windowSize,
            double ewmaAlpha,
            double madThreshold,
            int minSamples,
            int cooldownSeconds,
            Instant updatedAt) {
        public DetectorConfig {
            requireId(tenantId, "tenant_id", 128);
            requireId(detectorId, "detector_id", 128);
            if (version < 1 || version > 1_000_000) {
                throw new IllegalArgumentException("version out of bounds");
            }
            if (windowSize < 5 || windowSize > 512) {
                throw new IllegalArgumentException("window_size out of bounds");
            }
            if (!(ewmaAlpha > 0 && ewmaAlpha <= 1)) {
                throw new IllegalArgumentException("ewma_alpha out of bounds");
            }
            if (!Double.isFinite(madThreshold) || madThreshold <= 0) {
                throw new IllegalArgumentException("mad_threshold out of bounds");
            }
            if (minSamples < 1 || minSamples > windowSize) {
                throw new IllegalArgumentException("min_samples out of bounds");
            }
            if (cooldownSeconds < 0 || cooldownSeconds > 86_400) {
                throw new IllegalArgumentException("cooldown_seconds out of bounds");
            }
            Objects.requireNonNull(updatedAt, "updated_at");
        }
    }

    public record ServiceDetail(
            ManagedService service,
            List<ServiceInstance> instances,
            List<HealthCheck> health,
            List<AnomalyEvent> recentAnomalies) {
        public ServiceDetail {
            Objects.requireNonNull(service, "service");
            instances = List.copyOf(instances);
            health = List.copyOf(health);
            recentAnomalies = List.copyOf(recentAnomalies);
        }
    }

    private static void requireId(String value, String field, int max) {
        if (value == null
                || value.isEmpty()
                || value.length() > max
                || !value.chars().allMatch(character -> (character >= 'a' && character <= 'z')
                        || (character >= 'A' && character <= 'Z')
                        || (character >= '0' && character <= '9')
                        || "._:-/".indexOf(character) >= 0)) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }

    private static void requireHex(String value, String field, int length) {
        if (value == null
                || value.length() != length
                || !value.chars().allMatch(character -> (character >= '0' && character <= '9')
                        || (character >= 'a' && character <= 'f'))) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }

    private static void requireText(String value, String field, int max) {
        if (value == null
                || value.length() > max
                || value.chars().anyMatch(character -> Character.isISOControl(character)
                        && character != '\t')) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }
}
