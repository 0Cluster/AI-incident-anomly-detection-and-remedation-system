package com.platform.operations;

import com.platform.operations.ServiceModel.AnomalyEvent;
import com.platform.operations.ServiceModel.DetectionRule;
import com.platform.operations.ServiceModel.DetectorConfig;
import com.platform.operations.ServiceModel.DiscoveryEvent;
import com.platform.operations.ServiceModel.HealthCheck;
import com.platform.operations.ServiceModel.ManagedService;
import com.platform.operations.ServiceModel.ServiceInstance;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryServiceMetadataRepositoryTest {
    private static final Instant NOW = Instant.parse("2026-12-06T10:00:00Z");

    private static ManagedService service(String tenant, String id) {
        return new ManagedService(tenant, id, "host-1", "systemd", "Worker " + id,
                "running", NOW, NOW);
    }

    private static AnomalyEvent anomaly(String tenant, String service, String id, Instant at) {
        return new AnomalyEvent(id.repeat(64).substring(0, 64), tenant, service, "inst-1",
                "cpu.percent", 90.0, 2.0, 12.5, "critical", "ewma_median_mad", 32,
                "svc-anomaly-v1", at);
    }

    @Test
    void servicesInstancesHealthAndAnomaliesAreTenantScoped() {
        InMemoryServiceMetadataRepository repository = new InMemoryServiceMetadataRepository();
        repository.upsertService(service("tenant-a", "unit:worker"));
        repository.upsertService(service("tenant-b", "unit:other"));
        repository.upsertInstance(new ServiceInstance("tenant-a", "unit:worker", "inst-1", 42,
                "running", NOW, NOW.plusSeconds(5)));
        repository.recordHealth(new HealthCheck("tenant-a", "unit:worker", "tcp", "up", 0, "", NOW));
        repository.recordAnomaly(anomaly("tenant-a", "unit:worker", "a", NOW));
        repository.recordAnomaly(anomaly("tenant-b", "unit:worker", "b", NOW));

        assertThat(repository.services("tenant-a")).extracting(ManagedService::serviceId)
                .containsExactly("unit:worker");
        assertThat(repository.services("tenant-b")).extracting(ManagedService::serviceId)
                .containsExactly("unit:other");
        assertThat(repository.services("tenant-c")).isEmpty();

        ServiceModel.ServiceDetail detail = repository.service("tenant-a", "unit:worker");
        assertThat(detail).isNotNull();
        assertThat(detail.instances()).hasSize(1);
        assertThat(detail.health()).extracting(HealthCheck::checkId).containsExactly("tcp");
        assertThat(detail.recentAnomalies()).hasSize(1);
        assertThat(detail.recentAnomalies().get(0).tenantId()).isEqualTo("tenant-a");

        repository.upsertService(service("tenant-b", "unit:worker"));
        assertThat(repository.service("tenant-b", "unit:worker").recentAnomalies().get(0)
                .tenantId()).isEqualTo("tenant-b");
        assertThat(repository.service("tenant-a", "missing")).isNull();
        assertThat(repository.anomalies("tenant-a", "unit:worker", 10)).hasSize(1);
        assertThat(repository.anomalies("tenant-a", "unit:worker", 0)).hasSize(1);
    }

    @Test
    void upsertsKeepCreationTimeAndAdvanceLastSeen() {
        InMemoryServiceMetadataRepository repository = new InMemoryServiceMetadataRepository();
        repository.upsertService(service("tenant-a", "unit:worker"));
        Instant later = NOW.plusSeconds(60);
        repository.upsertService(new ManagedService("tenant-a", "unit:worker", "host-1",
                "systemd", "Renamed", "degraded", later, later));
        ManagedService stored = repository.services("tenant-a").get(0);
        assertThat(stored.displayName()).isEqualTo("Renamed");
        assertThat(stored.createdAt()).isEqualTo(NOW);
        assertThat(stored.updatedAt()).isEqualTo(later);

        repository.upsertInstance(new ServiceInstance("tenant-a", "unit:worker", "inst-1", 42,
                "running", NOW, NOW));
        repository.upsertInstance(new ServiceInstance("tenant-a", "unit:worker", "inst-1", 43,
                "running", NOW.plusSeconds(30), later));
        ServiceInstance instance = repository.service("tenant-a", "unit:worker").instances().get(0);
        assertThat(instance.firstSeen()).isEqualTo(NOW);
        assertThat(instance.lastSeen()).isEqualTo(later);
        assertThat(instance.pid()).isEqualTo(43);
    }

    @Test
    void historyIsBoundedAndPrunable() {
        InMemoryServiceMetadataRepository repository = new InMemoryServiceMetadataRepository();
        repository.upsertService(service("tenant-a", "unit:worker"));
        for (int index = 0; index < ServiceMetadataRepository.MAX_ANOMALIES + 10; index++) {
            repository.recordAnomaly(anomaly("tenant-a", "unit:worker",
                    String.format("%064x", index + 1), NOW.plusSeconds(index)));
        }
        assertThat(repository.anomalies("tenant-a", "unit:worker",
                ServiceMetadataRepository.MAX_QUERY_LIMIT)).hasSize(
                ServiceMetadataRepository.MAX_QUERY_LIMIT);

        for (int index = 0; index < ServiceMetadataRepository.MAX_DISCOVERY_EVENTS + 10; index++) {
            repository.recordDiscoveryEvent(new DiscoveryEvent("tenant-a", "unit:worker", "inst-1",
                    "restart", "detail", NOW.plusSeconds(index)));
        }
        // Bounded by eviction: only the window remains, and it is prunable.
        // Every anomaly is older than NOW + 10_000, so one prune call with a
        // row cap removes exactly the cap.
        int pruned = repository.pruneHistory(NOW.plusSeconds(10_000), 100);
        assertThat(pruned).isEqualTo(100);
        assertThat(repository.pruneHistory(NOW, 10)).isZero();
        assertThat(repository.pruneHistory(NOW.plusSeconds(10_000), 0)).isZero();
    }

    @Test
    void detectorConfigUsesHighestVersionAndRulesAreOrdered() {
        InMemoryServiceMetadataRepository repository = new InMemoryServiceMetadataRepository();
        repository.upsertDetectorConfig(new DetectorConfig("tenant-a", "svc", 1, 32, 0.3, 4.0,
                8, 300, NOW));
        repository.upsertDetectorConfig(new DetectorConfig("tenant-a", "svc", 2, 64, 0.4, 5.0,
                16, 600, NOW));
        repository.upsertDetectorConfig(new DetectorConfig("tenant-b", "svc", 9, 32, 0.3, 4.0,
                8, 300, NOW));
        assertThat(repository.detectorConfig("tenant-a", "svc").version()).isEqualTo(2);
        assertThat(repository.detectorConfig("tenant-a", "missing")).isNull();

        repository.upsertRule(new DetectionRule("tenant-a", "cpu-high", 2, "cpu.percent",
                80.0, true, NOW));
        repository.upsertRule(new DetectionRule("tenant-a", "cpu-high", 1, "cpu.percent",
                70.0, false, NOW));
        repository.upsertRule(new DetectionRule("tenant-b", "cpu-high", 1, "cpu.percent",
                70.0, false, NOW));
        List<DetectionRule> rules = repository.rules("tenant-a");
        assertThat(rules).extracting(DetectionRule::version).containsExactly(1, 2);
    }

    @Test
    void invalidContractsAreRejected() {
        assertThatThrownBy(() -> new ManagedService("tenant a", "svc", "host", "systemd", "x",
                "running", NOW, NOW)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new HealthCheck("tenant-a", "svc", "tcp", "broken", 0, "", NOW))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> anomaly("tenant-a", "svc", "z", NOW))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DetectorConfig("tenant-a", "svc", 1, 4, 0.3, 4.0, 2, 0, NOW))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AnomalyEvent("a".repeat(64), "tenant-a", "svc", "inst",
                "cpu.percent", 1.0, 1.0, Double.NaN, "critical", "m", 10, "v", NOW))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
