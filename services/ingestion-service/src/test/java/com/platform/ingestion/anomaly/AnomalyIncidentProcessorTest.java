package com.platform.ingestion.anomaly;

import com.platform.ingestion.persistence.EpochRegistrationResult;
import com.platform.ingestion.persistence.Incident;
import com.platform.ingestion.persistence.IncidentWriter;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class AnomalyIncidentProcessorTest {

    private static final class FakeWriter implements IncidentWriter {
        final Map<String, Incident> incidents = new LinkedHashMap<>();
        int creates;
        RuntimeException failure;

        @Override
        public Incident create(String incidentId, String serviceName, String status, String title) {
            throw new UnsupportedOperationException("use createIfAbsent");
        }

        @Override
        public Incident createIfAbsent(
                String incidentId, String serviceName, String status, String title) {
            if (failure != null) {
                throw failure;
            }
            Incident existing = incidents.get(incidentId);
            if (existing != null) {
                return existing;
            }
            creates++;
            Instant now = Instant.now();
            Incident incident = new Incident(
                    incidentId, serviceName, status, title, 0, 0, now, now);
            incidents.put(incidentId, incident);
            return incident;
        }

        @Override
        public EpochRegistrationResult registerEpoch(String incidentId, long newEpoch) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Incident updateProtected(
                String incidentId,
                long fencingEpoch,
                long expectedVersion,
                String newStatus,
                String newTitle) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class FakePublisher implements AnomalyIncidentProcessor.LifecyclePublisher {
        final List<String> published = new ArrayList<>();
        RuntimeException failure;

        @Override
        public void publishIncident(ServiceAnomalyEvent anomaly, Incident incident) {
            if (failure != null) {
                throw failure;
            }
            published.add(incident.incidentId());
        }
    }

    private static String payload(String metric, double observed, long at) {
        return """
                {"tenant_id":"tenant-a","host_id":"host-1","service_id":"unit:worker",
                 "instance_id":"inst-1","metric_name":"%s","observed":%s,"baseline":2.0,
                 "score":12.5,"severity":"critical","method":"ewma_median_mad",
                 "window_size":32,"observed_at_unix_ms":%d,
                 "detector_version":"svc-anomaly-v1"}
                """.formatted(metric, observed, at);
    }

    @Test
    void oneAnomalyCreatesOneIncidentAndReplayIsIdempotent() {
        FakeWriter writer = new FakeWriter();
        FakePublisher publisher = new FakePublisher();
        AnomalyIncidentProcessor processor = new AnomalyIncidentProcessor(writer, publisher);
        String raw = payload("cpu.percent", 95.0, 1_700_000_000_000L);

        AnomalyIncidentProcessor.Outcome first = processor.process(raw);
        assertThat(first.kind()).isEqualTo(AnomalyIncidentProcessor.Kind.PROCESSED);
        assertThat(writer.creates).isEqualTo(1);
        assertThat(writer.incidents).hasSize(1);
        Incident incident = writer.incidents.values().iterator().next();
        assertThat(incident.incidentId()).startsWith("inc-").hasSize(68);
        assertThat(incident.serviceName()).isEqualTo("unit:worker");
        assertThat(incident.status()).isEqualTo("OPEN");
        assertThat(incident.title()).contains("cpu.percent").hasSizeLessThanOrEqualTo(255);

        AnomalyIncidentProcessor.Outcome replay = processor.process(raw);
        assertThat(replay.kind()).isEqualTo(AnomalyIncidentProcessor.Kind.DUPLICATE);
        assertThat(writer.creates).isEqualTo(1);
        assertThat(writer.incidents).hasSize(1);
        // The lifecycle event is at-least-once and carries the stable id.
        assertThat(publisher.published).hasSize(2);
        assertThat(publisher.published).allMatch(id -> id.equals(incident.incidentId()));
    }

    @Test
    void distinctEvidenceProducesDistinctIncidents() {
        FakeWriter writer = new FakeWriter();
        AnomalyIncidentProcessor processor =
                new AnomalyIncidentProcessor(writer, new FakePublisher());
        assertThat(processor.process(payload("cpu.percent", 95.0, 1_000L)).kind())
                .isEqualTo(AnomalyIncidentProcessor.Kind.PROCESSED);
        assertThat(processor.process(payload("cpu.percent", 96.0, 1_000L)).kind())
                .isEqualTo(AnomalyIncidentProcessor.Kind.PROCESSED);
        assertThat(processor.process(payload("memory.rss_kib", 95.0, 1_000L)).kind())
                .isEqualTo(AnomalyIncidentProcessor.Kind.PROCESSED);
        assertThat(processor.process(payload("cpu.percent", 95.0, 2_000L)).kind())
                .isEqualTo(AnomalyIncidentProcessor.Kind.PROCESSED);
        assertThat(writer.incidents).hasSize(4);
    }

    @Test
    void malformedPayloadsArePermanentAndNeverTouchTheWriter() {
        FakeWriter writer = new FakeWriter();
        AnomalyIncidentProcessor processor =
                new AnomalyIncidentProcessor(writer, new FakePublisher());
        for (String raw : new String[] {
                "",
                "not json",
                "[]",
                "{}",
                payload("shell.command", 1.0, 1_000L),
                payload("cpu.percent", Double.NaN, 1_000L),
                payload("cpu.percent", 1.0, 0L),
                payload("cpu.percent", 1.0, 1_000L).replace("\"critical\"", "\"catastrophic\""),
                "x".repeat(70_000),
        }) {
            AnomalyIncidentProcessor.Outcome outcome = processor.process(raw);
            assertThat(outcome.kind())
                    .as("payload %s", raw.length() > 80 ? raw.substring(0, 80) : raw)
                    .isEqualTo(AnomalyIncidentProcessor.Kind.PERMANENT);
        }
        assertThat(writer.creates).isZero();
    }

    @Test
    void writerAndPublisherFailuresAreTransient() {
        FakeWriter writer = new FakeWriter();
        FakePublisher publisher = new FakePublisher();
        AnomalyIncidentProcessor processor = new AnomalyIncidentProcessor(writer, publisher);
        String raw = payload("cpu.percent", 95.0, 1_000L);

        writer.failure = new IllegalStateException("db down");
        assertThat(processor.process(raw).kind())
                .isEqualTo(AnomalyIncidentProcessor.Kind.TRANSIENT);
        writer.failure = null;

        publisher.failure = new IllegalStateException("kafka down");
        assertThat(processor.process(raw).kind())
                .isEqualTo(AnomalyIncidentProcessor.Kind.TRANSIENT);
        // The incident is durable; a replay retries only the event.
        assertThat(writer.incidents).hasSize(1);
        publisher.failure = null;
        assertThat(processor.process(raw).kind())
                .isEqualTo(AnomalyIncidentProcessor.Kind.DUPLICATE);
        assertThat(publisher.published).hasSize(1);
    }

    @Test
    void dedupeCacheIsBounded() {
        FakeWriter writer = new FakeWriter();
        AnomalyIncidentProcessor processor =
                new AnomalyIncidentProcessor(writer, new FakePublisher());
        for (int index = 0; index < AnomalyIncidentProcessor.MAX_DEDUPE + 5; index++) {
            processor.process(payload("cpu.percent", index, 1_000L));
        }
        assertThat(processor.dedupeSize()).isEqualTo(AnomalyIncidentProcessor.MAX_DEDUPE);
    }
}
