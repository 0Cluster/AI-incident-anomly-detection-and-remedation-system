package com.platform.ingestion.persistence;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ResilientIncidentWriterTest {

    private static final Incident DEFAULT_INCIDENT = new Incident(
            "inc-test", "checkout-api", "INVESTIGATING", "database latency",
            1, 10, Instant.EPOCH, Instant.EPOCH);

    @Test
    void closedCircuitPermitsCallsAndRecordsSuccess() {
        SwitchableIncidentWriter delegate = new SwitchableIncidentWriter();
        IncidentCircuitBreaker breaker = new IncidentCircuitBreaker(shortConfig());
        ResilientIncidentWriter writer = new ResilientIncidentWriter(delegate, breaker);

        Incident result = writer.updateProtected("inc-test", 10, 0, "RESOLVED", "fixed");

        assertThat(result).isSameAs(DEFAULT_INCIDENT);
        assertThat(delegate.calls).hasValue(1);
        assertThat(breaker.snapshot().state()).isEqualTo("CLOSED");
        assertThat(breaker.snapshot().successfulCalls()).isEqualTo(1);
        assertThat(breaker.snapshot().failedCalls()).isZero();
    }

    @Test
    void trustedEpochProviderSuppliesTheFencingEpoch() {
        SwitchableIncidentWriter delegate = new SwitchableIncidentWriter();
        IncidentCircuitBreaker breaker = new IncidentCircuitBreaker(shortConfig());
        ResilientIncidentWriter writer = new ResilientIncidentWriter(delegate, breaker);

        Incident result = writer.updateProtected(
                "inc-test", incidentId -> 42, 7, "RESOLVED", "fixed");

        assertThat(result).isSameAs(DEFAULT_INCIDENT);
        assertThat(delegate.lastEpoch).isEqualTo(42);
        assertThat(delegate.lastExpectedVersion).isEqualTo(7);
        assertThat(breaker.snapshot().state()).isEqualTo("CLOSED");
    }

    @Test
    void repeatedDependencyFailuresOpenTheCircuit() {
        SwitchableIncidentWriter delegate = new SwitchableIncidentWriter();
        delegate.failInfrastructure();
        IncidentCircuitBreaker breaker = new IncidentCircuitBreaker(shortConfig());
        ResilientIncidentWriter writer = new ResilientIncidentWriter(delegate, breaker);

        for (int i = 0; i < 4; i++) {
            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-test", 10, 0, "RESOLVED", "fixed"))
                    .isInstanceOf(IncidentPersistenceException.class);
        }

        assertThat(breaker.snapshot().state()).isEqualTo("OPEN");
        assertThat(breaker.snapshot().failedCalls()).isEqualTo(4);
    }

    @Test
    void openCircuitRejectsWithoutInvokingTheDelegate() {
        SwitchableIncidentWriter delegate = new SwitchableIncidentWriter();
        delegate.failInfrastructure();
        IncidentCircuitBreaker breaker = new IncidentCircuitBreaker(shortConfig());
        ResilientIncidentWriter writer = new ResilientIncidentWriter(delegate, breaker);
        for (int i = 0; i < 4; i++) {
            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-test", 10, 0, "RESOLVED", "fixed"))
                    .isInstanceOf(IncidentPersistenceException.class);
        }
        int callsBefore = delegate.calls.get();

        assertThatThrownBy(() -> writer.updateProtected(
                "inc-test", 10, 0, "RESOLVED", "fixed"))
                .isInstanceOf(IncidentCircuitOpenException.class)
                .hasMessageContaining("OPEN");
        assertThat(delegate.calls).hasValue(callsBefore);
        assertThat(breaker.snapshot().notPermittedCalls()).isEqualTo(1);
    }

    @Test
    void halfOpenAllowsConfiguredTrialCallsThenClosesOnSuccess() throws Exception {
        SwitchableIncidentWriter delegate = new SwitchableIncidentWriter();
        delegate.failInfrastructure();
        IncidentCircuitBreaker breaker = new IncidentCircuitBreaker(shortConfig());
        ResilientIncidentWriter writer = new ResilientIncidentWriter(delegate, breaker);
        openCircuit(writer, breaker);

        Thread.sleep(30);
        delegate.blockCalls(3);
        int callsBefore = delegate.calls.get();

        ExecutorService probes = Executors.newFixedThreadPool(3);
        try {
            List<Future<Incident>> futures = List.of(
                    probes.submit(() -> writer.updateProtected(
                            "inc-test", 10, 0, "INVESTIGATING", "one")),
                    probes.submit(() -> writer.updateProtected(
                            "inc-test", 10, 0, "INVESTIGATING", "two")),
                    probes.submit(() -> writer.updateProtected(
                            "inc-test", 10, 0, "INVESTIGATING", "three")));

            assertThat(delegate.entered.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(breaker.snapshot().state()).isEqualTo("HALF_OPEN");
            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-test", 10, 0, "INVESTIGATING", "fourth"))
                    .isInstanceOf(IncidentCircuitOpenException.class)
                    .hasMessageContaining("HALF_OPEN");
            assertThat(delegate.calls).hasValue(callsBefore + 3);

            delegate.release.countDown();
            for (Future<Incident> future : futures) {
                assertThat(future.get(2, TimeUnit.SECONDS)).isSameAs(DEFAULT_INCIDENT);
            }
        } finally {
            delegate.release.countDown();
            probes.shutdownNow();
        }

        assertThat(breaker.snapshot().state()).isEqualTo("CLOSED");
    }

    @Test
    void failedHalfOpenProbesReopenTheCircuit() throws Exception {
        SwitchableIncidentWriter delegate = new SwitchableIncidentWriter();
        delegate.failInfrastructure();
        IncidentCircuitBreaker breaker = new IncidentCircuitBreaker(shortConfig());
        ResilientIncidentWriter writer = new ResilientIncidentWriter(delegate, breaker);
        openCircuit(writer, breaker);

        Thread.sleep(30);
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-test", 10, 0, "RESOLVED", "fixed"))
                    .isInstanceOf(IncidentPersistenceException.class);
        }

        assertThat(breaker.snapshot().state()).isEqualTo("OPEN");
        int callsBefore = delegate.calls.get();
        assertThatThrownBy(() -> writer.updateProtected(
                "inc-test", 10, 0, "RESOLVED", "fixed"))
                .isInstanceOf(IncidentCircuitOpenException.class);
        assertThat(delegate.calls).hasValue(callsBefore);
    }

    @Test
    void expectedBusinessExceptionsDoNotCountAsInfrastructureFailures() {
        SwitchableIncidentWriter delegate = new SwitchableIncidentWriter();
        Deque<RuntimeException> business = new ArrayDeque<>(List.of(
                new StaleEpochException("inc-test", 9, 10),
                new OptimisticConcurrencyException("inc-test", 0, 1),
                new IncidentNotFoundException("inc-test"),
                new IllegalArgumentException("invalid title")));
        delegate.behavior = () -> {
            throw business.removeFirst();
        };
        IncidentCircuitBreaker breaker = new IncidentCircuitBreaker(shortConfig());
        ResilientIncidentWriter writer = new ResilientIncidentWriter(delegate, breaker);

        while (!business.isEmpty()) {
            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-test", 9, 0, "RESOLVED", "fixed"))
                    .isInstanceOf(RuntimeException.class);
            assertThat(breaker.snapshot().state()).isEqualTo("CLOSED");
        }

        assertThat(breaker.snapshot().failedCalls()).isZero();
        assertThat(breaker.snapshot().state()).isEqualTo("CLOSED");

        delegate.failInfrastructure();
        for (int i = 0; i < 4; i++) {
            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-test", 10, 0, "RESOLVED", "fixed"))
                    .isInstanceOf(IncidentPersistenceException.class);
        }
        assertThat(breaker.snapshot().state()).isEqualTo("OPEN");
    }

    @Test
    void slowCallsOpenTheCircuitAccordingToTheConfiguredRate() {
        SwitchableIncidentWriter delegate = new SwitchableIncidentWriter();
        AtomicInteger calls = new AtomicInteger();
        delegate.behavior = () -> {
            if (calls.incrementAndGet() <= 3) {
                sleep(40);
            }
            return DEFAULT_INCIDENT;
        };
        IncidentCircuitBreaker breaker = new IncidentCircuitBreaker(
                new IncidentResilienceConfig(
                        50f,
                        Duration.ofMillis(25),
                        50f,
                        4,
                        4,
                        Duration.ofSeconds(5),
                        2));
        ResilientIncidentWriter writer = new ResilientIncidentWriter(delegate, breaker);

        for (int i = 0; i < 4; i++) {
            writer.updateProtected("inc-test", 10, 0, "INVESTIGATING", "slow");
        }

        assertThat(breaker.snapshot().slowCalls()).isEqualTo(3);
        assertThat(breaker.snapshot().slowCallRate()).isGreaterThanOrEqualTo(50f);
        assertThat(breaker.snapshot().state()).isEqualTo("OPEN");
    }

    private static void openCircuit(
            ResilientIncidentWriter writer, IncidentCircuitBreaker breaker) {
        for (int i = 0; i < 4; i++) {
            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-test", 10, 0, "RESOLVED", "fixed"))
                    .isInstanceOf(IncidentPersistenceException.class);
        }
        assertThat(breaker.snapshot().state()).isEqualTo("OPEN");
    }

    private static IncidentResilienceConfig shortConfig() {
        return new IncidentResilienceConfig(
                50f,
                Duration.ofMillis(50),
                50f,
                4,
                4,
                Duration.ofMillis(10),
                3);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", ex);
        }
    }

    private static final class SwitchableIncidentWriter implements IncidentWriter {

        private final AtomicInteger calls = new AtomicInteger();
        private volatile long lastEpoch = -1;
        private volatile long lastExpectedVersion = -1;
        private CountDownLatch entered = new CountDownLatch(0);
        private CountDownLatch release = new CountDownLatch(0);
        private volatile Supplier<Incident> behavior = () -> DEFAULT_INCIDENT;

        @Override
        public Incident create(String incidentId, String serviceName, String status, String title) {
            calls.incrementAndGet();
            return behavior.get();
        }

        @Override
        public Incident createIfAbsent(
                String incidentId, String serviceName, String status, String title) {
            calls.incrementAndGet();
            return behavior.get();
        }

        @Override
        public EpochRegistrationResult registerEpoch(String incidentId, long newEpoch) {
            calls.incrementAndGet();
            return EpochRegistrationResult.REGISTERED;
        }

        @Override
        public Incident updateProtected(
                String incidentId,
                long fencingEpoch,
                long expectedVersion,
                String newStatus,
                String newTitle) {
            lastEpoch = fencingEpoch;
            lastExpectedVersion = expectedVersion;
            calls.incrementAndGet();
            try {
                entered.countDown();
                release.await();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted", ex);
            }
            return behavior.get();
        }

        void failInfrastructure() {
            behavior = () -> {
                throw new IncidentPersistenceException(
                        "test", new java.sql.SQLTransientConnectionException("simulated"));
            };
        }

        void blockCalls(int callers) {
            entered = new CountDownLatch(callers);
            release = new CountDownLatch(1);
            behavior = () -> DEFAULT_INCIDENT;
        }
    }
}
