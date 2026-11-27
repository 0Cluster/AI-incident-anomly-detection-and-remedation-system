package com.platform.ingestion.integration;

import com.platform.ingestion.persistence.EpochRegistrationResult;
import com.platform.ingestion.persistence.Incident;
import com.platform.ingestion.persistence.IncidentNotFoundException;
import com.platform.ingestion.persistence.IncidentPersistenceException;
import com.platform.ingestion.persistence.IncidentWriter;
import com.platform.ingestion.persistence.JdbcIncidentRepository;
import com.platform.ingestion.persistence.OptimisticConcurrencyException;
import com.platform.ingestion.persistence.StaleEpochException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@EnabledIfSystemProperty(named = "day3.it", matches = "true")
class JdbcIncidentRepositoryIntegrationTest {

    @BeforeAll
    static void requireMySql() {
        MySqlTestSupport.requireConfigured();
    }

    @Test
    void epochsMoveForwardOnlyAndProtectedWritesRequireTheCurrentEpoch() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            JdbcIncidentRepository repository = testDatabase.database().incidents();
            IncidentWriter writer = testDatabase.database().incidentWriter();
            Incident created = writer.create(
                    "inc-epoch", "checkout-api", "OPEN", "Checkout latency");
            assertThat(created.epoch()).isZero();
            assertThat(created.version()).isZero();

            assertThat(writer.registerEpoch("inc-epoch", 10))
                    .isEqualTo(EpochRegistrationResult.REGISTERED);
            assertThat(writer.registerEpoch("inc-epoch", 11))
                    .isEqualTo(EpochRegistrationResult.REGISTERED);
            assertThat(writer.registerEpoch("inc-epoch", 11))
                    .isEqualTo(EpochRegistrationResult.IDEMPOTENT);

            StaleEpochException lower = catchThrowableOfType(
                    StaleEpochException.class,
                    () -> writer.registerEpoch("inc-epoch", 9));
            assertThat(lower).isNotNull();
            assertThat(lower.suppliedEpoch()).isEqualTo(9);
            assertThat(lower.currentEpoch()).isEqualTo(11);

            Incident afterRegistration = repository.findById("inc-epoch").orElseThrow();
            assertThat(afterRegistration.epoch()).isEqualTo(11);
            assertThat(afterRegistration.version()).isZero();

            StaleEpochException staleWrite = catchThrowableOfType(
                    StaleEpochException.class,
                    () -> writer.updateProtected(
                            "inc-epoch", 10, 0, "INVESTIGATING", "stale owner"));
            assertThat(staleWrite).isNotNull();
            assertThat(staleWrite.suppliedEpoch()).isEqualTo(10);
            assertThat(staleWrite.currentEpoch()).isEqualTo(11);

            Incident updated = writer.updateProtected(
                    "inc-epoch", incidentId -> 11, 0, "INVESTIGATING", "current owner");
            assertThat(updated.status()).isEqualTo("INVESTIGATING");
            assertThat(updated.title()).isEqualTo("current owner");
            assertThat(updated.version()).isEqualTo(1);
            assertThat(updated.epoch()).isEqualTo(11);

            OptimisticConcurrencyException staleVersion = catchThrowableOfType(
                    OptimisticConcurrencyException.class,
                    () -> writer.updateProtected(
                            "inc-epoch", 11, 0, "RESOLVED", "old version"));
            assertThat(staleVersion).isNotNull();
            assertThat(staleVersion.expectedVersion()).isZero();
            assertThat(staleVersion.currentVersion()).isEqualTo(1);

            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-missing", 11, 0, "RESOLVED", "missing"))
                    .isInstanceOf(IncidentNotFoundException.class);
            assertThatThrownBy(() -> writer.registerEpoch("inc-missing", 12))
                    .isInstanceOf(IncidentNotFoundException.class);

            Incident finalRow = repository.findById("inc-epoch").orElseThrow();
            assertThat(finalRow.status()).isEqualTo("INVESTIGATING");
            assertThat(finalRow.version()).isEqualTo(1);
            assertThat(finalRow.epoch()).isEqualTo(11);
        }
    }

    @Test
    void concurrentWorkersReadingTheSameVersionProduceExactlyOneWinner() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            JdbcIncidentRepository repository = testDatabase.database().incidents();
            IncidentWriter writer = testDatabase.database().incidentWriter();
            writer.create("inc-optimistic", "checkout-api", "OPEN", "Checkout latency");
            writer.registerEpoch("inc-optimistic", 11);

            Incident clientA = repository.findById("inc-optimistic").orElseThrow();
            Incident clientB = repository.findById("inc-optimistic").orElseThrow();
            assertThat(clientA.version()).isZero();
            assertThat(clientB.version()).isZero();
            assertThat(clientA.epoch()).isEqualTo(11);
            assertThat(clientB.epoch()).isEqualTo(11);

            CyclicBarrier releaseUpdates = new CyclicBarrier(2);
            ExecutorService workers = Executors.newFixedThreadPool(2);
            try {
                Future<Object> first = workers.submit(() -> attemptUpdate(
                        writer, releaseUpdates, "INVESTIGATING", "worker A"));
                Future<Object> second = workers.submit(() -> attemptUpdate(
                        writer, releaseUpdates, "RESOLVED", "worker B"));

                Object firstResult = first.get(5, TimeUnit.SECONDS);
                Object secondResult = second.get(5, TimeUnit.SECONDS);
                long successes = List.of(firstResult, secondResult).stream()
                        .filter(Incident.class::isInstance)
                        .count();
                long conflicts = List.of(firstResult, secondResult).stream()
                        .filter(OptimisticConcurrencyException.class::isInstance)
                        .count();

                assertThat(successes).isEqualTo(1);
                assertThat(conflicts).isEqualTo(1);
            } finally {
                workers.shutdownNow();
            }

            Incident finalRow = repository.findById("inc-optimistic").orElseThrow();
            assertThat(finalRow.version()).isEqualTo(1);
            assertThat(finalRow.status()).isIn("INVESTIGATING", "RESOLVED");
            assertThat(scalarLong(testDatabase.database().dataSource(),
                    "SELECT COUNT(*) FROM incident_audit_logs WHERE incident_id = 'inc-optimistic'"))
                    .isEqualTo(1);
        }
    }

    @Test
    void rejectedAndFailedTransactionsLeaveNoAuditOrIncidentSideEffects() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            DataSource dataSource = testDatabase.database().dataSource();
            IncidentWriter writer = testDatabase.database().incidentWriter();
            writer.create("inc-audit", "checkout-api", "OPEN", "Checkout latency");
            writer.registerEpoch("inc-audit", 7);

            Incident updated = writer.updateProtected(
                    "inc-audit", 7, 0, "INVESTIGATING", "checking dependencies");
            assertThat(updated.version()).isEqualTo(1);
            assertThat(scalarLong(dataSource,
                    "SELECT COUNT(*) FROM incident_audit_logs WHERE incident_id = 'inc-audit'"))
                    .isEqualTo(1);

            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-audit", 7, 0, "RESOLVED", "stale version"))
                    .isInstanceOf(OptimisticConcurrencyException.class);
            assertThat(scalarLong(dataSource,
                    "SELECT COUNT(*) FROM incident_audit_logs WHERE incident_id = 'inc-audit'"))
                    .isEqualTo(1);

            writer.create("inc-trigger", "payments-api", "OPEN", "Payment failures");
            writer.registerEpoch("inc-trigger", 3);
            try (Connection connection = dataSource.getConnection();
                 Statement statement = connection.createStatement()) {
                statement.execute("""
                        CREATE TRIGGER fail_incident_audit
                        BEFORE INSERT ON incident_audit_logs
                        FOR EACH ROW
                        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'forced audit failure'
                        """);
            }

            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-trigger", 3, 0, "INVESTIGATING", "must roll back"))
                    .isInstanceOf(IncidentPersistenceException.class);

            Incident afterRollback = testDatabase.database().incidents()
                    .findById("inc-trigger").orElseThrow();
            assertThat(afterRollback.status()).isEqualTo("OPEN");
            assertThat(afterRollback.title()).isEqualTo("Payment failures");
            assertThat(afterRollback.version()).isZero();
            assertThat(scalarLong(dataSource,
                    "SELECT COUNT(*) FROM incident_audit_logs WHERE incident_id = 'inc-trigger'"))
                    .isZero();
        }
    }

    @Test
    void serviceQueryUsesTheServiceAndTimeIndexedColumns() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            JdbcIncidentRepository repository = testDatabase.database().incidents();
            IncidentWriter writer = testDatabase.database().incidentWriter();
            writer.create("inc-a-1", "checkout-api", "OPEN", "A1");
            writer.create("inc-a-2", "checkout-api", "OPEN", "A2");
            writer.create("inc-b-1", "payments-api", "OPEN", "B1");

            List<Incident> checkout = repository.findRecentByService("checkout-api", 10);

            assertThat(checkout).hasSize(2);
            assertThat(checkout).allSatisfy(incident ->
                    assertThat(incident.serviceName()).isEqualTo("checkout-api"));
            assertThat(repository.findRecentByService("missing-api", 10)).isEmpty();
        }
    }

    @Test
    void selectForUpdateIsObservableBeforeTheOptimisticTest() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            DataSource dataSource = testDatabase.database().dataSource();
            testDatabase.database().incidentWriter()
                    .create("inc-lock", "checkout-api", "OPEN", "Checkout latency");

            try (Connection first = dataSource.getConnection();
                 Connection second = dataSource.getConnection()) {
                first.setAutoCommit(false);
                second.setAutoCommit(false);
                try (PreparedStatement statement = first.prepareStatement("""
                        SELECT incident_id FROM incidents WHERE incident_id = ? FOR UPDATE
                        """)) {
                    statement.setString(1, "inc-lock");
                    statement.executeQuery();
                }

                SQLException lockFailure = catchThrowableOfType(SQLException.class, () -> {
                    try (PreparedStatement statement = second.prepareStatement("""
                            SELECT incident_id FROM incidents
                            WHERE incident_id = ? FOR UPDATE NOWAIT
                            """)) {
                        statement.setString(1, "inc-lock");
                        statement.executeQuery();
                    }
                });

                assertThat((Object) lockFailure).isNotNull();
                assertThat(lockFailure.getErrorCode()).isEqualTo(3572);
                assertThat(lockFailure.getMessage()).containsIgnoringCase("nowait");

                second.rollback();
                first.rollback();
            }
        }
    }

    private static Object attemptUpdate(
            IncidentWriter writer,
            CyclicBarrier releaseUpdates,
            String status,
            String title) throws Exception {
        releaseUpdates.await(2, TimeUnit.SECONDS);
        try {
            return writer.updateProtected("inc-optimistic", 11, 0, status, title);
        } catch (OptimisticConcurrencyException ex) {
            return ex;
        }
    }

    private static long scalarLong(DataSource dataSource, String sql) throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            assertThat(result.next()).isTrue();
            return result.getLong(1);
        }
    }
}
