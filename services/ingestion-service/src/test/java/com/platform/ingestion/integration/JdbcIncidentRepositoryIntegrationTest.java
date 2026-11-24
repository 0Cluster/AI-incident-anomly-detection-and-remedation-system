package com.platform.ingestion.integration;

import com.platform.ingestion.persistence.Incident;
import com.platform.ingestion.persistence.IncidentUpdateResult;
import com.platform.ingestion.persistence.JdbcIncidentRepository;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

@EnabledIfSystemProperty(named = "day3.it", matches = "true")
class JdbcIncidentRepositoryIntegrationTest {

    @BeforeAll
    static void requireMySql() {
        MySqlTestSupport.requireConfigured();
    }

    @Test
    void twoClientsWithTheSameVersionCannotBothWin() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            JdbcIncidentRepository repository = testDatabase.database().incidents();
            repository.create("inc-optimistic", "checkout-api", "OPEN");

            Incident clientA = repository.findById("inc-optimistic").orElseThrow();
            Incident clientB = repository.findById("inc-optimistic").orElseThrow();
            assertThat(clientA.version()).isZero();
            assertThat(clientB.version()).isZero();

            assertThat(repository.updateStatus("inc-optimistic", clientA.version(), "INVESTIGATING"))
                    .isEqualTo(IncidentUpdateResult.UPDATED);
            assertThat(repository.updateStatus("inc-optimistic", clientB.version(), "RESOLVED"))
                    .isEqualTo(IncidentUpdateResult.STALE_VERSION);

            Incident after = repository.findById("inc-optimistic").orElseThrow();
            assertThat(after.status()).isEqualTo("INVESTIGATING");
            assertThat(after.version()).isEqualTo(1);
            assertThat(repository.updateStatus("inc-missing", 0, "RESOLVED"))
                    .isEqualTo(IncidentUpdateResult.NOT_FOUND);
        }
    }

    @Test
    void serviceQueryUsesTheServiceAndTimeIndexedColumns() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            JdbcIncidentRepository repository = testDatabase.database().incidents();
            repository.create("inc-a-1", "checkout-api", "OPEN");
            repository.create("inc-a-2", "checkout-api", "OPEN");
            repository.create("inc-b-1", "payments-api", "OPEN");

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
            testDatabase.database().incidents().create("inc-lock", "checkout-api", "OPEN");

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

                SQLException lockFailure = catchThrowableOfType(() -> {
                    try (PreparedStatement statement = second.prepareStatement("""
                            SELECT incident_id FROM incidents
                            WHERE incident_id = ? FOR UPDATE NOWAIT
                            """)) {
                        statement.setString(1, "inc-lock");
                        statement.executeQuery();
                    }
                }, SQLException.class);

                assertThat((Object) lockFailure).isNotNull();
                assertThat(lockFailure.getErrorCode()).isEqualTo(3572);
                assertThat(lockFailure.getMessage()).containsIgnoringCase("nowait");

                second.rollback();
                first.rollback();
            }
        }
    }
}
