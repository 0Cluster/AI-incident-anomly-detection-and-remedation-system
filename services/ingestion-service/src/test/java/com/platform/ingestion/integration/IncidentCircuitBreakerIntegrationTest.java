package com.platform.ingestion.integration;

import com.platform.ingestion.persistence.IncidentCircuitOpenException;
import com.platform.ingestion.persistence.IncidentPersistenceException;
import com.platform.ingestion.persistence.IncidentWriter;
import com.platform.ingestion.persistence.OptimisticConcurrencyException;
import com.platform.ingestion.persistence.StaleEpochException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@EnabledIfSystemProperty(named = "day3.it", matches = "true")
class IncidentCircuitBreakerIntegrationTest {

    @BeforeAll
    static void requireMySql() {
        MySqlTestSupport.requireConfigured();
    }

    @Test
    void businessConflictsDoNotOpenTheBreakerButDatabaseOutageDoes() throws Exception {
        try (MySqlTestSupport.TestDatabase testDatabase = MySqlTestSupport.create()) {
            IncidentWriter writer = testDatabase.database().incidentWriter();
            writer.create("inc-breaker", "checkout-api", "OPEN", "Checkout latency");
            writer.registerEpoch("inc-breaker", 4);
            for (int i = 0; i < 3; i++) {
                assertThatThrownBy(() -> writer.updateProtected(
                        "inc-breaker", 3, 0, "RESOLVED", "stale owner"))
                        .isInstanceOf(StaleEpochException.class);
            }
            writer.updateProtected("inc-breaker", 4, 0, "INVESTIGATING", "current");

            for (int i = 0; i < 6; i++) {
                assertThatThrownBy(() -> writer.updateProtected(
                        "inc-breaker", 4, 0, "RESOLVED", "stale"))
                        .isInstanceOf(OptimisticConcurrencyException.class);
            }
            assertThat(testDatabase.database().incidentCircuitBreakerSnapshot().state())
                    .isEqualTo("CLOSED");
            assertThat(testDatabase.database().incidentCircuitBreakerSnapshot()
                    .failedCalls()).isZero();

            testDatabase.database().close();

            int attempts = 0;
            while (!"OPEN".equals(
                    testDatabase.database().incidentCircuitBreakerSnapshot().state())
                    && attempts < 5) {
                try {
                    writer.updateProtected("inc-breaker", 4, 1, "RESOLVED", "outage");
                } catch (IncidentPersistenceException expected) {
                    // The pool is closed; this is the dependency failure under test.
                } catch (IncidentCircuitOpenException open) {
                    break;
                }
                attempts++;
            }

            assertThat(testDatabase.database().incidentCircuitBreakerSnapshot().state())
                    .isEqualTo("OPEN");
            assertThatThrownBy(() -> writer.updateProtected(
                    "inc-breaker", 4, 1, "RESOLVED", "outage"))
                    .isInstanceOf(IncidentCircuitOpenException.class)
                    .hasMessageContaining("incident-db-write");
        }
    }
}
