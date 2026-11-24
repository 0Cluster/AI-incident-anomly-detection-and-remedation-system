package com.platform.ingestion.persistence;

import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcEventProcessorTest {

    @Test
    void retriesTransientPoolFailuresUpToTheBound() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        EventStore store = event -> {
            if (attempts.incrementAndGet() < 3) {
                throw new SQLTransientConnectionException("simulated pool timeout");
            }
            return EventInsertOutcome.INSERTED;
        };

        new JdbcEventProcessor(store, 3).process(TestEvents.event("evt-retry"));

        assertThat(attempts).hasValue(3);
    }

    @Test
    void stopsAtTheConfiguredAttemptCeiling() {
        AtomicInteger attempts = new AtomicInteger();
        EventStore store = event -> {
            attempts.incrementAndGet();
            throw new SQLTransientConnectionException("simulated outage");
        };

        assertThatThrownBy(() -> new JdbcEventProcessor(store, 2)
                .process(TestEvents.event("evt-retry-fail")))
                .isInstanceOf(SQLTransientConnectionException.class);

        assertThat(attempts).hasValue(2);
    }

    @Test
    void doesNotRetryPermanentSqlFailures() {
        AtomicInteger attempts = new AtomicInteger();
        EventStore store = event -> {
            attempts.incrementAndGet();
            throw new SQLException("bad stored procedure", "42000", 1064);
        };

        assertThatThrownBy(() -> new JdbcEventProcessor(store, 3)
                .process(TestEvents.event("evt-permanent")))
                .isInstanceOf(SQLException.class);

        assertThat(attempts).hasValue(1);
    }

    @Test
    void duplicateIsIdempotentSuccess() throws Exception {
        EventStore store = event -> EventInsertOutcome.DUPLICATE;

        new JdbcEventProcessor(store, 1).process(TestEvents.event("evt-duplicate"));
    }
}
