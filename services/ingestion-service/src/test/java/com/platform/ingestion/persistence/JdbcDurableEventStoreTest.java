package com.platform.ingestion.persistence;

import com.platform.ingestion.service.DurableAdmissionException;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcDurableEventStoreTest {

    @Test
    void duplicatesAreDurable() throws Exception {
        List<String> inserted = new ArrayList<>();
        JdbcDurableEventStore store = new JdbcDurableEventStore(event -> {
            inserted.add(event.eventId());
            return EventInsertOutcome.DUPLICATE;
        });

        store.persist(TestEvents.event("evt-1"));
        assertThat(inserted).containsExactly("evt-1");
    }

    @Test
    void aSqlFailureBecomesABoundedAdmissionFailure() {
        JdbcDurableEventStore store = new JdbcDurableEventStore(event -> {
            throw new SQLException("connection refused");
        });

        assertThatThrownBy(() -> store.persist(TestEvents.event("evt-1")))
                .isInstanceOf(DurableAdmissionException.class)
                .hasMessageContaining("event_store_unavailable")
                .hasCauseInstanceOf(SQLException.class);
    }
}
