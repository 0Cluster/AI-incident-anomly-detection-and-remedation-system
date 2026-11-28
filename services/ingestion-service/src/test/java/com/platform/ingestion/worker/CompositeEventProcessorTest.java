package com.platform.ingestion.worker;

import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompositeEventProcessorTest {

    @Test
    void runsDelegatesInOrder() throws Exception {
        List<String> calls = new ArrayList<>();
        CompositeEventProcessor processor = new CompositeEventProcessor(List.of(
                event -> calls.add("database"),
                event -> calls.add("kafka")));

        processor.process(TestEvents.event("evt-composite"));

        assertThat(calls).containsExactly("database", "kafka");
    }

    @Test
    void stopsAtFirstFailure() {
        List<String> calls = new ArrayList<>();
        CompositeEventProcessor processor = new CompositeEventProcessor(List.of(
                event -> calls.add("database"),
                event -> {
                    throw new IllegalStateException("kafka failed");
                },
                event -> calls.add("unreachable")));

        assertThatThrownBy(() -> processor.process(TestEvents.event("evt-composite-fail")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("kafka failed");
        assertThat(calls).containsExactly("database");
    }
}
