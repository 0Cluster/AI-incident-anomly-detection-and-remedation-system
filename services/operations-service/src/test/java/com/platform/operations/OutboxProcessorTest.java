package com.platform.operations;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxProcessorTest {
    private static final class Calls {
        final List<String> handled = new ArrayList<>();
        final List<String> deadLettered = new ArrayList<>();
        int failures;
        boolean dlqFails;
    }

    private static OutboxProcessor processor(Calls calls, int attempts, int capacity) {
        return new OutboxProcessor(
                (topic, key, payload) -> {
                    if (calls.failures > 0) {
                        calls.failures--;
                        throw new IllegalStateException("transient");
                    }
                    calls.handled.add(key);
                },
                (topic, key, payload, error) -> {
                    if (calls.dlqFails) {
                        throw new IllegalStateException("dlq down");
                    }
                    calls.deadLettered.add(key + ":" + error);
                },
                new OutboxProcessor.RetryPolicy(attempts, Duration.ZERO),
                capacity);
    }

    @Test
    void a_message_is_handled_once_and_duplicates_are_dropped() {
        Calls calls = new Calls();
        OutboxProcessor processor = processor(calls, 1, 8);
        assertThat(processor.process("jobs.requested.v1", "1", new byte[] {1}))
                .isEqualTo(OutboxProcessor.Disposition.HANDLED);
        assertThat(processor.process("jobs.requested.v1", "1", new byte[] {1}))
                .isEqualTo(OutboxProcessor.Disposition.DUPLICATE);
        assertThat(calls.handled).containsExactly("1");
    }

    @Test
    void transient_failures_are_retried_up_to_the_bound() {
        Calls calls = new Calls();
        calls.failures = 2;
        OutboxProcessor processor = processor(calls, 3, 8);
        assertThat(processor.process("jobs.requested.v1", "2", new byte[] {2}))
                .isEqualTo(OutboxProcessor.Disposition.HANDLED);
        assertThat(calls.handled).containsExactly("2");
        assertThat(calls.deadLettered).isEmpty();
    }

    @Test
    void permanent_failures_go_to_the_dead_letter_topic() {
        Calls calls = new Calls();
        calls.failures = 10;
        OutboxProcessor processor = processor(calls, 2, 8);
        assertThat(processor.process("jobs.requested.v1", "3", new byte[] {3}))
                .isEqualTo(OutboxProcessor.Disposition.DEAD_LETTERED);
        assertThat(calls.deadLettered).hasSize(1);
        assertThat(calls.deadLettered.get(0)).startsWith("3:IllegalStateException");
    }

    @Test
    void a_dead_letter_failure_is_not_acknowledged() {
        Calls calls = new Calls();
        calls.failures = 10;
        calls.dlqFails = true;
        OutboxProcessor processor = processor(calls, 1, 8);
        assertThatThrownBy(() -> processor.process("jobs.requested.v1", "4", new byte[] {4}))
                .isInstanceOf(OutboxProcessor.DeliveryFailed.class);
        assertThat(processor.dedupeSize()).isZero();
    }

    @Test
    void the_dedupe_cache_is_bounded() {
        Calls calls = new Calls();
        OutboxProcessor processor = processor(calls, 1, 2);
        for (int index = 0; index < 5; index++) {
            processor.process("operations.audit.v1", Integer.toString(index), new byte[] {1});
        }
        assertThat(processor.dedupeSize()).isEqualTo(2);
        // The oldest key was evicted and can be processed again.
        assertThat(processor.process("operations.audit.v1", "0", new byte[] {1}))
                .isEqualTo(OutboxProcessor.Disposition.HANDLED);
    }
}
