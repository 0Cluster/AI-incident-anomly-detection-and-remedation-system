package com.platform.detection.window;

import com.platform.detection.model.Event;
import com.platform.detection.model.WindowAccumulator;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class WindowAggregateTest {

    @Test
    void everyEventUpdatesTotalOnceAndErrorsOnlyForFailedType() {
        WindowCountAggregate aggregate = new WindowCountAggregate();
        WindowAccumulator accumulator = aggregate.createAccumulator();
        accumulator = aggregate.add(new Event("e1", "payment.succeeded", "checkout-api", 1L), accumulator);
        accumulator = aggregate.add(new Event("e2", "payment.failed", "checkout-api", 2L), accumulator);
        accumulator = aggregate.add(new Event("e3", "payment.failed", "checkout-api", 3L), accumulator);

        WindowAccumulator result = aggregate.getResult(accumulator);
        assertThat(result.getTotalCount()).isEqualTo(3);
        assertThat(result.getErrorCount()).isEqualTo(2);
    }

    @Test
    void aggregateDoesNotBufferEvents() {
        WindowCountAggregate aggregate = new WindowCountAggregate();
        WindowAccumulator left = aggregate.createAccumulator();
        left.add(true);
        WindowAccumulator right = aggregate.createAccumulator();
        right.add(false);
        WindowAccumulator merged = aggregate.merge(left, right);
        assertThat(merged.getTotalCount()).isEqualTo(2);
        assertThat(merged.getErrorCount()).isEqualTo(1);
    }
}
