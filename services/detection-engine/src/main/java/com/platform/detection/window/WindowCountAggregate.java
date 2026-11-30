package com.platform.detection.window;

import com.platform.detection.model.Event;
import com.platform.detection.model.WindowAccumulator;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Incremental five-minute window aggregate. The state is two longs; events are
 * never buffered in ListState. Each event updates totalCount exactly once and
 * updates errorCount only when the event-type predicate is true.
 */
public final class WindowCountAggregate
        implements AggregateFunction<Event, WindowAccumulator, WindowAccumulator> {

    private static final long serialVersionUID = 1L;

    @Override
    public WindowAccumulator createAccumulator() {
        return new WindowAccumulator();
    }

    @Override
    public WindowAccumulator add(Event value, WindowAccumulator accumulator) {
        accumulator.add(value.isError());
        return accumulator;
    }

    @Override
    public WindowAccumulator getResult(WindowAccumulator accumulator) {
        return accumulator.copy();
    }

    @Override
    public WindowAccumulator merge(WindowAccumulator left, WindowAccumulator right) {
        return new WindowAccumulator(
                left.getTotalCount() + right.getTotalCount(),
                left.getErrorCount() + right.getErrorCount());
    }
}
