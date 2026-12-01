package com.platform.detection.lakehouse;

import com.platform.detection.model.Event;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction.SourceContext;

/**
 * Emits the deterministic fixture once and then stays idle. A bounded source
 * would let a local MiniCluster finish the job before a checkpoint can commit
 * the Iceberg transaction; keeping the source open mirrors the production Kafka
 * source and gives the checkpoint coordinator time to run.
 */
public final class BoundedThenIdleSource implements SourceFunction<Event> {

    private static final long serialVersionUID = 1L;

    private volatile boolean running = true;

    @Override
    public void run(SourceContext<Event> context) throws Exception {
        for (Event event : LakehouseSmokeFixture.events()) {
            if (!running) {
                return;
            }
            context.collect(event);
        }
        while (running) {
            try {
                Thread.sleep(1_000L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }
}
