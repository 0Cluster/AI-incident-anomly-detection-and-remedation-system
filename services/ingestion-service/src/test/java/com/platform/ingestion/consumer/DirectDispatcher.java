package com.platform.ingestion.consumer;

import java.time.Duration;

final class DirectDispatcher implements WorkerDispatcher {

    private boolean closed;

    @Override
    public boolean submit(Runnable task) {
        if (closed) {
            return false;
        }
        task.run();
        return true;
    }

    @Override
    public int queuedTaskCount() {
        return 0;
    }

    @Override
    public int activeWorkerCount() {
        return 0;
    }

    @Override
    public void close(Duration timeout) {
        closed = true;
    }
}
