package com.platform.ingestion.consumer;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;

final class ManualDispatcher implements WorkerDispatcher {

    private final Deque<Runnable> tasks = new ArrayDeque<>();
    private final int capacity;
    private boolean closed;

    ManualDispatcher(int capacity) {
        this.capacity = capacity;
    }

    @Override
    public boolean submit(Runnable task) {
        if (closed || tasks.size() >= capacity) {
            return false;
        }
        tasks.add(task);
        return true;
    }

    @Override
    public int queuedTaskCount() {
        return tasks.size();
    }

    @Override
    public int activeWorkerCount() {
        return 0;
    }

    @Override
    public void close(Duration timeout) {
        closed = true;
    }

    void runNext() {
        Runnable task = tasks.poll();
        if (task == null) {
            throw new IllegalStateException("no queued task");
        }
        task.run();
    }

    void runAll() {
        while (!tasks.isEmpty()) {
            runNext();
        }
    }
}
