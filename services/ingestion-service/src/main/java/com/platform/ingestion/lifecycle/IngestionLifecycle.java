package com.platform.ingestion.lifecycle;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * Owns the admission/shutdown race using a fair read/write lock.
 *
 * <p>Admission takes the read lock, checks RUNNING, and performs the
 * non-blocking queue offer before releasing it. Shutdown takes the write lock,
 * which waits for every in-flight admission to finish, and only then publishes
 * STOPPING. A fair lock prevents a continuous stream of readers from starving
 * the shutdown writer.</p>
 */
public final class IngestionLifecycle {

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock(true);
    private final Lock admissionLock = lock.readLock();
    private final Lock transitionLock = lock.writeLock();

    private volatile IngestionState state = IngestionState.RUNNING;

    /**
     * Runs {@code action} only while RUNNING, with the admission read lock
     * held. The action must be short and non-blocking (the production action
     * is ArrayBlockingQueue.offer). An empty Optional means the service is not
     * accepting admission.
     */
    public <T> Optional<T> withAdmission(Supplier<T> action) {
        Objects.requireNonNull(action, "action must not be null");
        admissionLock.lock();
        try {
            if (state != IngestionState.RUNNING) {
                return Optional.empty();
            }
            return Optional.of(action.get());
        } finally {
            admissionLock.unlock();
        }
    }

    /**
     * @return true if this call performed the RUNNING -> STOPPING transition
     */
    public boolean beginShutdown() {
        transitionLock.lock();
        try {
            if (state != IngestionState.RUNNING) {
                return false;
            }
            state = IngestionState.STOPPING;
            return true;
        } finally {
            transitionLock.unlock();
        }
    }

    /**
     * Final transition. Ignored unless the service is currently STOPPING.
     */
    public void markTerminated(boolean forced) {
        transitionLock.lock();
        try {
            if (state == IngestionState.STOPPING) {
                state = forced ? IngestionState.FORCED_STOP : IngestionState.TERMINATED;
            }
        } finally {
            transitionLock.unlock();
        }
    }

    public IngestionState state() {
        return state;
    }

    public boolean isRunning() {
        return state == IngestionState.RUNNING;
    }
}
