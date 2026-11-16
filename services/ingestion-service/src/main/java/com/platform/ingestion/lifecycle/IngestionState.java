package com.platform.ingestion.lifecycle;

/**
 * Lifecycle states.
 *
 * <pre>
 * RUNNING --beginShutdown--> STOPPING --drained--------> TERMINATED
 *                                      \--deadline----> FORCED_STOP
 * </pre>
 *
 * <p>RUNNING permits admission. STOPPING rejects admission while workers may
 * still be draining already-accepted events. TERMINATED means all workers
 * exited after a clean drain. FORCED_STOP means the drain deadline expired and
 * at least some accepted events may remain in memory.</p>
 */
public enum IngestionState {
    RUNNING,
    STOPPING,
    TERMINATED,
    FORCED_STOP
}
