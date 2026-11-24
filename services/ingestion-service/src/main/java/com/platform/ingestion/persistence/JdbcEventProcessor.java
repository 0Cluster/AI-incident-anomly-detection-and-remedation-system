package com.platform.ingestion.persistence;

import com.platform.ingestion.model.EventPayload;
import com.platform.ingestion.worker.EventProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.Objects;

/**
 * Worker-side event persistence. Retries are bounded and safe because the
 * durable primary key makes inserting the same event ID idempotent. A final
 * failure is thrown to {@code EventWorkerPool}, which counts it as failed; this
 * increment deliberately has no durable retry queue.
 */
public final class JdbcEventProcessor implements EventProcessor {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcEventProcessor.class);

    private final EventStore eventStore;
    private final int maxAttempts;

    public JdbcEventProcessor(EventStore eventStore, int maxAttempts) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be > 0");
        }
        this.maxAttempts = maxAttempts;
    }

    @Override
    public void process(EventPayload event) throws Exception {
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                EventInsertOutcome outcome = eventStore.insert(event);
                if (outcome == EventInsertOutcome.DUPLICATE) {
                    LOG.info("event persistence duplicate eventId={} source={}",
                            event.eventId(), event.source());
                }
                return;
            } catch (SQLException ex) {
                boolean lastAttempt = attempt == maxAttempts;
                if (!isRetryable(ex) || lastAttempt) {
                    logFailure(event, attempt, ex);
                    throw ex;
                }
                LOG.warn("event persistence retry eventId={} source={} attempt={}/{} sqlState={} error={}",
                        event.eventId(), event.source(), attempt, maxAttempts,
                        ex.getSQLState(), ex.getClass().getSimpleName());
                try {
                    Thread.sleep(50L * attempt);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw interrupted;
                }
            }
        }
    }

    private static boolean isRetryable(SQLException ex) {
        if (ex instanceof SQLTransientConnectionException) {
            return true;
        }
        String state = ex.getSQLState();
        return state != null && (state.startsWith("08") || state.startsWith("40"));
    }

    private static void logFailure(EventPayload event, int attempt, SQLException ex) {
        if (ex instanceof SQLTransientConnectionException
                || (ex.getSQLState() != null && ex.getSQLState().startsWith("08"))) {
            LOG.warn("event persistence connection/pool failure eventId={} source={} attempt={} "
                            + "sqlState={} error={}",
                    event.eventId(), event.source(), attempt, ex.getSQLState(),
                    ex.getClass().getSimpleName());
            return;
        }
        LOG.error("event persistence failed eventId={} source={} attempt={} sqlState={} errorCode={} "
                        + "error={}",
                event.eventId(), event.source(), attempt, ex.getSQLState(), ex.getErrorCode(),
                ex.getClass().getSimpleName());
    }
}
