package com.platform.operations;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * At-least-once relay from the MySQL outbox to a publisher.
 *
 * <p>Ordering per run is the outbox primary-key order. A row is marked
 * dispatched only after the publisher acknowledges it. A crash between the two
 * steps republishes on the next run, which is why the message key is the
 * outbox id and consumers must be idempotent. This class does not implement a
 * consumer or claim exactly-once delivery.</p>
 */
public final class OutboxRelay {
    public static final String JOBS_REQUESTED_TOPIC = "jobs.requested.v1";
    public static final String OPERATIONS_AUDIT_TOPIC = "operations.audit.v1";

    private final DataSource dataSource;
    private final OutboxPublisher publisher;
    private final Function<String, String> topicFor;

    public OutboxRelay(DataSource dataSource, OutboxPublisher publisher) {
        this(dataSource, publisher, OutboxRelay::defaultTopic);
    }

    public OutboxRelay(
            DataSource dataSource, OutboxPublisher publisher, Function<String, String> topicFor) {
        this.dataSource = dataSource;
        this.publisher = publisher;
        this.topicFor = topicFor;
    }

    public static String defaultTopic(String eventType) {
        return eventType.startsWith("audit.") ? OPERATIONS_AUDIT_TOPIC : JOBS_REQUESTED_TOPIC;
    }

    /** One pending outbox row. */
    public record Pending(long outboxId, String tenantId, String jobId, String eventType, byte[] payload) {}

    public static final class Failure extends RuntimeException {
        private final int publishedBeforeFailure;

        Failure(int publishedBeforeFailure, Throwable cause) {
            super("outbox publish failed after " + publishedBeforeFailure + " message(s)", cause);
            this.publishedBeforeFailure = publishedBeforeFailure;
        }

        public int publishedBeforeFailure() {
            return publishedBeforeFailure;
        }
    }

    public List<Pending> pending(int limit) throws Exception {
        List<Pending> rows = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT outbox_id, tenant_id, job_id, event_type, payload_json "
                                + "FROM operation_outbox WHERE dispatched_at IS NULL "
                                + "ORDER BY outbox_id LIMIT ?")) {
            statement.setInt(1, Math.max(1, Math.min(limit, 1_000)));
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    rows.add(new Pending(
                            result.getLong(1), result.getString(2), result.getString(3),
                            result.getString(4),
                            result.getString(5).getBytes(StandardCharsets.UTF_8)));
                }
            }
        }
        return rows;
    }

    /**
     * Publish pending rows and mark each one dispatched after its ack. Stops at
     * the first publish failure and throws {@link Failure}; rows already
     * acknowledged remain dispatched, and the failed row stays pending.
     */
    public int relayOnce(int limit) {
        int published = 0;
        try {
            for (Pending row : pending(limit)) {
                publisher.publish(topicFor.apply(row.eventType()), Long.toString(row.outboxId()), row.payload());
                try (Connection connection = dataSource.getConnection();
                        PreparedStatement statement = connection.prepareStatement(
                                "UPDATE operation_outbox SET dispatched_at = ? "
                                        + "WHERE outbox_id = ? AND dispatched_at IS NULL")) {
                    statement.setTimestamp(1, Timestamp.from(Instant.now()));
                    statement.setLong(2, row.outboxId());
                    statement.executeUpdate();
                }
                published++;
            }
            return published;
        } catch (Exception error) {
            throw new Failure(published, error);
        }
    }

    public long pendingCount() throws Exception {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT COUNT(*) FROM operation_outbox WHERE dispatched_at IS NULL");
                ResultSet rows = statement.executeQuery()) {
            rows.next();
            return rows.getLong(1);
        }
    }
}
