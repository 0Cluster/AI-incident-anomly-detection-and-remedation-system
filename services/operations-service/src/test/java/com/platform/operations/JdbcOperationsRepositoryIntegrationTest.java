package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.platform.operations.Model.ApprovalRequest;
import com.platform.operations.Model.Job;
import com.platform.operations.Model.JobRequest;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * MySQL integration test. Skipped unless OPS_IT=true and the connection
 * variables are present. It creates a uniquely named disposable database and
 * drops it afterwards.
 */
class JdbcOperationsRepositoryIntegrationTest {
    private static final String HASH =
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    private String database;
    private String serverUrl;
    private String user;
    private String password;
    private HikariDataSource dataSource;
    private OpsService service;

    @BeforeEach
    void start() throws Exception {
        assumeTrue("true".equalsIgnoreCase(System.getenv("OPS_IT")), "set OPS_IT=true");
        serverUrl = System.getenv("OPS_IT_DB_URL");
        user = System.getenv("OPS_IT_DB_USER");
        password = System.getenv("OPS_IT_DB_PASSWORD");
        assumeTrue(serverUrl != null && user != null, "OPS_IT_DB_URL and OPS_IT_DB_USER required");

        database = "ops_it_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        try (Connection connection = DriverManager.getConnection(serverUrl, user, password);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE `" + database + "` CHARACTER SET utf8mb4");
        }
        String separator = serverUrl.contains("?") ? "&" : "?";
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(serverUrl + "/" + database + separator
                + "allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC");
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(4);
        dataSource = new HikariDataSource(config);
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").load().migrate();
        service = new OpsService(mapper, new JdbcOperationsRepository(dataSource));
    }

    @AfterEach
    void stop() throws Exception {
        if (dataSource != null) {
            dataSource.close();
        }
        if (database != null) {
            try (Connection connection = DriverManager.getConnection(serverUrl, user, password);
                    Statement statement = connection.createStatement()) {
                statement.execute("DROP DATABASE IF EXISTS `" + database + "`");
            }
        }
    }

    private long count(String sql) throws Exception {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(sql)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private JobRequest request(String operation, String proposer) {
        if ("service.restart".equals(operation)) {
            return new JobRequest(
                    "tenant-a", "host-1", "agent-1", operation, 1,
                    "5c92edd0a948498c3297e16c3ac07080cacd99a84d8ac8cad52612d2ddb630b5",
                    3, proposer, java.util.Map.of("unit", "capstone-demo.service"));
        }
        return new JobRequest(
                "tenant-a", "host-1", "agent-1", operation, 1, HASH, 3, proposer);
    }

    @Test
    void jobOutboxAndAuditCommitTogetherAndSurviveAReconnect() throws Exception {
        Job job = service.submit(request("host.cpu.inspect", "agent-ai"));
        assertThat(job.state()).isEqualTo("AUTHORIZED");

        assertThat(count("SELECT COUNT(*) FROM operation_jobs")).isEqualTo(1);
        // One job event plus one outbox row per audit event.
        assertThat(count("SELECT COUNT(*) FROM operation_outbox")).isEqualTo(4);
        assertThat(count("SELECT COUNT(*) FROM operation_audit_events")).isEqualTo(3);

        // Idempotent resubmission hits the unique intent key and mints nothing.
        Job again = service.submit(request("host.cpu.inspect", "agent-ai"));
        assertThat(again.jobId()).isEqualTo(job.jobId());
        assertThat(count("SELECT COUNT(*) FROM operation_jobs")).isEqualTo(1);
        assertThat(count("SELECT COUNT(*) FROM operation_outbox")).isEqualTo(4);

        // Reopen through a new repository instance: state is durable.
        OpsService reopened = new OpsService(mapper, new JdbcOperationsRepository(dataSource));
        Job loaded = reopened.job("tenant-a", job.jobId());
        assertThat(loaded).isNotNull();
        assertThat(loaded.state()).isEqualTo("AUTHORIZED");
        assertThat(reopened.audit("tenant-a")).hasSize(3);
        assertThat(reopened.jobs("tenant-b")).isEmpty();
    }

    @Test
    void approvalIsDurableAndBoundToTheExactDigest() throws Exception {
        Job job = service.submit(request("service.restart", "agent-ai"));
        assertThat(job.state()).isEqualTo("AWAITING_APPROVAL");
        assertThat(job.grantId()).isNull();
        assertThat(job.request().arguments()).containsEntry("unit", "capstone-demo.service");
        // Only the two submission audit events are published; the dispatch
        // event must wait for a real approval decision.
        assertThat(count("SELECT COUNT(*) FROM operation_outbox")).isEqualTo(2);
        String digest = service.digestFor("tenant-a", job.jobId());

        ApprovalRequest wrong = new ApprovalRequest(true, "wrong", "b".repeat(64));
        try {
            service.approve("tenant-a", job.jobId(), "operator-1", wrong);
            assertThat(false).as("a wrong digest must be rejected").isTrue();
        } catch (IllegalArgumentException expected) {
            assertThat(expected.getMessage()).isEqualTo("approval_digest_mismatch");
        }
        try {
            service.approve("tenant-a", job.jobId(), "agent-ai",
                    new ApprovalRequest(true, "self", digest));
            assertThat(false).as("self-approval must be rejected").isTrue();
        } catch (IllegalArgumentException expected) {
            assertThat(expected.getMessage()).isEqualTo("separation_of_duties");
        }

        Job approved = service.approve(
                "tenant-a", job.jobId(), "operator-1",
                new ApprovalRequest(true, "verified", digest));
        assertThat(approved.state()).isEqualTo("AUTHORIZED");
        assertThat(approved.grantId()).startsWith("grant-");
        assertThat(count("SELECT COUNT(*) FROM operation_approvals")).isEqualTo(1);
        // The authorization outbox event is upserted, not duplicated:
        // 3 rows from submission (2 audit + 1 job) plus 2 approval audit events.
        assertThat(count("SELECT COUNT(*) FROM operation_outbox")).isEqualTo(5);

        OpsService reopened = new OpsService(mapper, new JdbcOperationsRepository(dataSource));
        assertThat(reopened.approvals("tenant-a")).hasSize(1);
        assertThat(reopened.approvals("tenant-a").get(0).approver()).isEqualTo("operator-1");
        assertThat(reopened.job("tenant-a", job.jobId()).request().arguments())
                .containsEntry("unit", "capstone-demo.service");
    }


    private static final class RecordingPublisher implements OutboxPublisher {
        final List<String[]> messages = new java.util.ArrayList<>();
        int failOn = -1;

        @Override
        public void publish(String topic, String key, byte[] payload) {
            messages.add(new String[] {topic, key, new String(payload, java.nio.charset.StandardCharsets.UTF_8)});
            if (failOn >= 0 && messages.size() - 1 == failOn) {
                // The broker acknowledged, but the relay never got to mark the
                // row: this is exactly the at-least-once duplicate window.
                throw new IllegalStateException("simulated crash after ack");
            }
        }
    }

    @Test
    void outboxRelayPublishesInOrderAndMarksDispatched() throws Exception {
        service.submit(request("host.cpu.inspect", "agent-ai"));
        RecordingPublisher publisher = new RecordingPublisher();
        OutboxRelay relay = new OutboxRelay(dataSource, publisher);

        assertThat(relay.pendingCount()).isEqualTo(4);
        assertThat(relay.relayOnce(100)).isEqualTo(4);
        assertThat(relay.pendingCount()).isZero();
        assertThat(publisher.messages).hasSize(4);
        assertThat(publisher.messages.get(0)[0]).isEqualTo(OutboxRelay.JOBS_REQUESTED_TOPIC);
        assertThat(publisher.messages.get(0)[2]).contains("AUTHORIZED", "grant-");
        assertThat(publisher.messages.get(1)[0]).isEqualTo(OutboxRelay.OPERATIONS_AUDIT_TOPIC);
        assertThat(publisher.messages.get(3)[0]).isEqualTo(OutboxRelay.OPERATIONS_AUDIT_TOPIC);
        long previous = -1;
        for (String[] message : publisher.messages) {
            long key = Long.parseLong(message[1]);
            assertThat(key).isGreaterThan(previous);
            previous = key;
        }
        // A second run has nothing to send.
        assertThat(relay.relayOnce(100)).isZero();
        assertThat(publisher.messages).hasSize(4);
    }

    @Test
    void aFailedPublishLeavesTheRowPendingAndReplaysAtLeastOnce() throws Exception {
        service.submit(request("host.cpu.inspect", "agent-ai"));
        RecordingPublisher failing = new RecordingPublisher();
        failing.failOn = 1;
        OutboxRelay relay = new OutboxRelay(dataSource, failing);
        OutboxRelay.Failure failure = org.junit.jupiter.api.Assertions.assertThrows(
                OutboxRelay.Failure.class, () -> relay.relayOnce(100));
        assertThat(failure.publishedBeforeFailure()).isEqualTo(1);
        assertThat(relay.pendingCount()).isEqualTo(3);

        RecordingPublisher retry = new RecordingPublisher();
        assertThat(new OutboxRelay(dataSource, retry).relayOnce(100)).isEqualTo(3);
        // The first message is delivered twice across runs: at-least-once, so
        // the consumer must dedupe on the stable outbox key.
        assertThat(retry.messages).hasSize(3);
        assertThat(retry.messages.get(0)[1]).isEqualTo(failing.messages.get(1)[1]);
    }
}
