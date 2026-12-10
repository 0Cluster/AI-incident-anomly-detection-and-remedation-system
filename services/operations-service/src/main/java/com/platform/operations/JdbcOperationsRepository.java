package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.platform.operations.Model.Approval;
import com.platform.operations.Model.AuditEvent;
import com.platform.operations.Model.Job;
import com.platform.operations.Model.JobRequest;
import com.platform.operations.Model.OperationDefinition;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * MySQL-backed repository.
 *
 * <p>Every mutation is one transaction. Creating a job writes the job row, the
 * audit events, and the outbox event together, so there is no window in which a
 * job exists without its dispatch event. This is a single-database transaction,
 * not a distributed transaction across Kafka or a remote agent.</p>
 */
public final class JdbcOperationsRepository implements OperationsRepository {
    private final DataSource dataSource;
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

    public JdbcOperationsRepository(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public void saveOperation(OperationDefinition definition) {
        execute(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO operations_definitions "
                            + "(operation_id, operation_version, risk_class, required_capability, approval_required) "
                            + "VALUES (?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE risk_class = VALUES(risk_class), "
                            + "required_capability = VALUES(required_capability), "
                            + "approval_required = VALUES(approval_required)")) {
                statement.setString(1, definition.operationId());
                statement.setInt(2, definition.version());
                statement.setString(3, definition.riskClass());
                statement.setString(4, definition.capability());
                statement.setBoolean(5, definition.approvalRequired());
                statement.executeUpdate();
            }
            return null;
        });
    }

    @Override
    public List<OperationDefinition> operations() {
        return query(connection -> {
            List<OperationDefinition> result = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT operation_id, operation_version, risk_class, required_capability, approval_required "
                            + "FROM operations_definitions ORDER BY operation_id")) {
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        result.add(new OperationDefinition(
                                rows.getString(1), rows.getInt(2), rows.getString(3),
                                rows.getString(4), rows.getBoolean(5)));
                    }
                }
            }
            return result;
        });
    }

    @Override
    public Job job(String tenantId, String jobId) {
        return query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    jobSelect() + " WHERE tenant_id = ? AND job_id = ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, jobId);
                try (ResultSet rows = statement.executeQuery()) {
                    return rows.next() ? job(rows) : null;
                }
            }
        });
    }

    @Override
    public List<Job> jobs(String tenantId) {
        return query(connection -> {
            List<Job> result = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(
                    jobSelect() + " WHERE tenant_id = ? ORDER BY created_at, job_id")) {
                statement.setString(1, tenantId);
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        result.add(job(rows));
                    }
                }
            }
            return result;
        });
    }

    @Override
    public Job jobByIntent(String tenantId, String intentDigest) {
        return query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    jobSelect() + " WHERE tenant_id = ? AND intent_digest = ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, intentDigest);
                try (ResultSet rows = statement.executeQuery()) {
                    return rows.next() ? job(rows) : null;
                }
            }
        });
    }

    @Override
    public Approval approval(String tenantId, String approvalId) {
        return query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT a.approval_id, a.job_id, a.proposal_digest, a.approver, a.approved, "
                            + "a.reason, a.decided_at, a.revoked_at, a.revoked_by, "
                            + "a.revocation_reason FROM operation_approvals a "
                            + "JOIN operation_jobs j ON j.job_id = a.job_id "
                            + "WHERE j.tenant_id = ? AND a.approval_id = ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, approvalId);
                try (ResultSet rows = statement.executeQuery()) {
                    return rows.next() ? approval(rows) : null;
                }
            }
        });
    }

    @Override
    public List<Approval> approvals(String tenantId) {
        return query(connection -> {
            List<Approval> result = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT a.approval_id, a.job_id, a.proposal_digest, a.approver, a.approved, "
                            + "a.reason, a.decided_at, a.revoked_at, a.revoked_by, "
                            + "a.revocation_reason FROM operation_approvals a "
                            + "JOIN operation_jobs j ON j.job_id = a.job_id "
                            + "WHERE j.tenant_id = ? ORDER BY a.decided_at")) {
                statement.setString(1, tenantId);
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        result.add(approval(rows));
                    }
                }
            }
            return result;
        });
    }

    @Override
    public List<AuditEvent> audit(String tenantId) {
        return query(connection -> {
            List<AuditEvent> result = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT sequence, tenant_id, event_type, job_id, detail, recorded_at "
                            + "FROM operation_audit_events WHERE tenant_id = ? ORDER BY sequence")) {
                statement.setString(1, tenantId);
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        result.add(new AuditEvent(
                                rows.getLong(1), rows.getString(2), rows.getString(3),
                                rows.getString(4), rows.getString(5),
                                rows.getTimestamp(6).toInstant()));
                    }
                }
            }
            return result;
        });
    }

    @Override
    public List<AuditEvent> auditForJob(String tenantId, String jobId, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit_invalid");
        }
        return query(connection -> {
            List<AuditEvent> result = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT sequence, tenant_id, event_type, job_id, detail, recorded_at "
                            + "FROM operation_audit_events WHERE tenant_id = ? AND job_id = ? "
                            + "ORDER BY sequence LIMIT ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, jobId);
                statement.setInt(3, limit);
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        result.add(new AuditEvent(
                                rows.getLong(1), rows.getString(2), rows.getString(3),
                                rows.getString(4), rows.getString(5),
                                rows.getTimestamp(6).toInstant()));
                    }
                }
            }
            return result;
        });
    }

    @Override
    public void createJob(Job job, List<AuditEvent> events) {
        execute(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO operation_jobs (job_id, tenant_id, host_id, agent_id, proposer, "
                            + "operation_id, operation_version, parameter_hash, arguments_json, "
                            + "playbook_version, intent_digest, state, policy_version, decision_id, "
                            + "approval_id, grant_id, created_at) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
                JobRequest request = job.request();
                statement.setString(1, job.jobId());
                statement.setString(2, request.tenantId());
                statement.setString(3, request.hostId());
                statement.setString(4, request.agentId());
                statement.setString(5, request.proposer());
                statement.setString(6, request.operationId());
                statement.setInt(7, request.operationVersion());
                statement.setString(8, request.parameterHash());
                statement.setString(9, mapper.writeValueAsString(request.arguments()));
                statement.setInt(10, request.playbookVersion());
                statement.setString(11, IntentDigest.of(request));
                statement.setString(12, job.state());
                statement.setInt(13, Integer.parseInt(job.policyVersion()));
                statement.setString(14, job.decisionId());
                statement.setString(15, job.approvalId());
                statement.setString(16, job.grantId());
                statement.setTimestamp(17, Timestamp.from(job.createdAt()));
                statement.executeUpdate();
            }
            // Only an actually authorized job reaches the execution topic. An
            // awaiting-approval job is published after the approval decision.
            if ("AUTHORIZED".equals(job.state())) {
                insertOutbox(
                        connection,
                        job.request().tenantId(),
                        job.jobId(),
                        JobAuthorizedEvent.EVENT_TYPE,
                        "job:" + job.jobId() + ":authorized",
                        JobAuthorizedEvent.payload(job),
                        job.createdAt());
            }
            insertAudit(connection, events);
            return null;
        });
    }

    @Override
    public void decideApproval(Approval approval, Job job, List<AuditEvent> events) {
        execute(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO operation_approvals (approval_id, job_id, proposal_digest, approver, "
                            + "proposer, approved, reason, decided_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")) {
                statement.setString(1, approval.approvalId());
                statement.setString(2, approval.jobId());
                statement.setString(3, approval.digest());
                statement.setString(4, approval.approver());
                statement.setString(5, job.request().proposer());
                statement.setBoolean(6, approval.approved());
                statement.setString(7, approval.reason());
                statement.setTimestamp(8, Timestamp.from(approval.decidedAt()));
                statement.executeUpdate();
            }
            updateJobRow(connection, job);
            if (approval.approved()) {
                insertOutbox(
                        connection,
                        job.request().tenantId(),
                        job.jobId(),
                        JobAuthorizedEvent.EVENT_TYPE,
                        "job:" + job.jobId() + ":authorized",
                        JobAuthorizedEvent.payload(job),
                        approval.decidedAt());
            }
            insertAudit(connection, events);
            return null;
        });
    }

    @Override
    public void saveInvestigation(Model.InvestigationRecord investigation) {
        execute(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO ai_investigations (tenant_id, incident_id, status, "
                            + "root_cause, summary_json, trace_id, requested_by, created_at, "
                            + "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE status = VALUES(status), "
                            + "root_cause = VALUES(root_cause), "
                            + "summary_json = VALUES(summary_json), "
                            + "trace_id = VALUES(trace_id), "
                            + "updated_at = VALUES(updated_at)")) {
                statement.setString(1, investigation.tenantId());
                statement.setString(2, investigation.incidentId());
                statement.setString(3, investigation.status());
                statement.setString(4, investigation.rootCause());
                statement.setString(5, mapper.writeValueAsString(investigation.summary()));
                statement.setString(6, investigation.traceId());
                statement.setString(7, investigation.requestedBy());
                statement.setTimestamp(8, Timestamp.from(investigation.createdAt()));
                statement.setTimestamp(9, Timestamp.from(investigation.updatedAt()));
                statement.executeUpdate();
            }
            return null;
        });
    }

    @Override
    public Model.InvestigationRecord investigation(String tenantId, String incidentId) {
        return query(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT tenant_id, incident_id, status, root_cause, summary_json, "
                            + "trace_id, requested_by, created_at, updated_at "
                            + "FROM ai_investigations WHERE tenant_id = ? AND incident_id = ?")) {
                statement.setString(1, tenantId);
                statement.setString(2, incidentId);
                try (ResultSet rows = statement.executeQuery()) {
                    return rows.next() ? investigation(rows) : null;
                }
            }
        });
    }

    @Override
    public java.util.List<Model.InvestigationRecord> investigations(
            String tenantId, int limit, int offset) {
        return query(connection -> {
            java.util.List<Model.InvestigationRecord> result = new java.util.ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT tenant_id, incident_id, status, root_cause, summary_json, "
                            + "trace_id, requested_by, created_at, updated_at "
                            + "FROM ai_investigations WHERE tenant_id = ? "
                            + "ORDER BY created_at DESC LIMIT ? OFFSET ?")) {
                statement.setString(1, tenantId);
                statement.setInt(2, Math.max(1, Math.min(limit, 200)));
                statement.setInt(3, Math.max(0, Math.min(offset, 1_000_000)));
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        result.add(investigation(rows));
                    }
                }
            }
            return java.util.List.copyOf(result);
        });
    }

    @SuppressWarnings("unchecked")
    private Model.InvestigationRecord investigation(ResultSet rows) throws SQLException {
        java.util.Map<String, Object> summary;
        try {
            summary = mapper.readValue(rows.getString("summary_json"), java.util.Map.class);
        } catch (com.fasterxml.jackson.core.JsonProcessingException error) {
            throw new SQLException("invalid investigation summary", error);
        }
        return new Model.InvestigationRecord(
                rows.getString("tenant_id"),
                rows.getString("incident_id"),
                rows.getString("status"),
                rows.getString("root_cause"),
                summary,
                rows.getString("trace_id"),
                rows.getString("requested_by"),
                rows.getTimestamp("created_at").toInstant(),
                rows.getTimestamp("updated_at").toInstant());
    }

    @Override
    public void revokeApproval(Approval approval, Job job, List<AuditEvent> events) {
        execute(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    "UPDATE operation_approvals SET revoked_at = ?, revoked_by = ?, "
                            + "revocation_reason = ? WHERE approval_id = ? AND revoked_at IS NULL")) {
                statement.setTimestamp(1, Timestamp.from(approval.revokedAt()));
                statement.setString(2, approval.revokedBy());
                statement.setString(3, approval.revocationReason());
                statement.setString(4, approval.approvalId());
                statement.executeUpdate();
            }
            updateJobRow(connection, job);
            insertAudit(connection, events);
            return null;
        });
    }

    @Override
    public void updateJob(Job job, List<AuditEvent> events) {
        execute(connection -> {
            updateJobRow(connection, job);
            insertAudit(connection, events);
            return null;
        });
    }

    @Override
    public void recordAudit(String tenantId, List<AuditEvent> events) {
        execute(connection -> {
            insertAudit(connection, events);
            return null;
        });
    }

    private void updateJobRow(Connection connection, Job job) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE operation_jobs SET state = ?, decision_id = ?, approval_id = ?, grant_id = ? "
                        + "WHERE job_id = ? AND tenant_id = ?")) {
            statement.setString(1, job.state());
            statement.setString(2, job.decisionId());
            statement.setString(3, job.approvalId());
            statement.setString(4, job.grantId());
            statement.setString(5, job.jobId());
            statement.setString(6, job.request().tenantId());
            if (statement.executeUpdate() != 1) {
                throw new SQLException("job update affected no row");
            }
        }
    }

    private void insertAudit(Connection connection, List<AuditEvent> events) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO operation_audit_events "
                        + "(tenant_id, sequence, job_id, event_type, detail, recorded_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?)")) {
            for (AuditEvent event : events) {
                statement.setString(1, event.tenantId());
                statement.setLong(2, event.sequence());
                statement.setString(3, event.jobId());
                statement.setString(4, event.type());
                statement.setString(5, event.detail());
                statement.setTimestamp(6, Timestamp.from(event.at()));
                statement.addBatch();
            }
            statement.executeBatch();
        }
        for (AuditEvent event : events) {
            insertOutbox(
                    connection,
                    event.tenantId(),
                    event.jobId(),
                    "audit." + event.type(),
                    "audit:" + event.tenantId() + ":" + event.sequence(),
                    Map.of(
                            "sequence", event.sequence(),
                            "tenant_id", event.tenantId(),
                            "job_id", event.jobId(),
                            "type", event.type(),
                            "detail", event.detail() == null ? "" : event.detail(),
                            "at", event.at().toString()),
                    event.at());
        }
    }

    private void insertOutbox(
            Connection connection,
            String tenantId,
            String jobId,
            String eventType,
            String dedupeKey,
            Map<String, Object> payload,
            Instant at) throws SQLException {
        try (PreparedStatement outbox = connection.prepareStatement(
                "INSERT INTO operation_outbox "
                        + "(tenant_id, job_id, event_type, dedupe_key, payload_json, created_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?) "
                        + "ON DUPLICATE KEY UPDATE payload_json = VALUES(payload_json)")) {
            outbox.setString(1, tenantId);
            outbox.setString(2, jobId == null ? "" : jobId);
            outbox.setString(3, eventType);
            outbox.setString(4, dedupeKey);
            outbox.setString(5, mapper.writeValueAsString(payload));
            outbox.setTimestamp(6, Timestamp.from(at));
            outbox.executeUpdate();
        } catch (com.fasterxml.jackson.core.JsonProcessingException error) {
            throw new SQLException("payload serialization failed", error);
        }
    }

    private static String jobSelect() {
        return "SELECT job_id, tenant_id, host_id, agent_id, proposer, operation_id, "
                + "operation_version, parameter_hash, arguments_json, playbook_version, state, "
                + "policy_version, decision_id, approval_id, grant_id, created_at, intent_digest "
                + "FROM operation_jobs";
    }

    private Job job(ResultSet rows) throws SQLException {
        Map<String, Object> arguments = Map.of();
        String argumentsJson = rows.getString("arguments_json");
        if (argumentsJson != null && !argumentsJson.isBlank()) {
            try {
                arguments = mapper.readValue(
                        argumentsJson,
                        new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {});
            } catch (com.fasterxml.jackson.core.JsonProcessingException error) {
                throw new SQLException("stored job arguments are invalid", error);
            }
        }
        JobRequest request = new JobRequest(
                rows.getString("tenant_id"),
                rows.getString("host_id"),
                rows.getString("agent_id"),
                rows.getString("operation_id"),
                rows.getInt("operation_version"),
                rows.getString("parameter_hash"),
                rows.getInt("playbook_version"),
                rows.getString("proposer"),
                arguments);
        return new Job(
                rows.getString("job_id"), request, rows.getString("state"),
                Integer.toString(rows.getInt("policy_version")), rows.getString("decision_id"),
                rows.getString("approval_id"), rows.getString("grant_id"),
                rows.getTimestamp("created_at").toInstant());
    }

    private static Approval approval(ResultSet rows) throws SQLException {
        Timestamp revokedAt = rows.getTimestamp(8);
        return new Approval(
                rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4),
                rows.getBoolean(5), rows.getString(6), rows.getTimestamp(7).toInstant(),
                revokedAt == null ? null : revokedAt.toInstant(),
                rows.getString(9),
                rows.getString(10));
    }

    private interface Tx<T> {
        T run(Connection connection) throws Exception;
    }

    private <T> T execute(Tx<T> work) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (Exception error) {
                connection.rollback();
                if (error instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new IllegalStateException("database_error", error);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException error) {
            throw new IllegalStateException("database_error", error);
        }
    }

    private <T> T query(Tx<T> work) {
        return execute(work);
    }
}
