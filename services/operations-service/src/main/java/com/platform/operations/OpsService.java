package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.operations.Model.Approval;
import com.platform.operations.Model.ApprovalRequest;
import com.platform.operations.Model.AuditEvent;
import com.platform.operations.Model.Job;
import com.platform.operations.Model.JobRequest;
import com.platform.operations.Model.OperationDefinition;
import com.platform.operations.Model.PolicyDecision;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Deterministic in-process control-plane contract facade.
 *
 * <p>This is not a deployed control plane and it is not connected to the Rust
 * agent transport. It exists to pin the versioned REST contract, the policy
 * boundary, and the human-approval flow. A production adapter must replace the
 * in-memory store with MySQL and the opaque grant reference with a real signed
 * grant from a protected signing component.</p>
 */
public final class OpsService {
    public static final String POLICY_VERSION = "3";
    private static final String ALLOW = "ALLOW";
    private static final String DENY = "DENY";
    private static final String REQUIRE_APPROVAL = "REQUIRE_APPROVAL";

    private final ObjectMapper mapper;
    private final Map<String, OperationDefinition> operations = new ConcurrentHashMap<>();
    private final Map<String, Job> jobs = new ConcurrentHashMap<>();
    private final Map<String, Approval> approvals = new ConcurrentHashMap<>();
    private final List<AuditEvent> audit = new ArrayList<>();
    private long auditSequence;

    public OpsService(ObjectMapper mapper) {
        this.mapper = mapper;
        register(new OperationDefinition("host.cpu.inspect", 1, "R0", "r0_diagnostics", false));
        register(new OperationDefinition("host.memory.inspect", 1, "R0", "r0_diagnostics", false));
        register(new OperationDefinition("host.disk.inspect", 1, "R0", "r0_diagnostics", false));
        register(new OperationDefinition("host.filesystem.inspect", 1, "R0", "r0_diagnostics", false));
        register(new OperationDefinition("host.network.inspect", 1, "R0", "r0_diagnostics", false));
        register(new OperationDefinition("host.uptime.inspect", 1, "R0", "r0_diagnostics", false));
        register(new OperationDefinition("service.restart", 1, "R3", "service_control", true));
        register(new OperationDefinition("config.apply", 1, "R4", "configuration_write", true));
    }

    public void register(OperationDefinition definition) {
        operations.put(definition.operationId(), definition);
    }

    public List<OperationDefinition> operations() {
        return List.copyOf(operations.values());
    }

    public Job job(String tenantId, String jobId) {
        Job job = jobs.get(jobId);
        return job != null && job.request().tenantId().equals(tenantId) ? job : null;
    }

    public List<Job> jobs(String tenantId) {
        return jobs.values().stream()
                .filter(job -> job.request().tenantId().equals(tenantId))
                .toList();
    }

    public Approval approval(String tenantId, String approvalId) {
        Approval approval = approvals.get(approvalId);
        Job job = approval == null ? null : job(tenantId, approval.jobId());
        return job == null ? null : approval;
    }

    public List<Approval> approvals(String tenantId) {
        return approvals.values().stream()
                .filter(approval -> {
                    Job job = jobs.get(approval.jobId());
                    return job != null && job.request().tenantId().equals(tenantId);
                })
                .toList();
    }

    public List<AuditEvent> audit(String tenantId) {
        synchronized (audit) {
            return audit.stream()
                    .filter(event -> {
                        Job job = jobs.get(event.jobId());
                        return job != null && job.request().tenantId().equals(tenantId);
                    })
                    .toList();
        }
    }

    public synchronized Job submit(JobRequest request) {
        requireText(request.tenantId(), "tenant_id");
        requireText(request.hostId(), "host_id");
        requireText(request.agentId(), "agent_id");
        requireText(request.operationId(), "operation_id");
        requireText(request.parameterHash(), "parameter_hash");
        requireText(request.proposer(), "proposer");
        if (request.playbookVersion() < 1 || request.operationVersion() < 1) {
            throw new IllegalArgumentException("invalid_field:version");
        }
        OperationDefinition definition = operations.get(request.operationId());
        if (definition == null || definition.version() != request.operationVersion()) {
            throw new IllegalArgumentException("unsupported_operation");
        }

        // Idempotent resubmission: never mint a second grant for the same
        // tenant/host/agent/operation/parameter/playbook intent.
        String digest = digest(request);
        for (Job existing : jobs.values()) {
            if (digest(existing.request()).equals(digest)) {
                return existing;
            }
        }

        PolicyDecision decision = evaluate(definition);
        String decisionId = "dec-" + UUID.randomUUID();
        String jobId = "job-" + UUID.randomUUID();
        if (DENY.equals(decision.effect())) {
            appendAudit("policy_denied", "", decisionId + ":" + request.operationId());
            throw new PolicyDeniedException(decision);
        }

        String state = REQUIRE_APPROVAL.equals(decision.effect()) ? "AWAITING_APPROVAL" : "AUTHORIZED";
        String grantId = "AUTHORIZED".equals(state) ? "grant-" + UUID.randomUUID() : null;
        Job job = new Job(jobId, request, state, POLICY_VERSION, decisionId, null, grantId, Instant.now());
        jobs.put(jobId, job);
        appendAudit("job_created", jobId, request.operationId());
        appendAudit("policy_decision", jobId, decision.effect() + ":" + decision.reasonCode());
        if (grantId != null) {
            appendAudit("grant_issued", jobId, grantId);
        }
        return job;
    }

    public synchronized Job approve(String tenantId, String jobId, String approver, ApprovalRequest request) {
        requireText(approver, "approver");
        Job job = job(tenantId, jobId);
        if (job == null) {
            throw new IllegalArgumentException("job_not_found");
        }
        if (approver.equals(job.request().proposer())) {
            throw new IllegalArgumentException("separation_of_duties");
        }
        if (!"AWAITING_APPROVAL".equals(job.state())) {
            throw new IllegalStateException("job_not_awaiting_approval");
        }
        if (request == null || request.expectedDigest() == null
                || !request.expectedDigest().equals(digest(job.request()))) {
            throw new IllegalArgumentException("approval_digest_mismatch");
        }
        String approvalId = "appr-" + UUID.randomUUID();
        String state = request.approved() ? "AUTHORIZED" : "DENIED";
        String grantId = request.approved() ? "grant-" + UUID.randomUUID() : null;
        Job updated = new Job(
                job.jobId(), job.request(), state, job.policyVersion(), job.decisionId(),
                approvalId, grantId, job.createdAt());
        jobs.put(jobId, updated);
        Approval approval = new Approval(
                approvalId, jobId, request.expectedDigest(), approver, request.approved(),
                request.reason() == null ? "" : request.reason(), Instant.now());
        approvals.put(approvalId, approval);
        appendAudit("approval_decision", jobId, (request.approved() ? "approved" : "rejected") + ":" + approver);
        if (grantId != null) {
            appendAudit("grant_issued", jobId, grantId);
        }
        return updated;
    }

    public synchronized Job cancel(String tenantId, String jobId, String reason) {
        Job job = job(tenantId, jobId);
        if (job == null) {
            throw new IllegalArgumentException("job_not_found");
        }
        if (job.state().equals("SUCCEEDED") || job.state().equals("FAILED")
                || job.state().equals("CANCELLED")) {
            throw new IllegalStateException("terminal_job");
        }
        Job updated = new Job(
                job.jobId(), job.request(), "CANCELLED", job.policyVersion(), job.decisionId(),
                job.approvalId(), null, job.createdAt());
        jobs.put(jobId, updated);
        appendAudit("job_cancelled", jobId, reason == null ? "operator" : reason);
        return updated;
    }

    private PolicyDecision evaluate(OperationDefinition definition) {
        String risk = definition.riskClass();
        if ("R0".equals(risk)) {
            return new PolicyDecision("pol-r0", ALLOW, risk, POLICY_VERSION, "r0_read_only");
        }
        if ("R4".equals(risk)) {
            return new PolicyDecision("pol-r4", DENY, risk, POLICY_VERSION, "high_risk_denied");
        }
        return new PolicyDecision(
                "pol-" + risk.toLowerCase(Locale.ROOT), REQUIRE_APPROVAL, risk, POLICY_VERSION,
                "sensitive_operation");
    }

    private String digest(JobRequest request) {
        try {
            Map<String, Object> canonical = new LinkedHashMap<>();
            canonical.put("agent_id", request.agentId());
            canonical.put("host_id", request.hostId());
            canonical.put("operation_id", request.operationId());
            canonical.put("operation_version", request.operationVersion());
            canonical.put("parameter_hash", request.parameterHash());
            canonical.put("playbook_version", request.playbookVersion());
            canonical.put("tenant_id", request.tenantId());
            byte[] bytes = mapper.writeValueAsBytes(canonical);
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(bytes);
            StringBuilder out = new StringBuilder(hash.length * 2);
            for (byte value : hash) {
                out.append(String.format("%02x", value));
            }
            return out.toString();
        } catch (Exception error) {
            throw new IllegalStateException("digest_failed", error);
        }
    }

    public String digestFor(String jobId) {
        Job job = jobs.get(jobId);
        return job == null ? null : digest(job.request());
    }

    private void requireText(String value, String field) {
        if (value == null || value.isBlank() || value.length() > 256) {
            throw new IllegalArgumentException("invalid_field:" + field);
        }
    }

    private void appendAudit(String type, String jobId, String detail) {
        audit.add(new AuditEvent(auditSequence++, type, jobId, detail, Instant.now()));
    }

    public static final class PolicyDeniedException extends RuntimeException {
        private final PolicyDecision decision;

        public PolicyDeniedException(PolicyDecision decision) {
            super("policy_denied:" + decision.reasonCode());
            this.decision = decision;
        }

        public PolicyDecision decision() {
            return decision;
        }
    }
}
