package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.operations.Model.Approval;
import com.platform.operations.Model.ApprovalRequest;
import com.platform.operations.Model.AuditEvent;
import com.platform.operations.Model.Job;
import com.platform.operations.Model.JobRequest;
import com.platform.operations.Model.OperationDefinition;
import com.platform.operations.Model.PolicyDecision;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Deterministic control-plane contract facade.
 *
 * <p>Policy and approval rules live here; durable state lives behind
 * {@link OperationsRepository}. The in-memory repository is the default. A JDBC
 * repository can persist jobs, approvals, audit events, and an outbox record in
 * MySQL. This class never signs a grant: {@code grant_id} is an opaque reference
 * for a protected authority that is not part of this service.</p>
 */
public final class OpsService {
    public static final String POLICY_VERSION = "3";
    public static final int MAX_JOB_TIMELINE = 200;
    private static final String ALLOW = "ALLOW";
    private static final String DENY = "DENY";
    private static final String REQUIRE_APPROVAL = "REQUIRE_APPROVAL";

    private final ObjectMapper mapper;
    private final OperationsRepository repository;
    private final ApprovalThresholds thresholds;

    public OpsService(ObjectMapper mapper) {
        this(mapper, new InMemoryOperationsRepository());
    }

    public OpsService(ObjectMapper mapper, OperationsRepository repository) {
        this(mapper, repository, ApprovalThresholds.fromEnvironment());
    }

    public OpsService(
            ObjectMapper mapper, OperationsRepository repository, ApprovalThresholds thresholds) {
        this.mapper = mapper;
        this.repository = repository;
        this.thresholds = thresholds;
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
        repository.saveOperation(definition);
    }

    public List<OperationDefinition> operations() {
        return repository.operations();
    }

    public Job job(String tenantId, String jobId) {
        return repository.job(tenantId, jobId);
    }

    public List<Job> jobs(String tenantId) {
        return repository.jobs(tenantId);
    }

    public Approval approval(String tenantId, String approvalId) {
        return repository.approval(tenantId, approvalId);
    }

    public List<Approval> approvals(String tenantId) {
        return repository.approvals(tenantId);
    }

    public List<AuditEvent> audit(String tenantId) {
        return repository.audit(tenantId);
    }

    /** Bounded, tenant-scoped lifecycle trail for one job, oldest first. */
    public List<AuditEvent> jobTimeline(String tenantId, String jobId, int limit) {
        if (limit < 1 || limit > MAX_JOB_TIMELINE) {
            throw new IllegalArgumentException("limit_invalid");
        }
        return repository.auditForJob(tenantId, jobId, limit);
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
        OperationDefinition definition = repository.operations().stream()
                .filter(item -> item.operationId().equals(request.operationId()))
                .findFirst()
                .orElse(null);
        if (definition == null || definition.version() != request.operationVersion()) {
            throw new IllegalArgumentException("unsupported_operation");
        }
        CanonicalParameters.validateForOperation(request.operationId(), request.arguments());
        String computedHash = CanonicalParameters.hash(request.arguments());
        if (!computedHash.equals(request.parameterHash())) {
            throw new IllegalArgumentException("parameter_hash_mismatch");
        }

        String digest = IntentDigest.of(request);
        Job existing = repository.jobByIntent(request.tenantId(), digest);
        if (existing != null) {
            return existing;
        }

        PolicyDecision decision = evaluate(definition);
        String decisionId = "dec-" + UUID.randomUUID();
        String jobId = "job-" + UUID.randomUUID();
        if (DENY.equals(decision.effect())) {
            repository.recordAudit(
                    request.tenantId(),
                    auditEvents(request.tenantId(), "", List.of(
                            new PendingAudit("policy_denied", "", decisionId + ":" + request.operationId()))));
            throw new PolicyDeniedException(decision);
        }

        String state = REQUIRE_APPROVAL.equals(decision.effect()) ? "AWAITING_APPROVAL" : "AUTHORIZED";
        String grantId = "AUTHORIZED".equals(state) ? "grant-" + UUID.randomUUID() : null;
        Job job = new Job(jobId, request, state, POLICY_VERSION, decisionId, null, grantId, Instant.now());
        List<PendingAudit> pending = new ArrayList<>();
        pending.add(new PendingAudit("job_created", jobId, request.operationId()));
        pending.add(new PendingAudit("policy_decision", jobId, decision.effect() + ":" + decision.reasonCode()));
        if (grantId != null) {
            pending.add(new PendingAudit("grant_issued", jobId, grantId));
        }
        repository.createJob(job, auditEvents(request.tenantId(), jobId, pending));
        return job;
    }

    public synchronized Job approve(String tenantId, String jobId, String approver, ApprovalRequest request) {
        requireText(approver, "approver");
        Job job = repository.job(tenantId, jobId);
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
                || !request.expectedDigest().equals(IntentDigest.of(job.request()))) {
            throw new IllegalArgumentException("approval_digest_mismatch");
        }
        String riskClass = operations().stream()
                .filter(operation -> operation.operationId().equals(job.request().operationId()))
                .map(OperationDefinition::riskClass)
                .findFirst()
                .orElse("R1");
        int required = thresholds.required(riskClass);
        List<Approval> prior = repository.approvals(tenantId).stream()
                .filter(entry -> entry.jobId().equals(jobId) && !entry.revoked())
                .toList();
        if (prior.stream().anyMatch(entry -> entry.approver().equals(approver))) {
            throw new IllegalArgumentException("duplicate_approver");
        }
        long approvedCount = prior.stream().filter(Approval::approved).count()
                + (request.approved() ? 1 : 0);
        String approvalId = "appr-" + UUID.randomUUID();
        String state;
        if (!request.approved()) {
            // Any rejection is a veto.
            state = "DENIED";
        } else if (approvedCount >= required) {
            state = "AUTHORIZED";
        } else {
            state = "AWAITING_APPROVAL";
        }
        String grantId = state.equals("AUTHORIZED") ? "grant-" + UUID.randomUUID() : null;
        Job updated = new Job(
                job.jobId(), job.request(), state, job.policyVersion(), job.decisionId(),
                approvalId, grantId, job.createdAt());
        Approval approval = new Approval(
                approvalId, jobId, request.expectedDigest(), approver, request.approved(),
                request.reason() == null ? "" : request.reason(), Instant.now(),
                null, null, null);
        List<PendingAudit> pending = new ArrayList<>();
        pending.add(new PendingAudit(
                "approval_decision", jobId,
                (request.approved() ? "approved" : "rejected") + ":" + approver
                        + ":" + approvedCount + "/" + required));
        if (grantId != null) {
            pending.add(new PendingAudit("grant_issued", jobId, grantId));
        }
        repository.decideApproval(approval, updated, auditEvents(tenantId, jobId, pending));
        return updated;
    }

    /**
     * Revoke an approved approval before execution. The job is cancelled and
     * its grant reference cleared; the immutable audit trail records who and
     * why. Revoking twice is idempotent. A rejected approval, a terminal job,
     * or a revocation by the proposer is refused.
     */
    public synchronized Job revokeApproval(
            String tenantId, String approvalId, String operator, String reason) {
        requireText(operator, "operator");
        Approval approval = repository.approval(tenantId, approvalId);
        if (approval == null) {
            throw new IllegalArgumentException("approval_not_found");
        }
        Job job = repository.job(tenantId, approval.jobId());
        if (job == null) {
            throw new IllegalArgumentException("job_not_found");
        }
        if (approval.revoked()) {
            return job;
        }
        if (!approval.approved()) {
            throw new IllegalStateException("approval_not_revocable");
        }
        if (job.state().equals("SUCCEEDED") || job.state().equals("FAILED")
                || job.state().equals("CANCELLED")) {
            throw new IllegalStateException("terminal_job");
        }
        if (operator.equals(job.request().proposer())) {
            throw new IllegalArgumentException("separation_of_duties");
        }
        Instant now = Instant.now();
        Approval revoked = new Approval(
                approval.approvalId(), approval.jobId(), approval.digest(), approval.approver(),
                approval.approved(), approval.reason(), approval.decidedAt(), now, operator,
                reason == null ? "" : reason);
        Job cancelled = new Job(
                job.jobId(), job.request(), "CANCELLED", job.policyVersion(), job.decisionId(),
                job.approvalId(), null, job.createdAt());
        repository.revokeApproval(
                revoked,
                cancelled,
                auditEvents(tenantId, job.jobId(), List.of(
                        new PendingAudit("approval_revoked", job.jobId(), operator),
                        new PendingAudit("job_cancelled", job.jobId(), "approval_revoked"))));
        return cancelled;
    }

    public synchronized Job cancel(String tenantId, String jobId, String reason) {
        Job job = repository.job(tenantId, jobId);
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
        repository.updateJob(
                updated,
                auditEvents(
                        tenantId, jobId,
                        List.of(new PendingAudit("job_cancelled", jobId, reason == null ? "operator" : reason))));
        return updated;
    }

    /** Persist one bounded AI investigation record. */
    public void recordInvestigation(Model.InvestigationRecord investigation) {
        repository.saveInvestigation(investigation);
    }

    public Model.InvestigationRecord investigation(String tenantId, String incidentId) {
        return repository.investigation(tenantId, incidentId);
    }

    public List<Model.InvestigationRecord> investigations(
            String tenantId, int limit, int offset) {
        return repository.investigations(tenantId, limit, offset);
    }

    public String digestFor(String tenantId, String jobId) {
        Job job = repository.job(tenantId, jobId);
        return job == null ? null : IntentDigest.of(job.request());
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

    private List<AuditEvent> auditEvents(String tenantId, String jobId, List<PendingAudit> pending) {
        long base = repository.audit(tenantId).stream()
                .mapToLong(AuditEvent::sequence)
                .max()
                .orElse(-1) + 1;
        Instant at = Instant.now();
        List<AuditEvent> events = new ArrayList<>(pending.size());
        for (int index = 0; index < pending.size(); index++) {
            PendingAudit item = pending.get(index);
            events.add(new AuditEvent(
                    base + index, tenantId, item.type(), jobId, item.detail(), at));
        }
        return events;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank() || value.length() > 256) {
            throw new IllegalArgumentException("invalid_field:" + field);
        }
    }

    private record PendingAudit(String type, String jobId, String detail) {}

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
