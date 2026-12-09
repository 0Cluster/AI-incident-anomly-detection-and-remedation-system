package com.platform.operations;

import com.platform.operations.Model.Approval;
import com.platform.operations.Model.AuditEvent;
import com.platform.operations.Model.Job;
import com.platform.operations.Model.OperationDefinition;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Process-local repository used by default tests and the offline facade. */
public final class InMemoryOperationsRepository implements OperationsRepository {
    private final Map<String, OperationDefinition> operations = new LinkedHashMap<>();
    private final Map<String, Job> jobs = new LinkedHashMap<>();
    private final Map<String, Approval> approvals = new LinkedHashMap<>();
    private final List<AuditEvent> audit = new ArrayList<>();

    @Override
    public synchronized void saveOperation(OperationDefinition definition) {
        operations.put(definition.operationId(), definition);
    }

    @Override
    public synchronized List<OperationDefinition> operations() {
        return List.copyOf(operations.values());
    }

    @Override
    public synchronized Job job(String tenantId, String jobId) {
        Job job = jobs.get(jobId);
        return job != null && job.request().tenantId().equals(tenantId) ? job : null;
    }

    @Override
    public synchronized List<Job> jobs(String tenantId) {
        return jobs.values().stream()
                .filter(job -> job.request().tenantId().equals(tenantId))
                .toList();
    }

    @Override
    public synchronized Job jobByIntent(String tenantId, String intentDigest) {
        return jobs.values().stream()
                .filter(job -> job.request().tenantId().equals(tenantId)
                        && IntentDigest.of(job.request()).equals(intentDigest))
                .findFirst()
                .orElse(null);
    }

    @Override
    public synchronized Approval approval(String tenantId, String approvalId) {
        Approval approval = approvals.get(approvalId);
        Job job = approval == null ? null : job(tenantId, approval.jobId());
        return job == null ? null : approval;
    }

    @Override
    public synchronized List<Approval> approvals(String tenantId) {
        return approvals.values().stream()
                .filter(approval -> {
                    Job job = jobs.get(approval.jobId());
                    return job != null && job.request().tenantId().equals(tenantId);
                })
                .toList();
    }

    @Override
    public synchronized List<AuditEvent> audit(String tenantId) {
        return audit.stream()
                .filter(event -> event.tenantId().equals(tenantId))
                .toList();
    }

    @Override
    public synchronized List<AuditEvent> auditForJob(String tenantId, String jobId, int limit) {
        return audit.stream()
                .filter(event -> event.tenantId().equals(tenantId)
                        && jobId.equals(event.jobId()))
                .limit(limit)
                .toList();
    }

    @Override
    public synchronized void createJob(Job job, List<AuditEvent> events) {
        jobs.put(job.jobId(), job);
        audit.addAll(events);
    }

    @Override
    public synchronized void decideApproval(Approval approval, Job job, List<AuditEvent> events) {
        approvals.put(approval.approvalId(), approval);
        jobs.put(job.jobId(), job);
        audit.addAll(events);
    }

    private final java.util.Map<String, Model.InvestigationRecord> investigations =
            new java.util.LinkedHashMap<>();

    @Override
    public synchronized void saveInvestigation(Model.InvestigationRecord investigation) {
        investigations.put(
                investigation.tenantId() + "\u001f" + investigation.incidentId(), investigation);
        while (investigations.size() > 10_000) {
            investigations.remove(investigations.keySet().iterator().next());
        }
    }

    @Override
    public synchronized Model.InvestigationRecord investigation(
            String tenantId, String incidentId) {
        return investigations.get(tenantId + "\u001f" + incidentId);
    }

    @Override
    public synchronized java.util.List<Model.InvestigationRecord> investigations(
            String tenantId, int limit, int offset) {
        java.util.List<Model.InvestigationRecord> matches = investigations.values().stream()
                .filter(record -> record.tenantId().equals(tenantId))
                .toList();
        int bounded = Math.max(1, Math.min(limit, 200));
        int start = Math.max(0, Math.min(offset, matches.size()));
        return matches.subList(start, Math.min(matches.size(), start + bounded));
    }

    @Override
    public synchronized void revokeApproval(Approval approval, Job job, List<AuditEvent> events) {
        approvals.put(approval.approvalId(), approval);
        jobs.put(job.jobId(), job);
        audit.addAll(events);
    }

    @Override
    public synchronized void updateJob(Job job, List<AuditEvent> events) {
        jobs.put(job.jobId(), job);
        audit.addAll(events);
    }

    @Override
    public synchronized void recordAudit(String tenantId, List<AuditEvent> events) {
        audit.addAll(events);
    }
}
