package com.platform.operations;

import com.platform.operations.Model.Approval;
import com.platform.operations.Model.AuditEvent;
import com.platform.operations.Model.Job;
import com.platform.operations.Model.OperationDefinition;

import java.util.List;

/**
 * Durable boundary for the operations facade.
 *
 * <p>Mutations take their audit events with them so an implementation can write
 * the job state and its audit/outbox records in one transaction.</p>
 */
public interface OperationsRepository {
    void saveOperation(OperationDefinition definition);

    List<OperationDefinition> operations();

    Job job(String tenantId, String jobId);

    List<Job> jobs(String tenantId);

    Job jobByIntent(String tenantId, String intentDigest);

    Approval approval(String tenantId, String approvalId);

    List<Approval> approvals(String tenantId);

    List<AuditEvent> audit(String tenantId);

    /** Bounded audit trail for one tenant-scoped job, oldest first. */
    List<AuditEvent> auditForJob(String tenantId, String jobId, int limit);

    /** Persist a new job, its outbox event, and its audit events atomically. */
    void createJob(Job job, List<AuditEvent> events);

    /** Persist an approval decision and the resulting job state atomically. */
    void decideApproval(Approval approval, Job job, List<AuditEvent> events);

    /** Insert or replace one bounded AI investigation record. */
    void saveInvestigation(Model.InvestigationRecord investigation);

    Model.InvestigationRecord investigation(String tenantId, String incidentId);

    java.util.List<Model.InvestigationRecord> investigations(
            String tenantId, int limit, int offset);

    /** Revoke an approved approval, cancel its job, and audit atomically. */
    void revokeApproval(Approval approval, Job job, List<AuditEvent> events);

    /** Persist a job state change and its audit events atomically. */
    void updateJob(Job job, List<AuditEvent> events);

    /** Audit-only event, for a rejected submission with no job. */
    void recordAudit(String tenantId, List<AuditEvent> events);
}
