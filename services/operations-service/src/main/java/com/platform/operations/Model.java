package com.platform.operations;

import java.time.Instant;

/** Versioned value contracts for the operations REST facade. */
public final class Model {
    private Model() {}

    public record OperationDefinition(
            String operationId, int version, String riskClass, String capability, boolean approvalRequired) {}

    public record JobRequest(
            String tenantId,
            String hostId,
            String agentId,
            String operationId,
            int operationVersion,
            String parameterHash,
            int playbookVersion,
            String proposer,
            java.util.Map<String, Object> arguments) {

        public JobRequest {
            arguments = CanonicalParameters.immutable(arguments);
        }

        /** Backward-compatible constructor for operations without arguments. */
        public JobRequest(
                String tenantId,
                String hostId,
                String agentId,
                String operationId,
                int operationVersion,
                String parameterHash,
                int playbookVersion,
                String proposer) {
            this(tenantId, hostId, agentId, operationId, operationVersion, parameterHash,
                    playbookVersion, proposer, java.util.Map.of());
        }
    }

    public record Job(
            String jobId,
            JobRequest request,
            String state,
            String policyVersion,
            String decisionId,
            String approvalId,
            String grantId,
            Instant createdAt) {}

    public record ApprovalRequest(boolean approved, String reason, String expectedDigest) {}

    public record Approval(
            String approvalId,
            String jobId,
            String digest,
            String approver,
            boolean approved,
            String reason,
            Instant decidedAt,
            Instant revokedAt,
            String revokedBy,
            String revocationReason) {
        public Approval {
            if (revokedAt != null) {
                if (!approved) {
                    throw new IllegalArgumentException("a rejection cannot be revoked");
                }
                if (revokedBy == null || revokedBy.isBlank()) {
                    throw new IllegalArgumentException("revoked_by is required");
                }
            }
        }

        public boolean revoked() {
            return revokedAt != null;
        }

        /** Decision-only view used where revocation is irrelevant. */
        public Approval decided() {
            return new Approval(approvalId, jobId, digest, approver, approved, reason,
                    decidedAt, null, null, null);
        }
    }

    public record PolicyDecision(
            String decisionId, String effect, String riskClass, String policyVersion, String reasonCode) {}

    public record InvestigationRecord(
            String tenantId,
            String incidentId,
            String status,
            String rootCause,
            java.util.Map<String, Object> summary,
            String traceId,
            String requestedBy,
            Instant createdAt,
            Instant updatedAt) {
        public static final int MAX_STATUS = 32;
        public static final int MAX_ROOT_CAUSE = 32;

        public InvestigationRecord {
            if (tenantId == null || tenantId.isBlank() || tenantId.length() > 128
                    || incidentId == null || incidentId.isBlank() || incidentId.length() > 128) {
                throw new IllegalArgumentException("invalid investigation identity");
            }
            if (status == null || status.isBlank() || status.length() > MAX_STATUS
                    || rootCause == null || rootCause.length() > MAX_ROOT_CAUSE
                    || requestedBy == null || requestedBy.isBlank()
                    || requestedBy.length() > 128) {
                throw new IllegalArgumentException("invalid investigation field");
            }
            summary = java.util.Map.copyOf(summary);
            java.util.Objects.requireNonNull(createdAt, "created_at");
            java.util.Objects.requireNonNull(updatedAt, "updated_at");
        }
    }

    public record AuditEvent(
            long sequence, String tenantId, String type, String jobId, String detail, Instant at) {}
}
