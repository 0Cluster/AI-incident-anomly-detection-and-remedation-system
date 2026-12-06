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
            String proposer) {}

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

    public record AuditEvent(
            long sequence, String tenantId, String type, String jobId, String detail, Instant at) {}
}
