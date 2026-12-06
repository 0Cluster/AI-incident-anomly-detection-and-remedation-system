-- Approval revocation before execution.
--
-- The approval row keeps its original decision; revocation is recorded beside
-- it and the immutable audit trail holds the who/when/why. A revoked approval
-- can never authorize execution again.

ALTER TABLE operation_approvals
  ADD COLUMN revoked_at TIMESTAMP(3) NULL,
  ADD COLUMN revoked_by VARCHAR(128) NULL,
  ADD COLUMN revocation_reason VARCHAR(500) NULL,
  ADD KEY ix_approval_revoked (revoked_at);
