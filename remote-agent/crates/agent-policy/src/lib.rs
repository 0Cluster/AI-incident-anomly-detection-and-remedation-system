//! Local, deterministic policy enforcement.
//!
//! Central policy can be unavailable or compromised. The agent therefore keeps
//! its own allowlist and refuses anything above R0 in this increment. The local
//! policy is intentionally small and versioned; it is not an OPA replacement.

use std::collections::BTreeSet;

use agent_protocol::{OperationId, OperationSpec, PolicyDecision, RiskClass};
use serde_json::Value;

pub const DEFAULT_POLICY_VERSION: &str = "local-r0-v1";

#[derive(Debug, Clone)]
pub struct LocalPolicy {
    policy_version: String,
    allowed: BTreeSet<OperationId>,
}

impl LocalPolicy {
    pub fn r0_diagnostics() -> Self {
        Self {
            policy_version: DEFAULT_POLICY_VERSION.to_owned(),
            allowed: OperationId::ALL.into_iter().collect(),
        }
    }

    pub fn with_allowed(
        policy_version: impl Into<String>,
        allowed: impl IntoIterator<Item = OperationId>,
    ) -> Self {
        Self {
            policy_version: policy_version.into(),
            allowed: allowed.into_iter().collect(),
        }
    }

    pub fn policy_version(&self) -> &str {
        &self.policy_version
    }

    pub fn evaluate(
        &self,
        operation: OperationId,
        request_version: u32,
        arguments: &Value,
    ) -> PolicyDecision {
        let spec = operation.spec();

        if request_version != spec.version {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation version is not supported by this agent",
            );
        }

        if !self.allowed.contains(&operation) {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation is not in the local allowlist",
            );
        }

        if spec.risk_class.rank() > RiskClass::R0.rank() {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation risk class requires central policy and approval",
            );
        }

        if spec.approval_required {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation requires approval that this local agent cannot grant",
            );
        }

        if operation.validate_arguments(arguments).is_err() {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation arguments are not permitted by local policy",
            );
        }

        PolicyDecision::allow(
            &self.policy_version,
            spec.risk_class,
            "operation is an allowlisted R0 read-only diagnostic",
        )
    }

    /// Evaluate an arbitrary spec. This is used for tests and future operations;
    /// the operation must still be in the local allowlist.
    pub fn evaluate_spec(
        &self,
        spec: OperationSpec,
        operation: OperationId,
        request_version: u32,
        arguments: &Value,
    ) -> PolicyDecision {
        if request_version != spec.version {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation version is not supported by this agent",
            );
        }
        if !self.allowed.contains(&operation) {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation is not in the local allowlist",
            );
        }
        if spec.risk_class.rank() > RiskClass::R0.rank() {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation risk class requires central policy and approval",
            );
        }
        if spec.approval_required {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation requires approval that this local agent cannot grant",
            );
        }
        if operation.validate_arguments(arguments).is_err() {
            return PolicyDecision::deny(
                &self.policy_version,
                Some(spec.risk_class),
                "operation arguments are not permitted by local policy",
            );
        }
        PolicyDecision::allow(
            &self.policy_version,
            spec.risk_class,
            "operation is an allowlisted R0 read-only diagnostic",
        )
    }
}

impl Default for LocalPolicy {
    fn default() -> Self {
        Self::r0_diagnostics()
    }
}

#[cfg(test)]
mod tests {
    use agent_protocol::{OperationSpec, PolicyDecisionKind};

    use super::*;

    #[test]
    fn default_policy_allows_every_r0_diagnostic() {
        let policy = LocalPolicy::default();
        for operation in OperationId::ALL {
            let decision = policy.evaluate(operation, 1, &serde_json::json!({}));
            assert_eq!(decision.decision, PolicyDecisionKind::Allow);
            assert_eq!(decision.risk_class, Some(RiskClass::R0));
            assert_eq!(decision.policy_version, DEFAULT_POLICY_VERSION);
        }
    }

    #[test]
    fn empty_allowlist_denies_known_operations() {
        let policy = LocalPolicy::with_allowed("empty-v1", []);
        let decision = policy.evaluate(OperationId::HostUptimeInspect, 1, &serde_json::json!({}));
        assert_eq!(decision.decision, PolicyDecisionKind::Deny);
        assert!(decision.reason.contains("allowlist"));
    }

    #[test]
    fn version_mismatch_is_denied() {
        let policy = LocalPolicy::default();
        let decision = policy.evaluate(OperationId::HostUptimeInspect, 2, &serde_json::json!({}));
        assert_eq!(decision.decision, PolicyDecisionKind::Deny);
        assert!(decision.reason.contains("version"));
    }

    #[test]
    fn arguments_are_checked_by_local_policy() {
        let policy = LocalPolicy::default();
        let decision = policy.evaluate(
            OperationId::HostUptimeInspect,
            1,
            &serde_json::json!({"sql": "SELECT 1"}),
        );
        assert_eq!(decision.decision, PolicyDecisionKind::Deny);
        assert!(decision.reason.contains("arguments"));
    }

    #[test]
    fn r1_spec_is_denied_even_when_allowlisted() {
        let policy = LocalPolicy::with_allowed("test-v1", [OperationId::HostUptimeInspect]);
        let spec = OperationSpec {
            id: "host.uptime.inspect",
            version: 1,
            risk_class: RiskClass::R1,
            description: "test",
            timeout_ms: 1_000,
            max_output_bytes: 1_024,
            idempotent: true,
            approval_required: false,
            verification: "test",
        };
        let decision = policy.evaluate_spec(
            spec,
            OperationId::HostUptimeInspect,
            1,
            &serde_json::json!({}),
        );
        assert_eq!(decision.decision, PolicyDecisionKind::Deny);
        assert!(decision.reason.contains("risk class"));
    }

    #[test]
    fn approval_required_spec_is_denied() {
        let policy = LocalPolicy::with_allowed("test-v1", [OperationId::HostUptimeInspect]);
        let spec = OperationSpec {
            id: "host.uptime.inspect",
            version: 1,
            risk_class: RiskClass::R0,
            description: "test",
            timeout_ms: 1_000,
            max_output_bytes: 1_024,
            idempotent: true,
            approval_required: true,
            verification: "test",
        };
        let decision = policy.evaluate_spec(
            spec,
            OperationId::HostUptimeInspect,
            1,
            &serde_json::json!({}),
        );
        assert_eq!(decision.decision, PolicyDecisionKind::Deny);
        assert!(decision.reason.contains("approval"));
    }
}
