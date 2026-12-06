package com.platform.operations;

/**
 * How many distinct human approvals each risk class needs.
 *
 * <p>Defaults are one for every class, preserving single-approval behavior.
 * A deployment raises them per environment; any rejection remains a veto and
 * the same approver can never count twice.</p>
 */
public record ApprovalThresholds(int r1, int r2, int r3) {
    public static final int MAX = 5;

    public ApprovalThresholds {
        for (int value : new int[] {r1, r2, r3}) {
            if (value < 1 || value > MAX) {
                throw new IllegalArgumentException("approval threshold out of bounds");
            }
        }
    }

    public static ApprovalThresholds fromEnvironment() {
        return new ApprovalThresholds(
                number("OPS_APPROVALS_R1", 1),
                number("OPS_APPROVALS_R2", 1),
                number("OPS_APPROVALS_R3", 1));
    }

    public int required(String riskClass) {
        return switch (riskClass == null ? "" : riskClass) {
            case "R1" -> r1;
            case "R2" -> r2;
            case "R3" -> r3;
            default -> 1;
        };
    }

    private static int number(String name, int fallback) {
        String value = System.getenv(name);
        try {
            return value == null || value.isBlank() ? fallback : Integer.parseInt(value.trim());
        } catch (NumberFormatException error) {
            return fallback;
        }
    }
}
