package com.platform.detection.alert;

import com.platform.detection.rules.AnomalyRule;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class AlertIdentityTest {

    @Test
    void isStableForSameRuleGroupAndWindow() {
        String first = AlertIdentity.create(
                AnomalyRule.ERROR_RATIO, "checkout-api", "payment.failed", 0L, 300_000L);
        String second = AlertIdentity.create(
                AnomalyRule.ERROR_RATIO, "checkout-api", "payment.failed", 0L, 300_000L);
        assertThat(first).isEqualTo(second).startsWith("alert-");
    }

    @Test
    void changesWhenRuleOrWindowChanges() {
        String ratio = AlertIdentity.create(
                AnomalyRule.ERROR_RATIO, "checkout-api", "payment.failed", 0L, 300_000L);
        String rate = AlertIdentity.create(
                AnomalyRule.ERROR_RATE, "checkout-api", "payment.failed", 0L, 300_000L);
        String nextWindow = AlertIdentity.create(
                AnomalyRule.ERROR_RATIO, "checkout-api", "payment.failed", 300_000L, 600_000L);
        assertThat(ratio).isNotEqualTo(rate);
        assertThat(ratio).isNotEqualTo(nextWindow);
    }
}
