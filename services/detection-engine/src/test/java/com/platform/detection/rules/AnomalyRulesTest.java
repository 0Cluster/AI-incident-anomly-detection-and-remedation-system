package com.platform.detection.rules;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AnomalyRulesTest {

    @Test
    void thousandTotalFiftyErrorsDoesNotCrossFifteenPercent() {
        assertThat(AnomalyRules.evaluate(1_000, 50, 5.0, 0.15, 50.0))
                .isEmpty();
    }

    @Test
    void fifteenPercentBoundaryIsStrict() {
        assertThat(AnomalyRules.evaluate(1_000, 150, 5.0, 0.15, 50.0))
                .doesNotContain(AnomalyRule.ERROR_RATIO);
        assertThat(AnomalyRules.evaluate(1_000, 151, 5.0, 0.15, 50.0))
                .contains(AnomalyRule.ERROR_RATIO);
    }

    @Test
    void fiveMinuteWindowBoundaryIsInclusiveAtFiftyPerMinute() {
        assertThat(AnomalyRules.evaluate(1_000, 249, 5.0, 0.15, 50.0))
                .doesNotContain(AnomalyRule.ERROR_RATE);
        assertThat(AnomalyRules.evaluate(1_000, 250, 5.0, 0.15, 50.0))
                .contains(AnomalyRule.ERROR_RATE);
    }

    @Test
    void fiftyErrorsInTenSecondsDoesNotMeetFiveMinuteAverageByItself() {
        List<AnomalyRule> totalOneThousand = AnomalyRules.evaluate(1_000, 50, 5.0, 0.15, 50.0);
        assertThat(totalOneThousand).doesNotContain(AnomalyRule.ERROR_RATE);

        List<AnomalyRule> totalFifty = AnomalyRules.evaluate(50, 50, 5.0, 0.15, 50.0);
        assertThat(totalFifty).doesNotContain(AnomalyRule.ERROR_RATE);
        assertThat(totalFifty).contains(AnomalyRule.ERROR_RATIO);
    }

}
