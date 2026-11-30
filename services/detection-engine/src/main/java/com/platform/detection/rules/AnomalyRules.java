package com.platform.detection.rules;

import java.util.ArrayList;
import java.util.List;

/**
 * Two deliberately separate rules:
 *
 * <ul>
 *   <li>{@code ERROR_RATIO}: errorCount / totalCount &gt; 0.15, requiring
 *       totalCount &gt; 0.</li>
 *   <li>{@code ERROR_RATE}: errorCount / 5.0 &gt;= 50.0, the five-minute
 *       average interpretation of the F4 &gt;=50 errors/min milestone. It is
 *       not a ten-second burst rate.</li>
 * </ul>
 */
public final class AnomalyRules {

    public static final double DEFAULT_ERROR_RATIO_THRESHOLD = 0.15;
    public static final double DEFAULT_ERRORS_PER_MINUTE_THRESHOLD = 50.0;

    private AnomalyRules() {
    }

    public static List<AnomalyRule> evaluate(
            long totalCount,
            long errorCount,
            double windowMinutes,
            double errorRatioThreshold,
            double errorsPerMinuteThreshold) {
        if (totalCount <= 0 || windowMinutes <= 0.0) {
            return List.of();
        }
        List<AnomalyRule> triggered = new ArrayList<>(2);
        double errorRatio = (double) errorCount / (double) totalCount;
        if (errorRatio > errorRatioThreshold) {
            triggered.add(AnomalyRule.ERROR_RATIO);
        }
        double errorsPerMinute = (double) errorCount / windowMinutes;
        if (errorsPerMinute >= errorsPerMinuteThreshold) {
            triggered.add(AnomalyRule.ERROR_RATE);
        }
        return List.copyOf(triggered);
    }

    public static double errorRatio(long totalCount, long errorCount) {
        return totalCount <= 0 ? 0.0 : (double) errorCount / (double) totalCount;
    }

    public static double errorsPerMinute(long errorCount, double windowMinutes) {
        return windowMinutes <= 0.0 ? 0.0 : (double) errorCount / windowMinutes;
    }
}
