package com.platform.detection.window;

import com.platform.detection.alert.AlertIdentity;
import com.platform.detection.model.Event;
import com.platform.detection.model.GroupingKey;
import com.platform.detection.model.IncidentAlert;
import com.platform.detection.model.WindowAccumulator;
import com.platform.detection.rules.AnomalyRule;
import com.platform.detection.rules.AnomalyRules;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;

/**
 * Turns the compact window counts into zero, one, or two structured alerts.
 * The rule evaluation is side-effect free; only the final collector writes.
 */
public final class AnomalyWindowFunction
        extends ProcessWindowFunction<WindowAccumulator, IncidentAlert, GroupingKey, TimeWindow> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AnomalyWindowFunction.class);

    private final double errorRatioThreshold;
    private final double errorsPerMinuteThreshold;

    public AnomalyWindowFunction(
            double errorRatioThreshold, double errorsPerMinuteThreshold) {
        if (!(errorRatioThreshold > 0.0) || errorRatioThreshold > 1.0) {
            throw new IllegalArgumentException("errorRatioThreshold must be in (0, 1]");
        }
        if (!(errorsPerMinuteThreshold > 0.0)) {
            throw new IllegalArgumentException("errorsPerMinuteThreshold must be > 0");
        }
        this.errorRatioThreshold = errorRatioThreshold;
        this.errorsPerMinuteThreshold = errorsPerMinuteThreshold;
    }

    @Override
    public void process(
            GroupingKey key,
            Context context,
            Iterable<WindowAccumulator> elements,
            Collector<IncidentAlert> out) {
        long totalCount = 0L;
        long errorCount = 0L;
        for (WindowAccumulator element : elements) {
            totalCount += element.getTotalCount();
            errorCount += element.getErrorCount();
        }
        long windowStart = context.window().getStart();
        long windowEnd = context.window().getEnd();
        double windowMinutes = (windowEnd - windowStart) / 60_000.0;
        List<AnomalyRule> rules = AnomalyRules.evaluate(
                totalCount,
                errorCount,
                windowMinutes,
                errorRatioThreshold,
                errorsPerMinuteThreshold);
        if (rules.isEmpty()) {
            return;
        }

        double errorRatio = AnomalyRules.errorRatio(totalCount, errorCount);
        double errorsPerMinute = AnomalyRules.errorsPerMinute(errorCount, windowMinutes);
        String start = Instant.ofEpochMilli(windowStart).toString();
        String end = Instant.ofEpochMilli(windowEnd).toString();
        for (AnomalyRule rule : rules) {
            String alertId = AlertIdentity.create(
                    rule, key.getSource(), key.getEventType(), windowStart, windowEnd);
            IncidentAlert alert = new IncidentAlert(
                    alertId,
                    rule.name(),
                    start,
                    end,
                    key.getSource(),
                    key.getEventType(),
                    totalCount,
                    errorCount,
                    errorRatio,
                    errorsPerMinute);
            LOG.info("emitting {} alertId={} source={} eventType={} windowStart={} "
                            + "windowEnd={} totalCount={} errorCount={} errorRatio={} "
                            + "errorsPerMinute={}",
                    rule.name(),
                    alertId,
                    key.getSource(),
                    key.getEventType(),
                    start,
                    end,
                    totalCount,
                    errorCount,
                    errorRatio,
                    errorsPerMinute);
            out.collect(alert);
        }
    }
}
